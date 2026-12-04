"""Finite durable report-proof reset after a signing/tracking policy change.

No DTO is ever invented for source/global policy IDs. Existing proof keys are
visited through a fixed report PK prefix and a frozen ceiling, even when the
policy changes again during a pass. New/changed parents are separately PENDING.
"""

from sqlalchemy import select, update

SCOPE = 'ui/wave-report'
MAX_PAGE = 1000


def configured(connection, job):
    from app import console_read_models as rm, console_generation_validation as validation
    from app import console_wave_report_frames as frames
    owners = (job['active_tenant'], job['candidate_tenant'])
    return any(connection.execute(query.limit(1)).first() is not None for query in (
        select(validation.checks.c.scope_id).where(validation.checks.c.execution_id == job['execution_id'],
            validation.checks.c.scope_type == SCOPE),
        select(rm.snapshots.c.scope_id).where(rm.snapshots.c.tenant_id.in_(owners), rm.snapshots.c.scope_type == SCOPE),
        select(frames.control.c.tenant_id).where(frames.control.c.tenant_id.in_(owners)),
        # The bounded FLAGS seed records inherited policy in this one row.
        # Never scan arbitrary disabled per-source/wave rollout rows in a turn.
        select(validation.control.c.execution_id).where(validation.control.c.execution_id == job['execution_id'],
            validation.control.c.report_policy_required != 0)))


def fence(connection, job):
    from app import console_generation_validation as validation, console_report_validation_tracking as tracking
    if not configured(connection, job):
        return None
    if not tracking.ready(connection):
        return 'REPORT_TRACKING_PENDING'
    row = connection.execute(select(validation.control).where(
        validation.control.c.execution_id == job['execution_id'])).mappings().first()
    if not row or row['policy_version'] != validation.POLICY_VERSION:
        return 'REPORT_POLICY_PENDING'
    if row['report_reset_hash'] or row['report_policy_hash'] != tracking.fingerprint(connection):
        return 'REPORT_POLICY_PENDING'
    return None


def advance(connection, job, limit):
    from app import console_read_models as rm, console_generation_validation as validation
    from app import console_report_validation_tracking as tracking, console_wave_report_frames as frames
    rm.generation_context.require_active()
    if type(limit) is not int or not 1 <= limit <= MAX_PAGE:
        raise ValueError('Invalid report policy reset budget')
    current = rm.generation_rebuild.current(connection)
    if not current or any(current[name] != job[name] for name in
            ('execution_id', 'active_tenant', 'candidate_tenant', 'active_generation')):
        raise ValueError('Report comparison generation changed')
    if current['state'] not in {'BUILDING', 'VALIDATING', 'READY'}:
        return 0
    if not configured(connection, job):
        return 0
    actual = rm.state(connection)
    private = connection.execute(select(rm.control).where(rm.control.c.id == 2)).mappings().first()
    if ((actual['tenant_id'], actual['generation']) != (job['active_tenant'], job['active_generation'])
            or not private or private['tenant_id'] != job['candidate_tenant']
            or private['generation'] == actual['generation'] or rm.route_owner(private) != rm.route_owner(actual)):
        raise rm.ProjectionUnavailable('Identidade da comparação de relatórios mudou.')
    frames._check(connection, actual)
    if not tracking.ready(connection):
        return 0
    table, checks = validation.control, validation.checks
    key = table.c.execution_id == job['execution_id']
    row = connection.execute(select(table).where(key)).mappings().one()
    if row['policy_version'] != validation.POLICY_VERSION:
        raise rm.ProjectionUnavailable('Protocolo de comparação desconhecido; provas preservadas.')
    witness = tracking.fingerprint(connection)
    if not row['report_reset_hash']:
        if row['report_policy_hash'] == witness:
            return 0
        ceiling = connection.scalar(select(checks.c.scope_id).where(
            checks.c.execution_id == job['execution_id'], checks.c.scope_type == SCOPE)
            .order_by(checks.c.scope_id.desc()).limit(1)) or 0
        connection.execute(update(table).where(key).values(report_reset_hash=witness,
            report_reset_cursor=0, report_reset_ceiling=ceiling, state='VALIDATING', ready_at=None,
            mutation_version=table.c.mutation_version+1))
        connection.execute(update(rm.generation_rebuild.jobs).where(rm.generation_rebuild.jobs.c.id == 1,
            rm.generation_rebuild.jobs.c.state == 'READY').values(state='VALIDATING'))
        return 1
    keys = list(connection.scalars(select(checks.c.scope_id).where(checks.c.execution_id == job['execution_id'],
        checks.c.scope_type == SCOPE, checks.c.scope_id > row['report_reset_cursor'],
        checks.c.scope_id <= row['report_reset_ceiling']).order_by(checks.c.scope_id).limit(limit)))
    if keys:
        connection.execute(update(checks).where(checks.c.execution_id == job['execution_id'],
            checks.c.scope_type == SCOPE, checks.c.scope_id.in_(keys)).values(status='PENDING', retry_at=rm.now(),
                compared_at=None, active_hash=None, candidate_hash=None, error_code=None, attempts=0))
    values = dict(report_reset_cursor=keys[-1] if keys else row['report_reset_cursor'])
    if len(keys) < limit:
        values.update(report_policy_hash=row['report_reset_hash'], report_reset_hash=None)
    connection.execute(update(table).where(key).values(**values))
    return max(1, len(keys))
