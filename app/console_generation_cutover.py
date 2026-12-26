"""Atomic replacement of an independently validated projection generation.

No original-domain mutation, raw recount or cloud call belongs here. The old
namespace remains readable during a grace period; the existing consolidator
later collects it using its ordinary bounded, maintenance-admitted lane.
"""

import re
from datetime import timedelta

from sqlalchemy import delete, select, text, update

from app import console_generation_context as context

DEFAULT_GRACE_SECONDS = 300


def _notify_resync(connection, active, version):
    from app import console_read_models as rm
    if connection.dialect.name != 'postgresql':
        return
    # An ADMIN-only security panel must not expose its presence or cadence to
    # the shared operational stream. Shadow-only generations also stay silent.
    public = connection.execute(select(rm.routes.c.route).where(
        rm.routes.c.tenant_id == rm.route_owner(active), rm.routes.c.enabled.is_(True),
        rm.routes.c.route != 'console-security').limit(1)).first()
    if not public:
        return
    payload = rm.dumps(dict(kind='RESYNC', version=version, generation=active['generation'], source_id=None, wave_id=None,
        migration_project_id=None, topics=['operations', 'sources', 'waves', 'queue', 'tasks', 'events', 'discovery']))
    # PostgreSQL delivers only after COMMIT, never after a rolled-back switch.
    connection.execute(text('SELECT pg_notify(:channel,:payload)'),
        {'channel': 'raijin_console_change', 'payload': payload})


def _fence_express(connection, replacement, stamp):
    """A promoted candidate cannot spend its pre-switch observation history."""
    from app import console_read_models as rm, console_read_panels as panels, restore_slack
    s = rm.snapshots.c
    if connection.scalar(select(s.version).where(
            s.tenant_id == replacement['tenant_id'], s.scope_id == 0,
            s.scope_type.in_((restore_slack.SCOPE, restore_slack.FAILURE_SCOPE))).limit(1)) is None:
        return
    version = replacement['version']
    rm._store(connection, replacement, restore_slack.FAILURE_SCOPE, 0, version,
              dict(reason='GENERATION_CHANGED', barrier_version=version), computed_at=stamp)
    panels.publish(connection, replacement, {('global', 0)}, version, families={'observability'})


def _apply(connection, execution_id, grace_seconds):
    """Called only while holding the admitted writer transaction/advisory lock."""
    from app import console_read_models as rm, console_generation_rebuild as rebuild
    from app import console_generation_validation as validation, console_generation_cleanup as cleanup
    from app.production_migrations import PRODUCTION_SCHEMA_VERSION
    context.require_active()
    active = rm.state(connection)
    job = rebuild.current(connection)
    if not job or job['execution_id'] != execution_id:
        raise rm.ProjectionUnavailable('A execução de reconstrução mudou; atualize o estado.')
    if job['state'] in ('COLLECTING', 'SUCCEEDED') and active['tenant_id'] == job['candidate_tenant']:
        return dict(execution_id=execution_id, state=job['state'], version=active['version'], already_applied=True)
    if (job['state'] != 'READY' or job['active_tenant'] != active['tenant_id']
            or job['active_generation'] != active['generation'] or job['schema_revision'] != PRODUCTION_SCHEMA_VERSION):
        raise rm.ProjectionUnavailable('A candidata ainda não tem validação compatível para troca.')
    private = connection.execute(select(rm.control).where(rm.control.c.id == 2)).mappings().first()
    canonical = rm.route_owner(active)
    if (not private or private['tenant_id'] != job['candidate_tenant']
            or private['tenant_id'] in (active['tenant_id'], canonical)
            or private['generation'] == active['generation'] or rm.route_owner(private) != canonical):
        raise rm.ProjectionUnavailable('Identidade da geração substituta incompatível.')
    for current in (active, private):
        if (current['state'] != 'SHADOW' or not current['baseline_complete'] or not current['capture_enabled']
                or current['consecutive_failures'] or rm._age(current['updated_at']) > 60):
            raise rm.ProjectionUnavailable('Aguarde as duas gerações concluírem a consolidação sem erro.')
    proof = connection.execute(select(validation.control).where(
        validation.control.c.execution_id == execution_id).with_for_update()).mappings().first()
    if (not proof or proof['state'] != 'READY' or proof['seed_phase'] != 'DONE'
            or proof['policy_version'] != validation.POLICY_VERSION or proof['ready_at'] is None):
        raise rm.ProjectionUnavailable('Aguarde a validação completa da geração substituta.')
    if connection.execute(select(validation.checks.c.scope_id).where(
            validation.checks.c.execution_id == execution_id, validation.checks.c.status != 'MATCH').limit(1)).first():
        raise rm.ProjectionUnavailable('Existem provas pendentes, divergentes ou com erro.')
    from app import console_cost_parent_validation as financial
    if financial.active(connection, execution_id):
        raise rm.ProjectionUnavailable('Aguarde a comparação financeira congelada terminar.')
    if connection.execute(select(rm.snapshots.c.scope_id).where(rm.snapshots.c.tenant_id == private['tenant_id'],
            (rm.snapshots.c.contract_version != rm.CONTRACT_VERSION) | (rm.snapshots.c.generation != private['generation'])
            | (rm.snapshots.c.version < 0) | (rm.snapshots.c.version > private['version'])).limit(1)).first():
        raise rm.ProjectionUnavailable('Metadados de snapshot incompatíveis; cancele e reconstrua a candidata se persistirem.')
    stamp = rm.now()
    reason = validation.blocked(connection, stamp)
    if reason:
        raise rm.ProjectionUnavailable('Consolidação mudou após a validação; aguarde nova passagem ('+reason+').')
    if connection.execute(select(cleanup.checkpoints.c.execution_id).where(
            cleanup.checkpoints.c.execution_id == execution_id)).first():
        raise rm.ProjectionUnavailable('A execução já possui uma limpeza registrada; revise seu estado.')
    # Only the physical pointer is replaced. Stable capture and rollout flag
    # ownership NEVER move. Old RR producers can still commit to their inbox.
    revision = max(int(active['version']), int(private['version']))+1
    values = {name: value for name, value in private.items() if name not in ('id', 'capture_tenant_id')}
    values.update(capture_tenant_id=canonical, version=revision, updated_at=stamp)
    connection.execute(update(rm.control).where(rm.control.c.id == 1).values(**values))
    connection.execute(delete(rm.control).where(rm.control.c.id == 2,
        rm.control.c.tenant_id == job['candidate_tenant']))
    connection.execute(update(rebuild.jobs).where(rebuild.jobs.c.id == 1).values(
        state='COLLECTING', candidate_retry_at=None, candidate_failures=0, error_code=None, updated_at=stamp))
    connection.execute(update(validation.control).where(validation.control.c.execution_id == execution_id)
        .values(state='PROMOTED'))
    connection.execute(cleanup.checkpoints.insert().values(execution_id=execution_id,
        namespace=active['tenant_id'], purpose='RETIRED', state='PENDING', table_index=0, cursor_json='[]',
        not_before=stamp+timedelta(seconds=grace_seconds), created_at=stamp, updated_at=stamp))
    connection.info.pop('console_generation_control', None)
    connection.info.pop('console_activation_scope', None)
    replacement = rm.state(connection)
    _fence_express(connection, replacement, stamp)
    # Register the new physical source-history import without claiming it has
    # already been folded. Until its bounded pass completes, readers explicitly
    # report STALE; no historical maximum or successful-copy evidence is lost.
    rm.transfer_evidence.prepare(connection, replacement)
    _notify_resync(connection, replacement, revision)
    return dict(execution_id=execution_id, state='COLLECTING', version=revision, already_applied=False)


def promote(engine, execution_id, *, grace_seconds=DEFAULT_GRACE_SECONDS):
    """Explicit, idempotent switch. Never runs automatically after validation."""
    from app import console_read_models as rm
    from app.console_generation_admin import admitted
    context.require_active()
    if not isinstance(execution_id, str) or re.fullmatch('[0-9a-f]{32}', execution_id) is None:
        raise ValueError('Invalid rebuild execution ID')
    if type(grace_seconds) is not int or not 60 <= grace_seconds <= 86400:
        raise ValueError('Grace period must be an integer between 60 and 86400 seconds')
    with admitted(engine), rm.projection_transaction(engine) as connection:
        if connection.dialect.name == 'postgresql':
            connection.execute(text("SET LOCAL statement_timeout='3s'"))
            connection.execute(text("SET LOCAL lock_timeout='500ms'"))
        if not rm._lock(connection):
            raise rm.ProjectionUnavailable('Consolidação ocupada; tente novamente.')
        return _apply(connection, execution_id, grace_seconds)
