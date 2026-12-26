"""Read-model comparison primitives; no public generation promotion yet.

Candidate and active builders use a common reference time. The only opaque
identity normalized is the retained inventory UUID at its two known contract
paths. Sparse numeric maps have defined zero semantics; UI DTO fields do not.
"""

from copy import deepcopy
import re
from datetime import timedelta
import hashlib
import math

from fastapi.encoders import jsonable_encoder
from sqlalchemy import (BigInteger, Column, DateTime, Index, Integer, MetaData,
                        String, Table, inspect, select, text, tuple_, update)

metadata = MetaData()
POLICY_VERSION = 2
control = Table('console_generation_validation_control', metadata,
    Column('execution_id', String(32), primary_key=True),
    Column('state', String(24), nullable=False),
    Column('seed_phase', String(16), nullable=False),
    Column('cursor_scope', String(32), nullable=False),
    Column('cursor_id', BigInteger, nullable=False),
    Column('comparisons', BigInteger, nullable=False),
    Column('mutation_version', BigInteger, nullable=False),
    Column('policy_version', Integer, nullable=False),
    Column('blocked_reason', String(80)),
    Column('created_at', DateTime(timezone=True), nullable=False),
    Column('ready_at', DateTime(timezone=True)),
    Column('last_compared_at', DateTime(timezone=True)))
for _column in (
    Column('report_policy_hash', String(64)), Column('report_reset_hash', String(64)),
    Column('report_reset_cursor', BigInteger, nullable=False, server_default=text('0')),
    Column('report_reset_ceiling', BigInteger, nullable=False, server_default=text('0')),
    Column('report_policy_required', Integer, nullable=False, server_default=text('0')),
):
    control.append_column(_column)
checks = Table('console_generation_validation_checks', metadata,
    Column('execution_id', String(32), primary_key=True),
    Column('scope_type', String(32), primary_key=True),
    Column('scope_id', BigInteger, primary_key=True),
    Column('status', String(16), nullable=False),
    Column('retry_at', DateTime(timezone=True), nullable=False),
    Column('compared_at', DateTime(timezone=True)),
    Column('active_hash', String(64)),
    Column('candidate_hash', String(64)),
    Column('error_code', String(80)),
    Column('attempts', Integer, nullable=False),
    Index('ix_console_validation_work', 'execution_id', 'status', 'retry_at', 'scope_type', 'scope_id'))


def prepare(connection, execution_id):
    from app import console_read_models as rm
    if connection.execute(select(control.c.execution_id).where(control.c.execution_id == execution_id)).first() is None:
        connection.execute(control.insert().values(execution_id=execution_id, state='SEEDING', seed_phase='SNAPSHOTS',
            cursor_scope='', cursor_id=0, comparisons=0, mutation_version=0,
            policy_version=POLICY_VERSION, created_at=rm.now()))


def _dirty_sql(owner, scope, identity):
    # Identifiers below are fixed NEW/OLD expressions supplied only by install.
    return f"""INSERT INTO console_generation_validation_checks
      (execution_id,scope_type,scope_id,status,retry_at,attempts)
      SELECT j.execution_id,{scope},{identity},'PENDING',CURRENT_TIMESTAMP,0
      FROM console_generation_rebuild j JOIN console_generation_validation_control v ON v.execution_id=j.execution_id
      WHERE j.id=1 AND j.state IN ('COHORT','PINNING','COPYING','BUILDING','VALIDATING','READY')
        AND {owner} IN (j.active_tenant,j.candidate_tenant)
      ON CONFLICT(execution_id,scope_type,scope_id) DO UPDATE SET status='PENDING',
        retry_at=CURRENT_TIMESTAMP,error_code=NULL,attempts=0;"""


def install(connection):
    """Small metadata triggers only; no input enumeration or validation starts."""
    metadata.create_all(connection)
    ensure_columns(connection)
    from app import console_report_validation_tracking as report_tracking
    report_tracking.note_base_gap(connection)
    pending = "('COHORT','PINNING','COPYING','BUILDING','VALIDATING','READY')"
    if connection.dialect.name == 'postgresql':
        exists = connection.scalar(text("SELECT EXISTS(SELECT 1 FROM pg_trigger WHERE "
            "tgrelid='console_read_snapshots'::regclass AND tgname='console_validation_dirty')"))
        if not exists:
            # A committed snapshot mutation, even outside _store, invalidates
            # its proof. The inbox stores IDs only, not payloads/object names.
            old = _dirty_sql('OLD.tenant_id', 'OLD.scope_type', 'OLD.scope_id')
            new = _dirty_sql('NEW.tenant_id', 'NEW.scope_type', 'NEW.scope_id')
            connection.execute(text(f"""CREATE OR REPLACE FUNCTION console_validation_snapshot_dirty() RETURNS trigger
              LANGUAGE plpgsql AS $fn$ DECLARE touched boolean:=false; affected integer; BEGIN
              IF TG_OP<>'INSERT' THEN {old} GET DIAGNOSTICS affected=ROW_COUNT; touched:=affected>0; END IF;
              IF TG_OP<>'DELETE' THEN {new} GET DIAGNOSTICS affected=ROW_COUNT; touched:=touched OR affected>0; END IF;
              IF touched THEN
              UPDATE console_generation_validation_control v SET state=CASE WHEN v.state='READY' THEN 'VALIDATING' ELSE v.state END,
                ready_at=NULL,mutation_version=v.mutation_version+1
                FROM console_generation_rebuild j WHERE j.id=1 AND j.execution_id=v.execution_id
                  AND j.state IN {pending};
              UPDATE console_generation_rebuild SET state='VALIDATING' WHERE id=1 AND state='READY';
              END IF;
              RETURN NULL; END $fn$"""))
            connection.execute(text('CREATE TRIGGER console_validation_dirty AFTER INSERT OR UPDATE OR DELETE '
                'ON console_read_snapshots FOR EACH ROW EXECUTE FUNCTION console_validation_snapshot_dirty()'))
        exists = connection.scalar(text("SELECT EXISTS(SELECT 1 FROM pg_trigger WHERE "
            "tgrelid='console_read_routes'::regclass AND tgname='console_validation_flags_dirty')"))
        if not exists:
            connection.execute(text(f"""CREATE OR REPLACE FUNCTION console_validation_flags_dirty() RETURNS trigger
              LANGUAGE plpgsql AS $fn$ DECLARE owner text; touched boolean:=false; BEGIN
              SELECT COALESCE(capture_tenant_id,tenant_id) INTO owner FROM console_read_control WHERE id=1;
              IF TG_OP<>'INSERT' THEN touched:=OLD.tenant_id=owner; END IF;
              IF TG_OP<>'DELETE' THEN touched:=COALESCE(touched,false) OR NEW.tenant_id=owner; END IF;
              IF COALESCE(touched,false) THEN
                UPDATE console_generation_validation_control v SET seed_phase='SNAPSHOTS',cursor_scope='',
                  cursor_id=0,state='SEEDING',ready_at=NULL,mutation_version=v.mutation_version+1 FROM console_generation_rebuild j
                  WHERE j.id=1 AND j.execution_id=v.execution_id AND j.state IN {pending};
                UPDATE console_generation_rebuild SET state='VALIDATING' WHERE id=1 AND state='READY';
              END IF;
              RETURN NULL; END $fn$"""))
            connection.execute(text('CREATE TRIGGER console_validation_flags_dirty AFTER INSERT OR UPDATE OR DELETE '
                'ON console_read_routes FOR EACH ROW EXECUTE FUNCTION console_validation_flags_dirty()'))
    elif connection.dialect.name == 'sqlite':
        for operation, alias in (('INSERT', 'NEW'), ('UPDATE', 'NEW'), ('DELETE', 'OLD')):
            extra = _dirty_sql('OLD.tenant_id', 'OLD.scope_type', 'OLD.scope_id') if operation == 'UPDATE' else ''
            owners = (f'{alias}.tenant_id IN (j.active_tenant,j.candidate_tenant)' if operation != 'UPDATE' else
                '(NEW.tenant_id IN (j.active_tenant,j.candidate_tenant) OR OLD.tenant_id IN (j.active_tenant,j.candidate_tenant))')
            connection.execute(text(f"""CREATE TRIGGER IF NOT EXISTS console_validation_snapshot_{operation.lower()}
              AFTER {operation} ON console_read_snapshots WHEN EXISTS
              (SELECT 1 FROM console_generation_rebuild j JOIN console_generation_validation_control v ON v.execution_id=j.execution_id
                WHERE j.id=1 AND j.state IN {pending} AND {owners}) BEGIN
              {extra}{_dirty_sql(alias+'.tenant_id', alias+'.scope_type', alias+'.scope_id')}
              UPDATE console_generation_validation_control SET state=CASE WHEN state='READY' THEN 'VALIDATING' ELSE state END,
                ready_at=NULL,mutation_version=mutation_version+1
                WHERE execution_id IN (SELECT execution_id FROM console_generation_rebuild WHERE id=1 AND state IN {pending});
              UPDATE console_generation_rebuild SET state='VALIDATING' WHERE id=1 AND state='READY';
              END"""))
            condition = (f"{alias}.tenant_id=(SELECT COALESCE(capture_tenant_id,tenant_id) FROM console_read_control WHERE id=1)"
                if operation != 'UPDATE' else "(NEW.tenant_id=(SELECT COALESCE(capture_tenant_id,tenant_id) FROM console_read_control WHERE id=1) "
                    "OR OLD.tenant_id=(SELECT COALESCE(capture_tenant_id,tenant_id) FROM console_read_control WHERE id=1))")
            connection.execute(text(f"""CREATE TRIGGER IF NOT EXISTS console_validation_flags_{operation.lower()}
              AFTER {operation} ON console_read_routes WHEN {condition} BEGIN
              UPDATE console_generation_validation_control SET seed_phase='SNAPSHOTS',cursor_scope='',cursor_id=0,
                state='SEEDING',ready_at=NULL,mutation_version=mutation_version+1 WHERE execution_id IN
                (SELECT execution_id FROM console_generation_rebuild WHERE id=1 AND state IN {pending});
              UPDATE console_generation_rebuild SET state='VALIDATING' WHERE id=1 AND state='READY';
              END"""))
    else:
        raise ValueError('Unsupported validation database')


def ensure_columns(connection):
    """Expand only constant-size checkpoint metadata, never enumerate proofs."""
    present = {column['name'] for column in inspect(connection).get_columns(control.name)}
    for name, kind in (('report_policy_hash', 'VARCHAR(64)'), ('report_reset_hash', 'VARCHAR(64)'),
            ('report_reset_cursor', 'BIGINT NOT NULL DEFAULT 0'), ('report_reset_ceiling', 'BIGINT NOT NULL DEFAULT 0'),
            ('report_policy_required', 'INTEGER NOT NULL DEFAULT 0')):
        if name not in present:
            connection.execute(text(f'ALTER TABLE {control.name} ADD COLUMN {name} {kind}'))


def _enroll(connection, execution_id, keys):
    from app import console_read_models as rm
    if not keys:
        return
    if connection.dialect.name == 'postgresql':
        from sqlalchemy.dialects.postgresql import insert
    else:
        from sqlalchemy.dialects.sqlite import insert
    rows = [dict(execution_id=execution_id, scope_type=scope, scope_id=identity,
        status='PENDING', retry_at=rm.now(), attempts=0) for scope, identity in set(keys)]
    connection.execute(insert(checks).values(rows).on_conflict_do_nothing(
        index_elements=['execution_id', 'scope_type', 'scope_id']))


def seed(connection, job, limit):
    """Bounded union seek plus explicit enabled flags, including missing rows."""
    if not 1 <= limit <= 1000:
        raise ValueError('Invalid validation seed budget')
    from app import console_read_models as rm, console_read_panels as panels
    prepare(connection, job['execution_id'])
    row = connection.execute(select(control).where(control.c.execution_id == job['execution_id'])).mappings().one()
    if row['seed_phase'] == 'DONE':
        return 0
    cursor = row['cursor_scope'], row['cursor_id']
    if row['seed_phase'] == 'SNAPSHOTS':
        pages = [select(rm.snapshots.c.scope_type, rm.snapshots.c.scope_id).where(
                rm.snapshots.c.tenant_id == tenant,
                tuple_(rm.snapshots.c.scope_type, rm.snapshots.c.scope_id) > cursor)
                .order_by(rm.snapshots.c.scope_type, rm.snapshots.c.scope_id).limit(limit).subquery()
            for tenant in (job['active_tenant'], job['candidate_tenant'])]
        # Merge at most two bounded pages using the database's own collation.
        # Python sorting could choose a cursor in a different order and skip a
        # key on installations whose collation differs from Unicode ordering.
        merged = select(pages[0].c.scope_type, pages[0].c.scope_id).union(
            select(pages[1].c.scope_type, pages[1].c.scope_id)).subquery()
        keys = [tuple(key) for key in connection.execute(select(merged).order_by(
            merged.c.scope_type, merged.c.scope_id).limit(limit))]
        _enroll(connection, job['execution_id'], keys)
        done = len(keys) < limit
        values = dict(seed_phase='FLAGS' if done else 'SNAPSHOTS',
            cursor_scope='' if done or not keys else keys[-1][0], cursor_id=0 if done or not keys else keys[-1][1])
    elif row['seed_phase'] == 'FLAGS':
        active = connection.execute(select(rm.control).where(rm.control.c.id == 1)).mappings().one()
        keys = list(connection.execute(select(rm.routes.c.route, rm.routes.c.scope_id, rm.routes.c.enabled).where(
            rm.routes.c.tenant_id == rm.route_owner(active),
            tuple_(rm.routes.c.route, rm.routes.c.scope_id) > cursor)
            .order_by(rm.routes.c.route, rm.routes.c.scope_id).limit(limit)))
        scopes = []
        report_policy_required = False
        for family, identity, enabled in keys:
            # Seek every PK row, then filter. A LIMIT after enabled=true can
            # still scan an arbitrarily large disabled catalog in one turn.
            if not enabled:
                continue
            if family in {'wave-report', 'wave-report-source'}:
                # Source/global rows are inherited policy, NOT fake DTO #0.
                # Full parent coverage is seeded from snapshots/frame intent.
                if type(identity) is not int or identity < 0 or family == 'wave-report-source' and identity == 0:
                    raise ValueError('Unsupported report policy scope')
                if family == 'wave-report' and identity > 0:
                    scopes.append(('ui/wave-report', identity))
                report_policy_required = True
                continue
            parent = family in {'source-cost', 'project-cost'} and type(identity) is int and identity > 0
            if (family == 'executive' and identity <= 0) or (family != 'executive' and not parent and not panels.valid_scope(family, identity)):
                raise ValueError('Unsupported promoted validation scope')
            scopes.append(('executive' if family == 'executive' else 'ui/'+family, identity))
        _enroll(connection, job['execution_id'], scopes)
        finished=len(keys)<limit
        values = dict(seed_phase='SOURCE_WATCHES' if finished else 'FLAGS',
            cursor_scope='' if finished else keys[-1][0], cursor_id=0 if finished else keys[-1][1])
        if report_policy_required:
            values['report_policy_required'] = 1
    elif row['seed_phase']=='SOURCE_WATCHES':
        from app import console_source_generation as source_comparison
        table=source_comparison.watch.policies
        pages=[select(table.c.source_id).where(table.c.tenant_id==tenant,table.c.source_id>row['cursor_id'])
            .order_by(table.c.source_id).limit(limit).subquery() for tenant in (job['active_tenant'],job['candidate_tenant'])]
        merged=select(pages[0].c.source_id).union(select(pages[1].c.source_id)).subquery()
        keys=list(connection.scalars(select(merged.c.source_id).order_by(merged.c.source_id).limit(limit)))
        _enroll(connection,job['execution_id'],[(source_comparison.SCOPE,identity) for identity in keys])
        finished=len(keys)<limit
        values=dict(seed_phase='PIPELINE_RUNS' if finished else 'SOURCE_WATCHES',cursor_id=0 if finished else keys[-1])
    elif row['seed_phase']=='PIPELINE_RUNS':
        if inspect(connection).has_table('dynamic_pipeline_runs'):
            from app import main
            keys=list(connection.scalars(select(main.DynamicPipelineRun.id).where(main.DynamicPipelineRun.id>row['cursor_id'])
                .order_by(main.DynamicPipelineRun.id).limit(limit)))
            _enroll(connection,job['execution_id'],[('ui/pipeline-run',identity) for identity in keys])
        else:keys=[]
        values=dict(seed_phase='DONE' if len(keys)<limit else 'PIPELINE_RUNS',cursor_id=keys[-1] if keys else row['cursor_id'])
    else:
        raise RuntimeError('Unknown validation seed phase')
    connection.execute(update(control).where(control.c.execution_id == job['execution_id']).values(**values))
    return max(1, len(keys))


def matches(left, right, key=''):
    """Exact structure and integer counters; bounded IEEE noise for floats only."""
    if type(left) is not type(right):
        return False
    if isinstance(left, dict):
        return left.keys() == right.keys() and all(matches(value, right[name], name) for name, value in left.items())
    if isinstance(left, list):
        return len(left) == len(right) and all(matches(a, b, key) for a, b in zip(left, right))
    if isinstance(left, float):
        if key in ('bytes', 'objects', 'total_files', 'bucket_files', 'source_count') or key.endswith(('_bytes', '_objects')):
            return False  # Counts/bytes must not silently become floating point.
        return math.isfinite(left) and math.isfinite(right) and math.isclose(left, right, rel_tol=1e-10, abs_tol=1e-8)
    return left == right


def blocked(connection, at, *, batch_comparison=True):
    """Existence/index seeks only. Pending/error panels include future backoff."""
    from contextlib import nullcontext
    from app import console_generation_context as context, console_read_models as rm
    job = rm.generation_rebuild.current(connection)
    if job:
        from app import console_source_generation as source_comparison
        reason=source_comparison.fence(connection,job)
        if reason:return reason
        from app import console_source_series_validation as series_comparison
        reason=series_comparison.fence(connection,job,comparison=batch_comparison)
        if reason:return reason
        from app import console_report_validation_policy as report_policy
        reason = report_policy.fence(connection, job)
        if reason:
            return reason
        reason = rm.batch_validation.fence(connection, job, comparison=batch_comparison)
        if reason:
            return reason
    for private in (False, True):
        with context.candidate() if private else nullcontext():
            current = rm.state(connection)
            tenant = current['tenant_id']
            prefix = 'CANDIDATE_' if private else 'ACTIVE_'
            if not current['capture_enabled'] or current['state'] != 'SHADOW' or not current['baseline_complete']:
                return prefix+'BASELINE_PENDING'
            if rm.capture_namespace.pending(connection, tenant):
                return prefix+'INPUT_PENDING'
            if not rm.facts.ready(connection, tenant) or not rm.membership.ready(connection, tenant):
                return prefix+'FACTS_PENDING'
            for owner in rm.capture_namespace.input_tenants(current):
                if connection.execute(select(rm.membership.pending.c.entity_id).where(
                        rm.membership.pending.c.tenant_id == owner).limit(1)).first():
                    return prefix+'MEMBERSHIP_PENDING'
            if rm.inventory.pending(connection, tenant) or rm.event_recovery.pending(connection, tenant):
                return prefix+'GENERATION_PENDING'
            if rm.panels.seed_pending(connection, tenant) or connection.execute(select(rm.facts.panel_jobs.c.family).where(
                    rm.facts.panel_jobs.c.tenant_id == tenant).limit(1)).first():
                return prefix+'PANEL_PENDING'
            due = select(rm.facts.facts.c.entity_id).where(rm.facts.facts.c.tenant_id == tenant,
                rm.facts.facts.c.expiry_accounted.is_(False), rm.facts.facts.c.expires_at <= at,
                (rm.facts.facts.c.entity_type != 'transfer_stall_clocks') | (rm.facts.facts.c.expires_at < at)).limit(1)
            if connection.execute(due).first() or rm.queue_index.oldest_due(connection, tenant, at):
                return prefix+'CLOCK_PENDING'
            if not private and not rm.transfer_evidence.ready(connection, current):
                return prefix+'HISTORY_PENDING'
            if rm.cost_units.pending(connection, current, at):
                return prefix+'COST_QUANTITY_PENDING'
            if rm.cost_publications.pending(connection, current, at):
                return prefix+'COST_PUBLICATION_PENDING'
            if rm.report_vectors.pending(connection, current, at):
                return prefix+'REPORT_VECTOR_PENDING'
            if rm.failure_groups.pending(connection, current):
                return prefix+'FAILURE_GROUP_PENDING'
            if rm.wave_report_frames.pending(connection, current):
                return prefix+'REPORT_FRAME_PENDING'
    return None


def advance(connection, job, limit):
    """One comparison (or one bounded seed page) in the admitted writer unit."""
    from app import console_read_models as rm, console_generation_context as context
    context.require_active()
    if not 1 <= limit <= 1000:
        raise ValueError('Invalid validation budget')
    prepare(connection, job['execution_id'])
    state = connection.execute(select(control).where(control.c.execution_id == job['execution_id'])).mappings().one()
    if state['policy_version'] != POLICY_VERSION:
        raise RuntimeError('Validation comparison policy changed')
    from app import console_report_validation_policy as report_policy
    reset = report_policy.advance(connection, job, limit)
    if reset:
        return reset
    from app import console_source_generation as source_comparison
    reset=source_comparison.advance_policy(connection,job,limit)
    if reset:return reset
    from app import console_source_series_validation as series_comparison
    used=series_comparison.advance(connection,job,limit)
    if used:return used
    stamp = rm.now()
    # An already frozen pair must keep making progress while new producer
    # traffic is applied. The common-input barrier is checked only at START,
    # not before every page of the COW-protected observation.
    from app import console_cost_parent_validation as financial
    pair = financial.active(connection, job['execution_id'])
    if pair:
        used = financial.advance(connection, job, stamp, limit)
        pair = financial.get(connection, job['execution_id'])
        if pair['state'] not in financial.LIVE:
            _financial_result(connection, job, pair, stamp)
            return max(1, used)
        return used
    # Alternate historical pages with other validation families. Live source
    # keys are excluded from the ordinary selection on their yielded turns.
    source_live=(source_comparison.active(connection,job) if source_comparison.configured(connection,job)
        and source_comparison.fence(connection,job) is None else None)
    if source_live is not None and source_comparison.turn(connection,job)%2==0:
        return source_comparison.advance(connection,job,source_live,limit)
    # A reserved validation turn advances Batch even with ongoing producer
    # traffic. Its equality proof is invalidated per key, not globally reset.
    # Alternate with existing DTO/financial work so a hot key cannot starve it.
    if rm.batch_validation.configured(connection, job):
        batch = rm.batch_validation.prepare(connection, job)
        if rm.batch_validation.pending(connection, job):
            connection.execute(update(rm.batch_validation.control).where(
                rm.batch_validation._where(rm.batch_validation.control, job))
                .values(service_turn=rm.batch_validation.control.c.service_turn+1))
            if batch['service_turn'] % 2 == 0:
                used = rm.batch_validation.advance(connection, job, min(limit, rm.batch_validation.MAX_PAGE))
                if used:
                    return used
    if state['seed_phase'] != 'DONE':
        return seed(connection, job, limit)
    reason = blocked(connection, stamp, batch_comparison=False)
    if reason:
        if state['blocked_reason'] != reason or state['state'] == 'READY':
            connection.execute(update(control).where(control.c.execution_id == job['execution_id'])
                .values(state='WAITING', blocked_reason=reason, ready_at=None))
            connection.execute(update(rm.generation_rebuild.jobs).where(rm.generation_rebuild.jobs.c.id == 1,
                rm.generation_rebuild.jobs.c.state == 'READY').values(state='VALIDATING'))
        return 0
    item = None
    for status in ('PENDING', 'ERROR', 'MISMATCH'):
        query = select(checks).where(checks.c.execution_id == job['execution_id'], checks.c.status == status)
        if source_live is not None:
            query=query.where((checks.c.scope_type!=source_comparison.SCOPE)|(checks.c.scope_id!=source_live))
        if status != 'PENDING':
            query = query.where(checks.c.retry_at <= stamp)
        item = connection.execute(query.order_by(checks.c.retry_at,
            checks.c.scope_type, checks.c.scope_id).limit(1)).mappings().first()
        if item:
            break
    if item is None:
        # Partial proof is useful for progress, never permission to promote.
        reason = blocked(connection, stamp)
        if reason:
            connection.execute(update(control).where(control.c.execution_id == job['execution_id'])
                .values(state='WAITING', blocked_reason=reason, ready_at=None))
            return 0
        unfinished = any(connection.execute(select(checks.c.scope_id).where(checks.c.execution_id == job['execution_id'],
            checks.c.status == status).limit(1)).first() for status in ('PENDING', 'ERROR', 'MISMATCH'))
        if not unfinished and state['state'] != 'READY':
            changed = connection.execute(update(control).where(control.c.execution_id == job['execution_id'],
                control.c.seed_phase == 'DONE', control.c.mutation_version == state['mutation_version'])
                .values(state='READY', ready_at=stamp, blocked_reason=None))
            if changed.rowcount:
                connection.execute(update(rm.generation_rebuild.jobs).where(rm.generation_rebuild.jobs.c.id == 1).values(state='READY'))
                return 1
        return 0
    scope, identity = item['scope_type'], item['scope_id']
    if scope==series_comparison.SCOPE:
        return series_comparison.advance_source(connection,job,identity,limit)
    if scope==source_comparison.SCOPE:
        return source_comparison.advance(connection,job,identity,limit)
    if scope == 'ui/wave-report':
        return _report_result(connection, job, item, stamp)
    if scope in {'ui/source-cost', 'ui/project-cost'}:
        try:
            with connection.begin_nested():
                financial.reserve(connection, job, scope[3:-5], identity, stamp)
        except Exception as error:
            connection.execute(update(checks).where(checks.c.execution_id == job['execution_id'],
                checks.c.scope_type == scope, checks.c.scope_id == identity).values(status='ERROR',
                    attempts=item['attempts']+1, compared_at=stamp, error_code=type(error).__name__[:80],
                    retry_at=stamp+timedelta(seconds=30), active_hash=None, candidate_hash=None))
        return 1
    values = dict(compared_at=stamp, attempts=item['attempts']+1, error_code=None,
        active_hash=None, candidate_hash=None, retry_at=stamp)
    try:
        with connection.begin_nested():
            active = rm.state(connection)
            left = fresh(connection, active, scope, identity, stamp)
            with context.candidate():
                private = rm.state(connection)
                right = fresh(connection, private, scope, identity, stamp)
                a, b = canonical(scope, left), canonical(scope, right)
                values.update(active_hash=hashlib.sha256(rm.dumps(a).encode()).hexdigest(),
                    candidate_hash=hashlib.sha256(rm.dumps(b).encode()).hexdigest())
                equal = matches(a, b)
                # A comparison is not an observed sample or a publication
                # failure. Never re-date private points or overwrite a veto.
                if equal and not _express_point(scope, identity):
                    if right is None:
                        from sqlalchemy import delete
                        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id == private['tenant_id'],
                            rm.snapshots.c.scope_type == scope, rm.snapshots.c.scope_id == identity))
                        if scope == 'ui/wave-cost':
                            rm.cost_publications.discard(connection, private, identity)
                    else:
                        rm._store(connection, private, scope, identity, int(private['version'])+1, right, computed_at=stamp)
                        connection.execute(update(rm.control).where(rm.control.c.id == 2).values(
                            version=int(private['version'])+1, updated_at=stamp))
                        if scope == 'ui/wave-cost':
                            from app import console_read_panels as panels
                            with panels.building(connection, private['tenant_id']) as view, panels.at_time(stamp):
                                rm.cost_publications.record(connection, private, identity, view, stamp)
            values['status'] = 'MATCH' if equal else 'MISMATCH'
            if not equal:
                values.update(error_code='CONTENT_MISMATCH', retry_at=stamp+timedelta(seconds=60))
    except Exception as error:
        values.update(status='ERROR', error_code=type(error).__name__[:80],
            retry_at=stamp+timedelta(seconds=min(300, 5*2**min(item['attempts'], 6))))
    connection.execute(update(checks).where(checks.c.execution_id == job['execution_id'],
        checks.c.scope_type == scope, checks.c.scope_id == identity).values(**values))
    connection.execute(update(control).where(control.c.execution_id == job['execution_id']).values(
        state='VALIDATING', comparisons=control.c.comparisons+1, last_compared_at=stamp, blocked_reason=None, ready_at=None))
    connection.execute(update(rm.generation_rebuild.jobs).where(rm.generation_rebuild.jobs.c.id == 1).values(state='VALIDATING'))
    return 1


def _report_result(connection, job, item, stamp):
    """Observe real complete parents without _store, version bumps or re-dating."""
    from app import console_read_models as rm, console_generation_context as context
    from app import console_report_generation_observation as observation
    from app import console_report_validation_tracking as tracking
    from app import console_wave_report_frames as frames
    context.require_active()
    frames._check(connection, rm.state(connection))
    identity = item['scope_id']
    before = connection.scalar(select(control.c.mutation_version).where(control.c.execution_id == job['execution_id']))
    witness = tracking.fingerprint(connection)
    values = dict(compared_at=stamp, attempts=item['attempts']+1, error_code=None,
        active_hash=None, candidate_hash=None, retry_at=stamp)
    def observe(current):
        present = connection.scalar(select(rm.snapshots.c.scope_id).where(
            rm.snapshots.c.tenant_id == current['tenant_id'], rm.snapshots.c.scope_type == 'ui/wave-report',
            rm.snapshots.c.scope_id == identity))
        if present is None:
            # A settled, derived tombstone is different from a missing parent.
            exists = connection.scalar(select(rm.ledger.c.entity_id).where(
                rm.ledger.c.tenant_id == current['tenant_id'], rm.ledger.c.entity_type == 'waves',
                rm.ledger.c.entity_id == identity))
            if exists is not None:
                raise rm.ProjectionUnavailable('Relatório publicado ainda indisponível.')
            return None
        return jsonable_encoder(observation.observe(connection, current, identity, stamp))
    try:
        with connection.begin_nested():
            left = observe(rm.state(connection))
            with context.candidate():
                right = observe(rm.state(connection))
            values.update(active_hash=hashlib.sha256(rm.dumps(left).encode()).hexdigest(),
                candidate_hash=hashlib.sha256(rm.dumps(right).encode()).hexdigest())
            equal = matches(left, right)  # Literal provider text, not generic ISO coercion.
            values['status'] = 'MATCH' if equal else 'MISMATCH'
            if not equal:
                values.update(error_code='CONTENT_MISMATCH', retry_at=stamp+timedelta(seconds=60))
    except Exception as error:
        values.update(status='ERROR', error_code=type(error).__name__[:80],
            retry_at=stamp+timedelta(seconds=min(300, 5*2**min(item['attempts'], 6))))
    # Never overwrite an invalidation that committed during the observation.
    version = select(control.c.execution_id).where(control.c.execution_id == job['execution_id'],
        control.c.mutation_version == before).exists()
    if witness != tracking.fingerprint(connection):
        return 1  # Global fence schedules a finite reset on the next turn.
    connection.execute(update(checks).where(checks.c.execution_id == job['execution_id'],
        checks.c.scope_type == 'ui/wave-report', checks.c.scope_id == identity, version).values(**values))
    connection.execute(update(control).where(control.c.execution_id == job['execution_id']).values(
        state='VALIDATING', comparisons=control.c.comparisons+1, last_compared_at=stamp, blocked_reason=None, ready_at=None))
    connection.execute(update(rm.generation_rebuild.jobs).where(rm.generation_rebuild.jobs.c.id == 1).values(state='VALIDATING'))
    return 1


def _financial_result(connection, job, pair, stamp):
    """Use only the explicit frozen pair's evidence, never reprice in a GET."""
    from app import console_read_models as rm
    status = pair['state'] if pair['state'] in {'MATCH', 'MISMATCH'} else 'ERROR'
    connection.execute(update(checks).where(checks.c.execution_id == job['execution_id'],
        checks.c.scope_type == 'ui/'+pair['scope_type']+'-cost', checks.c.scope_id == pair['scope_id'])
        .values(status=status, attempts=checks.c.attempts+1, compared_at=stamp,
            error_code=pair['error_code'], active_hash=pair['active_hash'], candidate_hash=pair['candidate_hash'],
            retry_at=stamp if status == 'MATCH' else stamp+timedelta(seconds=30)))
    connection.execute(update(control).where(control.c.execution_id == job['execution_id']).values(
        state='VALIDATING', comparisons=control.c.comparisons+1, last_compared_at=stamp,
        blocked_reason=None, ready_at=None))
    connection.execute(update(rm.generation_rebuild.jobs).where(rm.generation_rebuild.jobs.c.id == 1)
        .values(state='VALIDATING'))


def _inventory_identity(value):
    return '<retained-inventory>' if isinstance(value, str) and re.fullmatch('[0-9a-f]{32}', value) else value


def _sparse(value):
    if not isinstance(value, dict):
        return value
    return {key: _sparse(item) for key, item in value.items() if not (type(item) in (int, float) and item == 0)}


def canonical(scope, payload):
    from app.console_read_panels import _canonical
    value = deepcopy(payload)
    if scope == 'source' and isinstance(value, dict):
        if isinstance(value.get('managerial'), dict) and 'inventory_generation' in value['managerial']:
            value['managerial']['inventory_generation'] = _inventory_identity(value['managerial']['inventory_generation'])
        for key in ('totals', 'all_totals', 'metadata_metrics', 'queue'):
            if key in value:
                value[key] = _sparse(value[key])
    if scope == 'executive' and isinstance(value, dict):
        for source in value.get('sources', []):
            if isinstance(source, dict) and 'inventory_generation' in source:
                source['inventory_generation'] = _inventory_identity(source['inventory_generation'])
    return _canonical(value)


def _express_point(scope, identity):
    from app import express_queue, restore_slack
    return identity == 0 and scope in (restore_slack.SCOPE, restore_slack.FAILURE_SCOPE, express_queue.SCOPE)


def fresh(connection, current, scope, identity, stamp):
    """No inventory/backlog query; UI builders keep their existing write guard."""
    from app import console_read_models as rm, console_read_panels as panels
    if _express_point(scope, identity):
        from app import console_restore_risk, express_queue, restore_slack
        # Success and failure keys describe the same observation. Compare
        # its inputs at one instant, not either generation's recovery streak.
        # Use the forecast directly: building observability also syncs clocks.
        with panels.building(connection, current['tenant_id']) as view, panels.at_time(stamp):
            forecast = console_restore_risk.forecast(view, stamp)
            budget = restore_slack.prepare(view, forecast, stamp, current['generation'])
            budget['healthy_samples'] = 0
            result = {'budget': budget}
            if scope == express_queue.SCOPE:
                result['queue'] = express_queue.prepare(view, budget, stamp)
            return jsonable_encoder(result)
    if scope.startswith('ui/'):
        family = scope[3:]
        if family not in panels.FAMILIES | panels.INTERNAL_FAMILIES:
            raise ValueError('Unknown validation panel')
        with panels.building(connection, current['tenant_id']) as view, panels.at_time(stamp):
            value = panels.build_payload(view.session, family, identity)
        if family in ('operations', 'observability') and value is not None:
            value = {key: item for key, item in value.items() if key not in ('disk', 'console_presence')}
        return jsonable_encoder(value)
    if scope == 'executive':
        project = connection.execute(text('SELECT id,name FROM migration_projects WHERE id=:id'), {'id': identity}).mappings().first()
        if project is None:
            return None
        source_ids = list(connection.scalars(text('SELECT id FROM sources WHERE migration_project_id=:id ORDER BY id'),
            {'id': identity}))
        # A damaged old serialized source snapshot must not become the
        # reference for its own replacement. Build only from indexed derived
        # cells/frozen membership and small metadata, never original objects.
        payloads = [rm.scope_payload(connection, current, 'source', source) for source in source_ids]
        if any(not value or not value.get('source') for value in payloads):
            raise rm.ProjectionUnavailable('Source coverage is incomplete for executive validation')
        return rm.executive_contract(project, payloads)
    if scope not in ('source', 'wave', 'project', 'queue-project'):
        raise ValueError('Unknown validation scope')
    return rm.scope_payload(connection, current, scope, identity)
