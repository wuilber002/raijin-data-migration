"""Durable scoped parent work, metadata ownership and immutable document heads."""

from datetime import timedelta
import json

from sqlalchemy import (BigInteger, Boolean, Column, DateTime, Index, Integer, MetaData, case,
    String, Table, Text, delete, select, update)

metadata = MetaData()
control = Table('console_cost_parent_control', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('enabled', Boolean, nullable=False),
    Column('quantity_demand', Boolean, nullable=False), Column('epoch', BigInteger, nullable=False),
    Column('sequence', BigInteger, nullable=False), Column('turn', BigInteger, nullable=False),
    Column('index_phase', String(16), nullable=False), Column('index_cursor', BigInteger, nullable=False),
    Column('broadcast_requested', BigInteger, nullable=False), Column('broadcast_started', BigInteger, nullable=False),
    Column('broadcast_cursor', BigInteger, nullable=False), Column('broadcast_done', BigInteger, nullable=False),
    Column('active_scope', String(16)), Column('active_id', BigInteger), Column('failures', Integer, nullable=False),
    Column('error_code', String(80)), Column('retry_at', DateTime(timezone=True)),
    Column('comparison_id', String(32)))
owners = Table('console_cost_parent_sources', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('source_id', BigInteger, primary_key=True),
    Column('project_id', BigInteger),
    Index('ix_console_cost_parent_project_sources', 'tenant_id', 'project_id', 'source_id'))
jobs = Table('console_cost_parent_jobs', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('scope_type', String(16), primary_key=True),
    Column('scope_id', BigInteger, primary_key=True), Column('first_order', BigInteger, nullable=False),
    Column('requested_order', BigInteger, nullable=False), Column('started_order', BigInteger),
    Column('due_at', DateTime(timezone=True), nullable=False), Column('failures', Integer, nullable=False),
    Column('error_code', String(80)), Column('phase', String(16), nullable=False),
    Column('epoch', BigInteger), Column('frame_generation', String(32)), Column('document_generation', String(32)),
    Column('source_cursor', BigInteger), Column('source_id', BigInteger), Column('wave_cursor', BigInteger),
    Column('has_open_cost', Boolean),
    Column('started_root_version', BigInteger),
    Column('input_revision', BigInteger),
    Index('ix_console_cost_parent_job_due', 'tenant_id', 'phase', 'due_at', 'first_order', 'scope_type', 'scope_id'),
    Index('ix_console_cost_parent_job_fifo', 'tenant_id', 'phase', 'first_order', 'scope_type', 'scope_id'),
    Index('ix_console_cost_parent_job_document', 'tenant_id', 'document_generation'))
contexts = Table('console_cost_parent_contexts', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('document_generation', String(32), primary_key=True),
    Column('source_id', BigInteger, primary_key=True), Column('payload_json', Text, nullable=False))
documents = Table('console_cost_parent_documents', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('scope_type', String(16), primary_key=True),
    Column('scope_id', BigInteger, primary_key=True), Column('document_generation', String(32), nullable=False),
    Column('frame_generation', String(32), nullable=False), Column('version', BigInteger, nullable=False),
    Column('epoch', BigInteger, nullable=False), Column('quantity_generation', String(32), nullable=False),
    Column('part_mib', Integer, nullable=False), Column('policy_version', Integer, nullable=False),
    Column('reference_at', DateTime(timezone=True), nullable=False), Column('published_at', DateTime(timezone=True), nullable=False),
    Column('header_json', Text, nullable=False), Column('next_refresh_at', DateTime(timezone=True)),
    Column('header_hash', String(64), nullable=False),
    Column('refresh_pending', Boolean, nullable=False),
    Column('applied_root_version', BigInteger, nullable=False),
    Column('input_revision', BigInteger),
    Index('ix_console_cost_parent_refresh', 'tenant_id', 'refresh_pending', 'next_refresh_at', 'scope_type', 'scope_id'))
Index('ix_console_cost_parent_document_generation', documents.c.tenant_id, documents.c.document_generation)
Index('ix_console_cost_parent_rewind', documents.c.tenant_id, documents.c.reference_at,
    documents.c.scope_type, documents.c.scope_id,
    postgresql_where=(documents.c.next_refresh_at.is_not(None) & documents.c.refresh_pending.is_(False)),
    sqlite_where=(documents.c.next_refresh_at.is_not(None) & documents.c.refresh_pending.is_(False)))
retired = Table('console_cost_parent_retired', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('document_generation', String(32), primary_key=True),
    Column('frame_generation', String(32), nullable=False), Column('not_before', DateTime(timezone=True), nullable=False),
    Column('phase', Integer, nullable=False), Column('cursor_json', Text, nullable=False),
    Column('failures', Integer, nullable=False), Column('error_code', String(80)),
    Column('retry_at', DateTime(timezone=True)),
    Index('ix_console_cost_parent_retired_due', 'tenant_id', 'not_before', 'document_generation'))

# Independent, explicitly requested administrative reference. No object is
# copied here: the cursor is private and cells retain only additive vectors.
references = Table('console_cost_parent_references', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('scope_type', String(16), primary_key=True),
    Column('scope_id', BigInteger, primary_key=True), Column('input_revision', BigInteger, nullable=False, default=0),
    Column('status', String(16), nullable=False, default='UNVERIFIED'), Column('request_token', String(32)),
    Column('document_generation', String(32)), Column('frame_generation', String(32)),
    Column('phase', String(16)), Column('point_json', Text), Column('captured_revision', BigInteger),
    Column('epoch', BigInteger), Column('promote_requested', Boolean, nullable=False, default=False),
    Column('source_cursor', BigInteger, nullable=False, default=0), Column('source_id', BigInteger),
    Column('object_key', Text, nullable=False, default=''), Column('object_id', BigInteger, nullable=False, default=0),
    Column('context_cursor', BigInteger, nullable=False, default=0), Column('wave_cursor', BigInteger, nullable=False, default=0),
    Column('source_count', BigInteger, nullable=False, default=0), Column('context_count', BigInteger, nullable=False, default=0),
    Column('wave_count', BigInteger, nullable=False, default=0), Column('object_count', BigInteger, nullable=False, default=0),
    Column('aggregate_json', Text), Column('currency', String(8)), Column('clear_cursor', Text),
    Column('error_code', String(80)), Column('requested_at', DateTime(timezone=True)), Column('updated_at', DateTime(timezone=True)),
    Index('ix_console_cost_parent_reference_token', 'tenant_id', 'request_token', 'status'),
    Index('ix_console_cost_parent_reference_document', 'tenant_id', 'document_generation', 'status'),
    Index('ix_console_cost_parent_reference_status', 'tenant_id', 'status', 'scope_type', 'scope_id'))
reference_cells = Table('console_cost_parent_reference_cells', metadata,
    Column('tenant_id', String(64), primary_key=True), Column('scope_type', String(16), primary_key=True),
    Column('scope_id', BigInteger, primary_key=True), Column('cell_type', String(16), primary_key=True),
    Column('cell_id', BigInteger, primary_key=True), Column('metrics_json', Text, nullable=False),
    Column('latest_active_start_us', BigInteger))

# A single bounded comparison checkpoint per replacement execution. It pins
# both explicit immutable generations, never "whatever the latest head is".
# This is execution-scoped proof history, NOT a tenant-prefixed namespace
# table. Its bounded cleanup follows the validation history, not namespace GC.
comparison_metadata = MetaData()
comparisons = Table('console_cost_parent_comparisons', comparison_metadata,
    Column('execution_id', String(32), primary_key=True), Column('comparison_id', String(32), nullable=False),
    Column('scope_type', String(16), nullable=False), Column('scope_id', BigInteger, nullable=False),
    Column('active_tenant', String(64), nullable=False), Column('candidate_tenant', String(64), nullable=False),
    Column('state', String(16), nullable=False), Column('reference_at', DateTime(timezone=True)),
    Column('active_document', String(32)), Column('candidate_document', String(32)),
    Column('active_frame', String(32)), Column('candidate_frame', String(32)),
    Column('active_point_json', Text), Column('candidate_point_json', Text),
    Column('phase', String(16), nullable=False), Column('cursor_id', BigInteger, nullable=False),
    Column('context_count', BigInteger, nullable=False), Column('wave_count', BigInteger, nullable=False),
    Column('active_hash', String(64)), Column('candidate_hash', String(64)), Column('error_code', String(80)),
    Column('created_at', DateTime(timezone=True), nullable=False), Column('updated_at', DateTime(timezone=True), nullable=False),
    Index('ix_console_cost_parent_comparison_active', 'active_tenant', 'state', 'active_document'),
    Index('ix_console_cost_parent_comparison_candidate', 'candidate_tenant', 'state', 'candidate_document'))


def head(connection, tenant):
    return connection.execute(select(control).where(control.c.tenant_id == tenant)).mappings().first()


def key(table, tenant, scope, identity):
    return (table.c.tenant_id == tenant) & (table.c.scope_type == scope) & (table.c.scope_id == identity)


def get_job(connection, tenant, scope, identity):
    return connection.execute(select(jobs).where(key(jobs, tenant, scope, identity))).mappings().first()


def input_revision(connection, tenant, scope, identity):
    value = connection.scalar(select(references.c.input_revision).where(key(references, tenant, scope, identity)))
    return value if value is not None else 0


def touch_inputs(connection, current, scopes, at):
    """Only financial input mutations; enqueue/clock refresh alone is not one."""
    values = sorted(set(scopes))
    if len(values) > 4000 or any(scope not in {'source', 'project'} or type(identity) is not int or identity <= 0
            for scope, identity in values):
        raise ValueError('Invalid bounded financial input revisions')
    if not values:
        return
    if connection.dialect.name == 'postgresql':
        from sqlalchemy.dialects.postgresql import insert
    else:
        from sqlalchemy.dialects.sqlite import insert
    statement = insert(references)
    connection.execute(statement.on_conflict_do_update(index_elements=['tenant_id', 'scope_type', 'scope_id'],
        set_=dict(input_revision=references.c.input_revision+1, updated_at=at,
            status=case((references.c.status == 'MATCH', 'STALE'), else_=references.c.status),
            error_code=case((references.c.status == 'MATCH', 'INPUT_CHANGED'), else_=references.c.error_code))),
        [dict(tenant_id=current['tenant_id'], scope_type=scope, scope_id=identity, input_revision=1,
            updated_at=at) for scope, identity in values])


def demand(connection):
    """Internal consumer request, independent of the public UI cost switch."""
    from app import console_read_models as rm
    if not connection.dialect.has_table(connection, control.name):
        return False
    current = rm.state(connection)
    row = head(connection, current['tenant_id'])
    return bool(row and row['enabled'] and row['quantity_demand'])


def configure(connection, current, *, enabled):
    from app import console_read_models as rm, console_cost_frames as frames
    frames._owned(connection, current, write=True)
    if type(enabled) is not bool:
        raise ValueError('Invalid parent producer switch')
    tenant = current['tenant_id']
    row = head(connection, tenant)
    if row is None:
        connection.execute(control.insert().values(tenant_id=tenant, enabled=enabled, quantity_demand=enabled,
            epoch=0, sequence=0, turn=0, index_phase='REPLAY', index_cursor=0, broadcast_requested=1,
            broadcast_started=0, broadcast_cursor=0, broadcast_done=0, failures=0))
    else:
        connection.execute(update(control).where(control.c.tenant_id == tenant).values(enabled=enabled,
            quantity_demand=enabled, retry_at=None, failures=0,
            broadcast_requested=control.c.broadcast_requested+int(enabled)))
    # configuration() is transaction cached; explicit writer intent changes it.
    connection.info.pop('console_cost_configuration', None)
    connection.info.pop(('console_cost_configuration', False), None)
    from app import console_generation_context
    for demand_allowed in (False, True):
        connection.info.pop(('console_cost_configuration', demand_allowed, console_generation_context.slot()), None)


def enqueue(connection, current, scopes, at, *, wake=False):
    from app import console_read_models as rm
    values = sorted(set(scopes))
    if len(values) > 4000 or any(scope not in {'source', 'project'} or type(identity) is not int or identity <= 0
            for scope, identity in values):
        raise ValueError('Invalid bounded parent scopes')
    row = head(connection, current['tenant_id'])
    # Keep bounded metadata invalidations while execution is disabled. Object
    # reprice jobs are suppressed; their known input revisions still advance.
    # Re-enabling requests an owner broadcast. Never lose a deletion.
    if not row or not values:
        return
    order = row['sequence']+1
    connection.execute(update(control).where(control.c.tenant_id == current['tenant_id']).values(sequence=order))
    if connection.dialect.name == 'postgresql':
        from sqlalchemy.dialects.postgresql import insert
    elif connection.dialect.name == 'sqlite':
        from sqlalchemy.dialects.sqlite import insert
    else:
        raise ValueError('Unsupported parent queue database')
    statement = insert(jobs)
    changes = dict(requested_order=statement.excluded.requested_order)
    if wake:
        changes['due_at'] = statement.excluded.due_at
        changes['phase'] = case((jobs.c.phase == 'RETRY', 'QUEUED'), else_=jobs.c.phase)
    connection.execute(statement.on_conflict_do_update(index_elements=['tenant_id', 'scope_type', 'scope_id'],
        set_=changes), [dict(tenant_id=current['tenant_id'], scope_type=scope, scope_id=identity,
            first_order=order, requested_order=order, due_at=at, failures=0, phase='QUEUED') for scope, identity in values])


def enqueue_sources(connection, current, source_ids, at):
    ids = sorted(set(source_ids))
    if len(ids) > 2000 or any(type(identity) is not int or identity <= 0 for identity in ids):
        raise ValueError('Invalid bounded parent sources')
    row = head(connection, current['tenant_id'])
    if not row or not ids:
        return
    scopes = {('source', identity) for identity in ids}
    for offset in range(0, len(ids), 1000):
        scopes.update(('project', identity) for identity in connection.scalars(select(owners.c.project_id).where(
            owners.c.tenant_id == current['tenant_id'], owners.c.source_id.in_(ids[offset:offset+1000]),
            owners.c.project_id.is_not(None))))
    touch_inputs(connection, current, scopes, at)
    if row['enabled']:
        enqueue(connection, current, scopes, at)


def _payload(raw):
    return json.loads(raw) if isinstance(raw, str) else raw


def invalidate(connection, current, at, error):
    from app import console_cost_frames as frames
    connection.execute(update(control).where(control.c.tenant_id == current['tenant_id']).values(
        epoch=control.c.epoch+1, index_phase='REPLAY', index_cursor=0, failures=control.c.failures+1,
        error_code=type(error).__name__[:80], retry_at=at+timedelta(seconds=5)))
    frame = frames.capturing(connection, current)
    if frame:
        frames.abort(connection, current, frame['generation'], error)


def guarded_enqueue_sources(connection, current, source_ids, at):
    row = head(connection, current['tenant_id'])
    if not row or not source_ids:
        return
    try:
        with connection.begin_nested():
            enqueue_sources(connection, current, source_ids, at)
    except Exception as error:
        invalidate(connection, current, at, error)


def observe(connection, current, after, before, at):
    """No global reprice on copies; only old/new affected source/project IDs."""
    from app import console_read_models as rm, console_cost_frames as frames
    row = head(connection, current['tenant_id'])
    if row is None:
        return
    from app.console_cost_parent_context import KINDS
    source_ids, dirty, policy_changed = set(), set(), False
    try:
        with connection.begin_nested():
            for (kind, identity), payload in after.items():
                old = _payload(before.get((kind, identity)))
                if kind in KINDS and ((old or {}).get('cost_input_signature') != (payload or {}).get('cost_input_signature')
                        or (kind == 'sources' and (old or {}).get('p') != (payload or {}).get('p'))):
                    policy_changed = True
                if kind == 'sources':
                    if (old is not None and payload is not None and all(old.get(field) == payload.get(field)
                            for field in ('p', 'cost_input_signature', 'cost_input_version'))):
                        continue
                    source_ids.add(identity)
                    for item in (old, payload):
                        if item and item.get('p') is not None:
                            dirty.add(('project', int(item['p'])))
                    previous_owner = connection.scalar(select(owners.c.project_id).where(
                        owners.c.tenant_id == current['tenant_id'], owners.c.source_id == identity))
                    if previous_owner is not None:
                        dirty.add(('project', previous_owner))
                    if payload is None:
                        connection.execute(delete(owners).where(owners.c.tenant_id == current['tenant_id'], owners.c.source_id == identity))
                    else:
                        rm._upsert(connection, owners, dict(tenant_id=current['tenant_id'], source_id=identity,
                            project_id=payload.get('p')), ('tenant_id', 'source_id'), ('project_id',))
                elif kind == 'waves' and (old is None or payload is None or any((old or {}).get(field) != (payload or {}).get(field)
                        for field in ('s', 'cost_input_signature', 'cost_input_version'))):
                    source_ids.update(int(item['s']) for item in (old, payload) if item and item.get('s') is not None)
                elif kind == 'migration_projects' and (old is None or payload is None):
                    dirty.add(('project', identity))
                    policy_changed = True
            if policy_changed:
                connection.execute(update(control).where(control.c.tenant_id == current['tenant_id']).values(
                    epoch=control.c.epoch+1, broadcast_requested=control.c.broadcast_requested+1))
            if source_ids:
                for offset in range(0, len(source_ids), 1000):
                    page = sorted(source_ids)[offset:offset+1000]
                    dirty.update(('project', identity) for identity in connection.scalars(select(owners.c.project_id).where(
                        owners.c.tenant_id == current['tenant_id'], owners.c.source_id.in_(page), owners.c.project_id.is_not(None))))
                dirty.update(('source', identity) for identity in source_ids)
            touch_inputs(connection, current, dirty, at)
            enqueue(connection, current, dirty, at, wake=policy_changed)
    except Exception as error:
        # Rebuild only this tiny ownership index, with a sweep to remove old
        # deleted owners. Healthy quantities and Root input acknowledgement stay.
        invalidate(connection, current, at, error)


def diagnostics(connection, current):
    """ADMIN samples only; never enumerate inventory or parse report bodies."""
    tenant = current['tenant_id']
    row = head(connection, tenant)
    if row is None:
        return dict(enabled=False, head=None, jobs=dict(items=[], more=False), documents=dict(items=[], more=False),
            retired=dict(items=[], more=False), references=dict(items=[], more=False))
    def sample(statement):
        values = [dict(item) for item in connection.execute(statement.limit(21)).mappings()]
        return dict(items=values[:20], more=len(values) > 20, count_lower_bound=len(values))
    return dict(enabled=bool(row['enabled']), head=dict(row),
        jobs=sample(select(jobs).where(jobs.c.tenant_id == tenant).order_by(jobs.c.phase, jobs.c.first_order,
            jobs.c.scope_type, jobs.c.scope_id)),
        documents=sample(select(documents.c.scope_type, documents.c.scope_id, documents.c.version,
            documents.c.reference_at, documents.c.published_at, documents.c.epoch, documents.c.next_refresh_at,
            documents.c.refresh_pending).where(documents.c.tenant_id == tenant)
            .order_by(documents.c.scope_type, documents.c.scope_id)),
        references=sample(select(references.c.scope_type, references.c.scope_id, references.c.status, references.c.phase,
            references.c.source_count, references.c.object_count, references.c.wave_count, references.c.error_code,
            references.c.requested_at, references.c.updated_at).where(references.c.tenant_id == tenant,
                references.c.status.in_(('SCANNING', 'MATCH', 'MISMATCH', 'STALE', 'ERROR', 'CANCELLED')))
            .order_by(references.c.status, references.c.scope_type, references.c.scope_id)),
        retired=sample(select(retired).where(retired.c.tenant_id == tenant)
            .order_by(retired.c.not_before, retired.c.document_generation)))


def configure_producer(engine, *, enabled):
    """Explicit admitted CLI/admin writer; does not promote any HTTP reader."""
    from app import console_generation_admin as admin, console_generation_context as context
    from app import console_read_models as rm
    context.require_active()
    with admin.admitted(engine), rm.projection_transaction(engine) as connection:
        if not rm._lock(connection):
            raise rm.ProjectionUnavailable('Aguarde a transação atual do consolidador.')
        current = rm.state(connection)
        if current['state'] != 'SHADOW' or not current['capture_enabled'] or not current['baseline_complete']:
            raise rm.ProjectionUnavailable('Baseline ainda em preparação; produtor financeiro não configurado.')
        configure(connection, current, enabled=enabled)
        return diagnostics(connection, current)
