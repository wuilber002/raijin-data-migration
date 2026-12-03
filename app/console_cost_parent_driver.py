"""Admitted, bounded producer for immutable source/project financial documents.

This is not an HTTP fallback. One capturing frame belongs to one durable job;
object deltas coalesce another request without rewinding the current document.
All cursors, priced parts and folds commit in the Root writer transaction.
"""

from datetime import timedelta
from contextlib import contextmanager
import json
import time

from sqlalchemy import delete, func, or_, select, text, tuple_, update

from app import console_cost_parent_state as state, console_cost_parent_context as context
from app import console_cost_parent_builds as builds, console_cost_frames as frames
from app import console_cost_wave_frames as waves, console_cost_units as units
from app import cost_aggregates as math


def _control(connection, current, **values):
    connection.execute(update(state.control).where(state.control.c.tenant_id == current['tenant_id']).values(**values))


def _job(connection, row, **values):
    connection.execute(update(state.jobs).where(state.key(state.jobs, row['tenant_id'],
        row['scope_type'], row['scope_id'])).values(**values))


def _ledger(connection, current, kind, identity):
    from app import console_read_models as rm
    raw = connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id == current['tenant_id'],
        rm.ledger.c.entity_type == kind, rm.ledger.c.entity_id == identity))
    return json.loads(raw) if raw is not None else None


def _retire(connection, current, document, at, *, grace):
    from app import console_read_models as rm
    if document is None or not document.get('document_generation'):
        return
    values = dict(tenant_id=current['tenant_id'], document_generation=document['document_generation'],
        frame_generation=document['frame_generation'], not_before=at+timedelta(seconds=60 if grace else 0),
        phase=0, cursor_json='[]', failures=0)
    rm._upsert(connection, state.retired, values, ('tenant_id', 'document_generation'), ('not_before',))


def _prefix(page, deadline):
    selected = []
    for item in page:
        if selected and time.monotonic() >= deadline:
            break
        selected.append(item)
    return selected


def _index(connection, current, row, at, limit, deadline):
    """Applied metadata replay then sweep; no original inventory or COUNT."""
    from app import console_read_models as rm
    tenant, phase, cursor = current['tenant_id'], row['index_phase'], row['index_cursor']
    if phase in {'REPLAY', 'PROJECTS'}:
        kind = 'sources' if phase == 'REPLAY' else 'migration_projects'
        page = connection.execute(select(rm.ledger.c.entity_id, rm.ledger.c.payload_json).where(
            rm.ledger.c.tenant_id == tenant, rm.ledger.c.entity_type == kind,
            rm.ledger.c.entity_id > cursor).order_by(rm.ledger.c.entity_id).limit(limit)).all()
        fetched = len(page)
        selected = []
        dirty = set()
        for identity, raw in page:
            if selected and time.monotonic() >= deadline:
                break
            selected.append((identity, raw))
            payload = json.loads(raw)
            if phase == 'REPLAY':
                rm._upsert(connection, state.owners, dict(tenant_id=tenant, source_id=identity,
                    project_id=payload.get('p')), ('tenant_id', 'source_id'), ('project_id',))
                dirty.add(('source', identity))
                if payload.get('p') is not None:
                    dirty.add(('project', payload['p']))
            else:
                dirty.add(('project', identity))
        page = selected
        state.enqueue(connection, current, dirty, at)
        if fetched < limit and len(page) == fetched:
            _control(connection, current, index_phase='PROJECTS' if phase == 'REPLAY' else 'SWEEP', index_cursor=0)
        else:
            _control(connection, current, index_cursor=page[-1][0])
        return max(1, len(page))
    page = connection.execute(select(state.owners.c.source_id, state.owners.c.project_id).where(
        state.owners.c.tenant_id == tenant, state.owners.c.source_id > cursor)
        .order_by(state.owners.c.source_id).limit(limit)).all()
    fetched = len(page)
    page = _prefix(page, deadline)
    if page:
        live = set(connection.scalars(select(rm.ledger.c.entity_id).where(rm.ledger.c.tenant_id == tenant,
            rm.ledger.c.entity_type == 'sources', rm.ledger.c.entity_id.in_([item[0] for item in page]))))
        removed = [identity for identity, _project in page if identity not in live]
        if removed:
            connection.execute(delete(state.owners).where(state.owners.c.tenant_id == tenant,
                state.owners.c.source_id.in_(removed)))
            state.enqueue(connection, current, {('source', identity) for identity in removed} |
                {('project', project) for identity, project in page if identity in removed and project is not None}, at)
    if fetched < limit and len(page) == fetched:
        # Do not swallow a policy invalidation that occurred during replay.
        _control(connection, current, index_phase='DONE', index_cursor=0)
    else:
        _control(connection, current, index_cursor=page[-1][0])
    return max(1, len(page))


def _broadcast(connection, current, row, at, limit, deadline):
    requested = row['broadcast_started']
    cursor = row['broadcast_cursor']
    if requested <= row['broadcast_done']:
        requested, cursor = row['broadcast_requested'], 0
    page = connection.execute(select(state.owners.c.source_id, state.owners.c.project_id).where(
        state.owners.c.tenant_id == current['tenant_id'], state.owners.c.source_id > cursor)
        .order_by(state.owners.c.source_id).limit(limit)).all()
    fetched = len(page)
    page = _prefix(page, deadline)
    dirty = {('source', identity) for identity, _project in page}
    dirty.update(('project', project) for _identity, project in page if project is not None)
    state.enqueue(connection, current, dirty, at, wake=True)
    _control(connection, current, broadcast_started=requested, broadcast_cursor=page[-1][0] if page else cursor,
        **(dict(broadcast_done=requested) if fetched < limit and len(page) == fetched else {}))
    return max(1, len(page))


def _finish_job(connection, current, row, at):
    latest = state.get_job(connection, row['tenant_id'], row['scope_type'], row['scope_id'])
    if latest['requested_order'] > row['started_order']:
        _job(connection, row, phase='QUEUED', first_order=latest['requested_order'], started_order=None,
            due_at=at, failures=0, error_code=None, frame_generation=None, document_generation=None,
            source_cursor=None, source_id=None, wave_cursor=None, has_open_cost=None, epoch=None,
            started_root_version=None)
    else:
        connection.execute(delete(state.jobs).where(state.key(state.jobs, row['tenant_id'], row['scope_type'], row['scope_id'])))
    _control(connection, current, active_scope=None, active_id=None)


def _start(connection, current, row, control, at):
    from app import console_read_models as rm
    identity, scope = row['scope_id'], row['scope_type']
    if not connection.scalar(select(rm.facts.checkpoint.c.done).where(
            rm.facts.checkpoint.c.tenant_id == current['tenant_id'], rm.facts.checkpoint.c.entity_type == 'waves')):
        raise rm.ProjectionUnavailable('Metadados financeiros de waves aguardando replay.')
    if _ledger(connection, current, 'sources' if scope == 'source' else 'migration_projects', identity) is None:
        old = connection.execute(select(state.documents).where(state.key(state.documents, current['tenant_id'], scope, identity))).mappings().first()
        if old:
            _retire(connection, current, dict(old), at, grace=True)
            connection.execute(delete(state.documents).where(state.key(state.documents, current['tenant_id'], scope, identity)))
            connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id == current['tenant_id'],
                rm.snapshots.c.scope_type == 'ui/'+scope+'-cost', rm.snapshots.c.scope_id == identity))
        _finish_job(connection, current, dict(row, started_order=row['requested_order']), at)
        return
    if not rm.scopes.covers_reader(connection, scope, identity):
        # A frozen pilot may contain only part of a project. Never manufacture
        # a complete empty/partial project cost that could surface on expansion.
        _finish_job(connection, current, dict(row, started_order=row['requested_order']), at)
        return
    quantities = units.head(connection, current['tenant_id'])
    gen = units._generation(connection, current['tenant_id'], quantities['active_generation'])
    basis = math.basis_version(namespace=current['tenant_id'], scope=scope, identity=identity,
        financial_version=control['epoch'], quantity_generation=gen['generation'],
        quantity_policy_version=gen['policy_version'], part_mib=gen['part_mib'])
    frame = frames.begin(connection, current, basis=basis, reference_at=at)
    document = builds.begin(connection, current, scope=scope, identity=identity, basis=basis, reference_at=at)
    _job(connection, row, phase='SOURCE', started_order=row['requested_order'], epoch=control['epoch'],
        frame_generation=frame['generation'], document_generation=document['generation'],
        source_cursor=0, source_id=None, wave_cursor=0, has_open_cost=False,
        started_root_version=current['version'], input_revision=state.input_revision(connection, current['tenant_id'], scope, identity))
    _control(connection, current, active_scope=scope, active_id=identity)


def _source(connection, current, row):
    from app import console_read_models as rm
    identity = row['scope_id'] if row['scope_type'] == 'source' and row['source_cursor'] == 0 else None
    if row['scope_type'] == 'project':
        identity = connection.scalar(select(state.owners.c.source_id).where(
            state.owners.c.tenant_id == current['tenant_id'], state.owners.c.project_id == row['scope_id'],
            state.owners.c.source_id > row['source_cursor']).order_by(state.owners.c.source_id).limit(1))
    if identity is None:
        _job(connection, row, phase='PUBLISH', source_id=None)
        return
    value = context.create(connection, current, identity)
    if row['scope_type'] == 'project' and value['project_id'] != row['scope_id']:
        raise ValueError('Parent financial owner changed')
    frames.freeze(connection, current, row['frame_generation'], [('source', identity)])
    connection.execute(state.contexts.insert().values(tenant_id=current['tenant_id'],
        document_generation=row['document_generation'], source_id=identity, payload_json=rm.dumps(value)))
    _job(connection, row, phase='WAVES', source_id=identity, wave_cursor=0)


def _waves(connection, current, row, limit, deadline):
    """Two-dimensional source/wave cursor; page checkpoint owns the fold.

    Project traversal is not globally increasing by wave ID. The standalone
    staging feed_page cursor therefore cannot be reused or silently bypassed:
    this exact durable job and its checkpoint authorize the compensation here.
    """
    frame = frames.get(connection, current, row['frame_generation'])
    document = builds._building(connection, current, row['document_generation'], frame['basis_version'])
    if document['enumerated']:
        raise ValueError('Parent wave document was already enumerated')
    latest = state.get_job(connection, current['tenant_id'], row['scope_type'], row['scope_id'])
    if any(latest[field] != row[field] for field in ('phase', 'source_id', 'wave_cursor', 'document_generation')):
        raise ValueError('Stale parent source/wave checkpoint')
    raw = connection.scalar(select(state.contexts.c.payload_json).where(state.contexts.c.tenant_id == current['tenant_id'],
        state.contexts.c.document_generation == row['document_generation'], state.contexts.c.source_id == row['source_id']))
    source = context.validate(json.loads(raw))
    source_units = frames.read_frozen(connection, current, row['frame_generation'], 'source', row['source_id'])
    page = waves.source_page(connection, current, row['frame_generation'], source_id=row['source_id'],
        after=row['wave_cursor'], limit=limit)
    identities, estimates, opened = [], {}, row['has_open_cost']
    for identity in page['identities']:
        if identities and time.monotonic() >= deadline:
            break
        waves.freeze(connection, current, row['frame_generation'], [identity])
        policy = waves.read_frozen(connection, current, row['frame_generation'], identity)
        if policy is not None and policy['source_id'] == row['source_id']:
            frames.freeze(connection, current, row['frame_generation'], [('wave', identity)])
            quantity = frames.read_frozen(connection, current, row['frame_generation'], 'wave', identity)
            estimates[identity] = context.estimate(source, dict(policy, wave_id=identity), quantity, source_units)
            opened = opened or quantity['metrics'].get('observed_open_bytes', 0) > 0
        identities.append(identity)
    # An excluded candidate may already have been counted under its old
    # source earlier in this same project. It still advances/pays the cursor,
    # but must never compensate away that immutable earlier contribution.
    builds._apply(connection, document, sorted(estimates), estimates)
    done = page['done'] and len(identities) == len(page['identities'])
    _job(connection, row, wave_cursor=identities[-1] if identities else row['wave_cursor'], has_open_cost=opened,
        **(dict(phase='SOURCE', source_cursor=row['source_id'], source_id=None) if done else {}))
    return max(1, len(identities))


def _publish(connection, current, row, control, at):
    from app import console_read_models as rm
    tenant, generation = current['tenant_id'], row['document_generation']
    frame = frames.get(connection, current, row['frame_generation'])
    candidate = builds._building(connection, current, generation, frame['basis_version'])
    values = json.loads(candidate['metrics_json'])
    first = connection.scalar(select(builds.parts.c.packet_json).where(builds._key(builds.parts, tenant, generation))
        .order_by(builds.parts.c.wave_id).limit(1))
    packet = json.loads(first) if first is not None else None
    if packet is not None:
        math.validate_packet(packet)
    currency = packet['currency'] if packet is not None else None
    if row['scope_type'] == 'source':
        source = context.validate(json.loads(connection.scalar(select(state.contexts.c.payload_json).where(
            state.contexts.c.tenant_id == tenant, state.contexts.c.document_generation == generation,
            state.contexts.c.source_id == row['scope_id']))))
        quantity = frames.read_frozen(connection, current, row['frame_generation'], 'source', row['scope_id'])['metrics']
        header = math.source_contract(values, source_id=row['scope_id'], source_name=source['source_name'],
            connection_label=source['connection_label'], first_currency=currency,
            unassigned_objects=quantity.get('unassigned_objects', 0),
            unassigned_bytes=quantity.get('unassigned_bytes', 0), wave_estimates=[])
        # The immutable manifest owns all parts; the header must not pretend
        # its deliberately absent list is an empty, complete public report.
        del header['wave_estimates']
    else:
        header = math.project_contract(values, first_currency=currency)
    condition = state.key(state.documents, tenant, row['scope_type'], row['scope_id'])
    previous = connection.execute(select(state.documents).where(condition)).mappings().first()
    connection.execute(update(builds.generations).where(builds._key(builds.generations, tenant, generation)).values(enumerated=True))
    builds.seal(connection, current, generation, basis=frame['basis_version'])
    frames.seal(connection, current, row['frame_generation'])
    record = dict(tenant_id=tenant, scope_type=row['scope_type'], scope_id=row['scope_id'],
        document_generation=generation, frame_generation=row['frame_generation'],
        version=(previous['version']+1) if previous else 1, epoch=control['epoch'],
        quantity_generation=frame['quantity_generation'], part_mib=frame['part_mib'], policy_version=frame['policy_version'],
        reference_at=frame['reference_at'], published_at=at, header_json=rm.dumps(header),
        refresh_pending=False, next_refresh_at=at+timedelta(seconds=15) if row['has_open_cost'] else None,
        applied_root_version=row['started_root_version'], header_hash=context.inputs.digest(header), input_revision=row['input_revision'])
    rm._upsert(connection, state.documents, record, ('tenant_id', 'scope_type', 'scope_id'),
        tuple(key for key in record if key not in {'tenant_id', 'scope_type', 'scope_id'}))
    if previous:
        _retire(connection, current, dict(previous), at, grace=True)
    _finish_job(connection, current, row, at)
    # Small publication evidence enrolls and invalidates generation proofs via
    # the existing transactional snapshot mechanism. It is NOT a fake empty
    # financial DTO, and no public reader uses it as the report body.
    rm._store(connection, current, 'ui/'+row['scope_type']+'-cost', row['scope_id'], current['version'],
        dict(financial_document=generation, financial_frame=row['frame_generation'],
            document_version=record['version'], header_hash=record['header_hash']), computed_at=at)


def _due(connection, current, at):
    condition = state.documents.c.tenant_id == current['tenant_id']
    # Separate sparse seeks: no OR that makes the planner sort/filter history.
    row = connection.execute(select(state.documents).where(condition,
        state.documents.c.refresh_pending.is_(False), state.documents.c.next_refresh_at <= at)
        .order_by(state.documents.c.next_refresh_at, state.documents.c.scope_type, state.documents.c.scope_id).limit(1)).mappings().first()
    if row is None:
        row = connection.execute(select(state.documents).where(condition,
            state.documents.c.next_refresh_at.is_not(None), state.documents.c.refresh_pending.is_(False),
            state.documents.c.reference_at > at).order_by(state.documents.c.reference_at,
                state.documents.c.scope_type, state.documents.c.scope_id).limit(1)).mappings().first()
    return row


def work_pending(connection, current, at):
    row = state.head(connection, current['tenant_id'])
    if not row or not row['enabled'] or (row['retry_at'] is not None and _time(row['retry_at']) > _time(at)):
        return False
    if not current['baseline_complete'] or current['state'] != 'SHADOW':
        return False
    from app import console_cost_parent_reference as reference
    if reference.active(connection, current, row['comparison_id']):
        return True
    if row['index_phase'] != 'DONE' or row['broadcast_requested'] > row['broadcast_done'] or row['active_scope']:
        return True
    inputs_ready = not units.pending(connection, current, at) and not context.pending(connection, current)
    return bool((not row['comparison_id'] and inputs_ready and connection.execute(select(state.jobs.c.scope_id).where(state.jobs.c.tenant_id == current['tenant_id'],
        state.jobs.c.phase == 'QUEUED').limit(1)).first())
        or connection.execute(select(state.jobs.c.scope_id).where(state.jobs.c.tenant_id == current['tenant_id'],
            state.jobs.c.phase == 'RETRY', state.jobs.c.due_at <= at).limit(1)).first()
        or (not row['comparison_id'] and _due(connection, current, at)) or connection.execute(select(state.retired.c.document_generation).where(
            state.retired.c.tenant_id == current['tenant_id'], state.retired.c.not_before <= at,
            or_(state.retired.c.retry_at.is_(None), state.retired.c.retry_at <= at)).limit(1)).first())


def _time(at):
    from app.console_read_facts import timestamp
    return timestamp(at)


def advance(connection, current, at, limit, *, deadline=None):
    """One resumable transition/page, including empty-page/checkpoint charges."""
    from app import console_read_models as rm
    frames._owned(connection, current, write=True)
    if type(limit) is not int or not 1 <= limit <= 1000:
        raise ValueError('Invalid parent producer budget')
    if not work_pending(connection, current, at):
        return 0
    deadline = float('inf') if deadline is None else deadline
    row = state.head(connection, current['tenant_id'])
    from app import console_cost_parent_reference as reference
    validation = reference.active(connection, current, row['comparison_id'])
    if validation:
        return reference.advance(connection, current, validation, at, limit, deadline=deadline)
    if row['index_phase'] != 'DONE':
        return _index(connection, current, row, at, limit, deadline)
    # Alternate policy walks and documents rather than starving a large
    # project when pricing inputs change again during a broadcast.
    _control(connection, current, turn=row['turn']+1)
    if row['turn'] % 4 == 0 and row['broadcast_requested'] > row['broadcast_done']:
        return _broadcast(connection, current, row, at, limit, deadline)
    # A priced wave creates a part plus two COW vectors. Retirement therefore
    # needs more row allowance than construction, or continuous copies would
    # accumulate old generations indefinitely. Keep a construction turn even
    # under an eligible GC backlog; absent GC, all turns remain available.
    if row['turn'] % 5 != 0:
        collected = collect(connection, current, at, limit)
        if collected:
            return collected
    retry = None
    if not row['active_scope'] or row['turn'] % 4 == 2:
        retry = connection.execute(select(state.jobs).where(state.jobs.c.tenant_id == current['tenant_id'],
            state.jobs.c.phase == 'RETRY', state.jobs.c.due_at <= at)
            .order_by(state.jobs.c.due_at, state.jobs.c.first_order, state.jobs.c.scope_type, state.jobs.c.scope_id).limit(1)).mappings().first()
    if retry:
        _job(connection, retry, phase='QUEUED')
        return 1
    if row['active_scope']:
        job = state.get_job(connection, current['tenant_id'], row['active_scope'], row['active_id'])
        if job is None:
            raise ValueError('Parent producer active job is missing')
    else:
        if row['comparison_id']:
            if row['broadcast_requested'] > row['broadcast_done']:
                return _broadcast(connection, current, row, at, limit, deadline)
            return collect(connection, current, at, limit)
        due = _due(connection, current, at)
        if due:
            state.enqueue(connection, current, {(due['scope_type'], due['scope_id'])}, at)
            connection.execute(update(state.documents).where(state.key(state.documents, current['tenant_id'],
                due['scope_type'], due['scope_id'])).values(refresh_pending=True))
            return 1
        job = connection.execute(select(state.jobs).where(state.jobs.c.tenant_id == current['tenant_id'],
            state.jobs.c.phase == 'QUEUED').order_by(state.jobs.c.first_order, state.jobs.c.scope_type,
                state.jobs.c.scope_id).limit(1)).mappings().first()
        if job is None:
            if row['broadcast_requested'] > row['broadcast_done']:
                return _broadcast(connection, current, row, at, limit, deadline)
            return collect(connection, current, at, limit)
    try:
        with connection.begin_nested():
            if job['phase'] == 'QUEUED':
                if units.pending(connection, current, at) or context.pending(connection, current):
                    return 0
                orphan = frames.capturing(connection, current)
                if orphan:
                    frames.abort(connection, current, orphan['generation'], ValueError('OrphanParentFrame'))
                    _retire(connection, current, dict(document_generation=orphan['generation'],
                        frame_generation=orphan['generation']), at, grace=False)
                    return 1
                _start(connection, current, job, row, at)
            else:
                frame = frames.get(connection, current, job['frame_generation'])
                if not frame or frame['state'] != 'CAPTURING' or job['epoch'] != row['epoch']:
                    raise ValueError('Parent financial policy changed')
                frames._compatible(connection, current, frame)
                if job['phase'] == 'SOURCE':
                    _source(connection, current, job)
                elif job['phase'] == 'WAVES':
                    return _waves(connection, current, job, limit, deadline if deadline is not None else float('inf'))
                elif job['phase'] == 'PUBLISH':
                    _publish(connection, current, job, row, at)
                else:
                    raise ValueError('Invalid parent producer phase')
        return 1
    except Exception as error:
        frame = frames.get(connection, current, job['frame_generation']) if job['frame_generation'] else None
        if frame and frame['state'] == 'CAPTURING':
            frames.abort(connection, current, frame['generation'], error)
        _retire(connection, current, dict(job), at, grace=False)
        _job(connection, job, phase='RETRY', failures=job['failures']+1, error_code=type(error).__name__[:80],
            due_at=at+timedelta(seconds=min(300, 5*2**min(job['failures'], 6))),
            frame_generation=None, document_generation=None, started_order=None,
            source_cursor=None, source_id=None, wave_cursor=None, epoch=None)
        _control(connection, current, active_scope=None, active_id=None)
        return 1


def guarded_advance(connection, current, at, limit, *, deadline=None):
    try:
        with connection.begin_nested():
            return advance(connection, current, at, limit, deadline=deadline)
    except Exception as error:
        state.invalidate(connection, current, at, error)
        return limit


def collect(connection, current, at, limit):
    """Bounded retirement; never delete a current document or active job."""
    from app import console_read_models as rm
    row = connection.execute(select(state.retired).where(state.retired.c.tenant_id == current['tenant_id'],
        state.retired.c.not_before <= at, or_(state.retired.c.retry_at.is_(None), state.retired.c.retry_at <= at))
        .order_by(state.retired.c.not_before, state.retired.c.document_generation).limit(1)).mappings().first()
    if row is None:
        return 0
    condition = (state.retired.c.tenant_id == current['tenant_id']) & (state.retired.c.document_generation == row['document_generation'])
    try:
        with connection.begin_nested():
            from app import console_cost_parent_validation as validation
            if validation.pinned(connection, current['tenant_id'], row['document_generation']):
                raise ValueError('Cannot collect a pinned financial comparison document')
            from app import console_cost_parent_reference as reference
            if reference.pinned(connection, current['tenant_id'], row['document_generation']):
                raise ValueError('Cannot collect a pinned financial reference document')
            for table in (state.documents, state.jobs):
                if connection.execute(select(table.c.scope_id).where(table.c.tenant_id == current['tenant_id'],
                    table.c.document_generation == row['document_generation']).limit(1)).first():
                    raise ValueError('Cannot collect a current parent document')
            active = frames.capturing(connection, current)
            if active and active['generation'] == row['frame_generation']:
                raise ValueError('Cannot collect a capturing parent frame')
            phases = ((state.contexts, 'document_generation', ('source_id',)),
                (builds.parts, 'generation', ('wave_id',)), (builds.dirty, 'generation', ('wave_id',)),
                (builds.generations, 'generation', ('generation',)), (waves.copies, 'generation', ('wave_id',)),
                (frames.quantities, 'generation', ('scope_type', 'scope_id')),
                (frames.frames, 'generation', ('generation',)))
            phase = row['phase']
            if not 0 <= phase < len(phases):
                raise ValueError('Invalid parent retirement phase')
            table, column, keys = phases[phase]
            predicate = (table.c.tenant_id == current['tenant_id']) & (table.c[column] == (
                row['frame_generation'] if phase >= 4 else row['document_generation']))
            cursor = json.loads(row['cursor_json'])
            if cursor:
                predicate &= tuple_(*(table.c[key] for key in keys)) > tuple(cursor)
            page = connection.execute(select(*(table.c[key] for key in keys)).where(predicate)
                .order_by(*(table.c[key] for key in keys)).limit(limit)).all()
            if page:
                connection.execute(delete(table).where(predicate, tuple_(*(table.c[key] for key in keys)).in_([tuple(item) for item in page])))
            if len(page) < limit and phase == len(phases)-1:
                connection.execute(delete(state.retired).where(condition))
            else:
                connection.execute(update(state.retired).where(condition).values(
                    phase=phase+1 if len(page) < limit else phase,
                    cursor_json='[]' if len(page) < limit else rm.dumps(list(page[-1])), failures=0, error_code=None, retry_at=None))
            return max(1, len(page))
    except Exception as error:
        connection.execute(update(state.retired).where(condition).values(failures=row['failures']+1,
            error_code=type(error).__name__[:80], retry_at=at+timedelta(seconds=30)))
        return 1


@contextmanager
def document_snapshot(engine):
    """One read-only MVCC snapshot for the namespace, header and all pages."""
    from app import console_read_models as rm
    with engine.connect() as connection:
        if connection.dialect.name == 'postgresql':
            connection = connection.execution_options(isolation_level='REPEATABLE READ')
        with connection.begin():
            if connection.dialect.name == 'postgresql':
                connection.execute(text('SET TRANSACTION READ ONLY'))
            elif connection.dialect.name == 'sqlite':
                # sqlite3 otherwise defers BEGIN until a write, allowing a
                # SELECT-only SQLAlchemy transaction to observe several heads.
                connection.exec_driver_sql('BEGIN')
            yield connection, rm.state(connection)


def read_document(connection, current, scope, identity, *, after_wave_id=0, limit=200, include_parts=True):
    """Internal RR reader: only an immutable header and bounded stored parts.

    A public adapter still needs its scope authorization/rollout and namespace
    comparison gate. Reading never creates demand, queues or missing summaries.
    """
    frames._owned(connection, current)
    builds._identities([], limit)
    if scope not in {'source', 'project'} or type(identity) is not int or identity <= 0:
        raise ValueError('Invalid financial document scope')
    columns = [func.substr(column, 1, 16385).label(column.name) if column.name == 'header_json' else column
        for column in state.documents.columns]
    row = connection.execute(select(*columns).where(state.key(state.documents, current['tenant_id'], scope, identity))).mappings().first()
    if row is None:
        from app import console_read_models as rm
        raise rm.ProjectionUnavailable('Resumo financeiro em preparação.')
    document = builds.get(connection, current, row['document_generation'])
    frame = frames.get(connection, current, row['frame_generation'])
    from app import cost_quantities, cost_wave_metadata
    if (not document or document['state'] != 'SEALED' or not frame or frame['state'] != 'SEALED'
            or document['basis_version'] != frame['basis_version'] or document['scope_type'] != scope
            or document['scope_id'] != identity or _time(document['reference_at']) != _time(row['reference_at'])
            or _time(frame['reference_at']) != _time(row['reference_at'])
            or frame['membership_version'] != cost_wave_metadata.VERSION
            or frame['policy_version'] != cost_quantities.QUANTITY_VERSION):
        raise ValueError('Financial document manifest is inconsistent')
    if (row['quantity_generation'] != frame['quantity_generation'] or row['part_mib'] != frame['part_mib']
            or row['policy_version'] != frame['policy_version'] or document['basis_version'] != math.basis_version(
                namespace=current['tenant_id'], scope=scope, identity=identity, financial_version=row['epoch'],
                quantity_generation=row['quantity_generation'], quantity_policy_version=row['policy_version'], part_mib=row['part_mib'])):
        raise ValueError('Financial document basis is inconsistent')
    if not isinstance(row['header_json'], str) or len(row['header_json']) > 16384:
        raise ValueError('Invalid financial document header size')
    header = json.loads(row['header_json'])
    if not isinstance(header, dict) or type(header.get('waves')) is not int or header['waves'] < 0 or 'wave_estimates' in header:
        raise ValueError('Invalid financial document header')
    if context.inputs.digest(header) != row['header_hash'] or header['waves'] != json.loads(document['metrics_json'])['waves']:
        raise ValueError('Financial document header proof changed')
    if type(include_parts) is not bool:
        raise ValueError('Invalid financial document detail switch')
    parts = builds.read_sealed_page(connection, current, row['document_generation'], after_wave_id=after_wave_id,
        limit=limit, require_proof=True) if include_parts else []
    return dict(manifest=dict(row), header=header, parts=parts)
