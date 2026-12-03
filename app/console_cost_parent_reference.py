"""Explicit, bounded original-inventory reference for financial reader rollout.

No GET starts or advances this work. A request fixes one published document;
normal Root units independently scan the original source/key index in pages.
Relevant input changes invalidate the proof, never become a mixed observation.
Only financial publication is reserved; business workers remain independent.
"""

from collections import defaultdict
import json
import time
from types import SimpleNamespace
import uuid

from sqlalchemy import and_, case, delete, func, inspect, or_, select, tuple_, update

from app import console_cost_parent_state as state, console_cost_parent_driver as driver
from app import console_cost_parent_context as context, console_cost_parent_comparison as comparison
from app import console_cost_frames as frames, cost_aggregates as money, cost_quantities as quantities

FAMILIES = {'source-cost': 'source', 'project-cost': 'project'}


class Changed(ValueError):
    pass


class Pending(ValueError):
    pass


class Mismatch(ValueError):
    pass


def get(connection, tenant, scope, identity):
    return connection.execute(select(*_columns()).where(state.key(state.references, tenant, scope, identity))).mappings().first()


def _columns():
    limits = {'point_json': 16384, 'aggregate_json': 16384, 'clear_cursor': 256, 'object_key': 2048}
    return [func.substr(column, 1, limits[column.name]+1).label(column.name) if column.name in limits else column
        for column in state.references.columns]


def active(connection, current, token):
    if not token:
        return None
    return connection.execute(select(*_columns()).where(state.references.c.tenant_id == current['tenant_id'],
        state.references.c.request_token == token, state.references.c.status == 'SCANNING').limit(1)).mappings().first()


def pinned(connection, tenant, document):
    return connection.execute(select(state.references.c.scope_id).where(state.references.c.tenant_id == tenant,
        state.references.c.document_generation == document, state.references.c.status == 'SCANNING').limit(1)).first() is not None


def _set(connection, row, **values):
    from app import console_read_models as rm
    connection.execute(update(state.references).where(state.key(state.references, row['tenant_id'], row['scope_type'],
        row['scope_id']), state.references.c.request_token == row['request_token']).values(updated_at=rm.now(), **values))


def _pending(connection, current, row):
    """Indexed current/previous-owner seeks; unrelated object traffic can run."""
    from app import console_read_models as rm
    table = rm.changes
    scopes = ([row['scope_id']] if row['scope_type'] == 'source' else select(state.owners.c.source_id).where(
        state.owners.c.tenant_id == current['tenant_id'], state.owners.c.project_id == row['scope_id']))
    for owner in rm.capture_namespace.input_tenants(current):
        base = table.c.tenant_id == owner
        if connection.execute(select(table.c.entity_id).where(base, table.c.entity_type.in_(context.KINDS)).limit(1)).first():
            return True
        for column in (table.c.source_id, table.c.previous_source_id):
            if connection.execute(select(table.c.entity_id).where(base, column.in_(scopes),
                table.c.entity_type.in_(('objects', 'waves'))).limit(1)).first():
                return True
        if connection.execute(select(table.c.entity_id).where(base, table.c.source_id.is_(None),
            table.c.entity_type.in_(('objects', 'waves', 'migration_projects'))).limit(1)).first():
            return True
    return False


def _guard(connection, current, row, *, reservation=True):
    from app import console_read_models as rm
    frames._owned(connection, current, write=True)
    control = state.head(connection, current['tenant_id'])
    if (not control or not control['enabled'] or control['epoch'] != row['epoch']
            or (reservation and control['comparison_id'] != row['request_token'])
            or state.input_revision(connection, current['tenant_id'], row['scope_type'], row['scope_id']) != row['captured_revision']):
        raise Changed('Financial reference inputs changed')
    point = comparison.validate_point(json.loads(row['point_json']))
    if point['namespace'] != current['tenant_id']:
        raise Changed('Financial reference belongs to another namespace')
    value = driver.read_document(connection, current, row['scope_type'], row['scope_id'], include_parts=False)
    document = value['manifest']
    if (document['document_generation'] != point['document'] or document['frame_generation'] != point['frame']
            or document['input_revision'] is None or document['input_revision'] != row['captured_revision']
            or document['header_hash'] != point['header_hash']):
        raise Changed('Financial reference document changed')
    frame = frames.get(connection, current, point['frame'])
    frames._compatible(connection, current, frame)
    if not rm.scopes.covers_reader(connection, row['scope_type'], row['scope_id']):
        raise Changed('Financial reference cohort changed')
    if _pending(connection, current, row):
        raise Pending('Financial reference awaits applied inputs')
    return point


def _report(row, *, promoted=False):
    # Do NOT include the private key cursor, report/context JSON or raw vectors.
    return dict(family=row['scope_type']+'-cost', scope_id=row['scope_id'], state=row['status'], phase=row['phase'],
        matches=row['status'] == 'MATCH', promoted=promoted, error_code=row['error_code'],
        sources_checked=row['source_count'], objects_checked=row['object_count'], waves_checked=row['wave_count'])


def _finish(connection, current, row, status, *, error=None, reservation=True):
    from app import console_read_models as rm
    if status not in {'MATCH', 'MISMATCH', 'STALE', 'ERROR', 'CANCELLED'}:
        raise ValueError('Invalid financial reference outcome')
    if status == 'MATCH' and row['promote_requested']:
        _guard(connection, current, row, reservation=reservation)
        if row['scope_type'] == 'project' and not rm.route_enabled(connection, 'project-summary', row['scope_id']):
            raise Changed('Persisted operational project summary must be promoted first')
        manifest = connection.execute(select(state.documents.c.version).where(state.key(state.documents,
            current['tenant_id'], row['scope_type'], row['scope_id']))).scalar_one()
        rm._upsert(connection, rm.routes, dict(tenant_id=rm.route_owner(current), route=row['scope_type']+'-cost',
            scope_id=row['scope_id'], enabled=True, verified_version=manifest, verified_at=rm.now()),
            ('tenant_id', 'route', 'scope_id'), ('enabled', 'verified_version', 'verified_at'))
    _set(connection, row, status=status, phase='DONE', error_code=error, promote_requested=row['promote_requested'])
    connection.execute(update(state.control).where(state.control.c.tenant_id == current['tenant_id'],
        state.control.c.comparison_id == row['request_token']).values(comparison_id=None))


def configure_reader(engine, family, identity, *, promote=False, demote=False, cancel=False):
    from app import main, console_read_models as rm, console_generation_rebuild as rebuild
    from app.console_generation_admin import admitted
    rm.generation_context.require_active()
    if family not in FAMILIES or type(identity) is not int or identity <= 0 or sum((bool(promote), bool(demote), bool(cancel))) > 1:
        raise ValueError('Invalid financial reference scope/action')
    scope = FAMILIES[family]
    with admitted(engine), rm.projection_transaction(engine) as connection:
        if not rm._lock(connection):
            raise rm.ProjectionUnavailable('Aguarde a unidade atual do consolidador.')
        current = rm.state(connection)
        row = get(connection, current['tenant_id'], scope, identity)
        if demote or cancel:
            if row and row['status'] == 'SCANNING':
                _finish(connection, current, row, 'CANCELLED')
            if demote:
                connection.execute(update(rm.routes).where(rm.routes.c.tenant_id == rm.route_owner(current),
                    rm.routes.c.route == family, rm.routes.c.scope_id == identity).values(enabled=False))
            return dict(family=family, scope_id=identity, state='CANCELLED', enabled=False if demote else None)
        rebuild.require_idle(connection)
        if scope == 'project' and promote and not rm.route_enabled(connection, 'project-summary', identity):
            raise rm.ProjectionUnavailable('Promova primeiro project-summary deste projeto; nenhum resumo pesado será composto na leitura.')
        if connection.scalar(select(main.RuntimeSettings.cost_estimation_enabled).where(main.RuntimeSettings.id == 1)) is not True:
            raise rm.ProjectionUnavailable('Custos desabilitados; leitura financeira não promovida.')
        if row and row['status'] == 'SCANNING':
            if promote:
                _set(connection, row, promote_requested=True)
            return _report(row)
        try:
            if row and row['status'] == 'MATCH':
                _guard(connection, current, row, reservation=False)
                if promote:
                    promoted = dict(row, promote_requested=True)
                    _finish(connection, current, promoted, 'MATCH', reservation=False)
                return _report(row, promoted=promote)
        except (Changed, Pending, ValueError):
            pass  # A new explicit request must fix a fresh current document.
        control = state.head(connection, current['tenant_id'])
        if not control or not control['enabled'] or control['comparison_id'] or control['active_scope'] or control['index_phase'] != 'DONE':
            raise rm.ProjectionUnavailable('Produtor financeiro ocupado ou não habilitado; tente após concluir o frame atual.')
        if not any(index['column_names'][:3] == ['source_id', 'object_key', 'id'] for index in inspect(connection).get_indexes('objects')):
            raise rm.ProjectionUnavailable('Referência exige o índice source/key/id existente; nenhum índice foi criado.')
        try:
            point = comparison.describe(connection, current, scope, identity)
            document = driver.read_document(connection, current, scope, identity, include_parts=False)['manifest']
            revision = state.input_revision(connection, current['tenant_id'], scope, identity)
            if document['input_revision'] is None or document['input_revision'] != revision or document['epoch'] != control['epoch']:
                raise Changed('A new complete financial document is required')
            token = uuid.uuid4().hex
            values = dict(tenant_id=current['tenant_id'], scope_type=scope, scope_id=identity, input_revision=revision,
                request_token=token, document_generation=point['document'], frame_generation=point['frame'],
                status='SCANNING', phase='CLEAR', point_json=rm.dumps(point), captured_revision=revision,
                epoch=control['epoch'], promote_requested=promote, source_cursor=0, source_id=None, object_key='', object_id=0,
                context_cursor=0, wave_cursor=0, source_count=0, context_count=0, wave_count=0, object_count=0,
                aggregate_json=rm.dumps(money.empty()), currency=None, clear_cursor='[]', error_code=None,
                requested_at=rm.now(), updated_at=rm.now())
            _guard(connection, current, values, reservation=False)
        except (Changed, Pending, ValueError) as error:
            raise rm.ProjectionUnavailable('Documento financeiro ainda não está alinhado aos insumos aplicados; aguarde nova publicação.') from error
        rm._upsert(connection, state.references, values, ('tenant_id', 'scope_type', 'scope_id'),
            tuple(key for key in values if key not in {'tenant_id', 'scope_type', 'scope_id'}))
        connection.execute(update(state.control).where(state.control.c.tenant_id == current['tenant_id']).values(comparison_id=token))
        return _report(values)


def _raw_cells(connection, row, keys):
    table = state.reference_cells
    found = {(kind, identity):(raw, latest) for kind, identity, raw, latest in connection.execute(select(
        table.c.cell_type, table.c.cell_id, func.substr(table.c.metrics_json, 1, frames.MAX_METRICS_BYTES+1), table.c.latest_active_start_us).where(
            state.key(table, row['tenant_id'], row['scope_type'], row['scope_id']),
            tuple_(table.c.cell_type, table.c.cell_id).in_(sorted(keys))))} if keys else {}
    at = driver._time(json.loads(row['point_json'])['reference_at'])
    result = {}
    for key in keys:
        raw, latest = found.get(key, ('{}', None))
        metrics, observed = frames._metrics(raw, at, latest)
        result[key] = dict(metrics=metrics, latest_active_start_us=latest, observed_gib_months=observed)
    return result


def _same_quantities(raw, frozen):
    sparse = lambda value: {key:item for key,item in value.items() if item != 0}
    return (sparse(raw['metrics']) == sparse(frozen['metrics']) and
        raw['latest_active_start_us'] == frozen['latest_active_start_us'] and raw['observed_gib_months'] == frozen['observed_gib_months'])


def _clear(connection, row, limit):
    table = state.reference_cells
    condition = state.key(table, row['tenant_id'], row['scope_type'], row['scope_id'])
    cursor = json.loads(row['clear_cursor'])
    if cursor:
        condition &= tuple_(table.c.cell_type, table.c.cell_id) > tuple(cursor)
    keys = list(connection.execute(select(table.c.cell_type, table.c.cell_id).where(condition)
        .order_by(table.c.cell_type, table.c.cell_id).limit(limit)))
    if keys:
        connection.execute(delete(table).where(condition, tuple_(table.c.cell_type, table.c.cell_id).in_(keys)))
    _set(connection, row, clear_cursor=json.dumps(list(keys[-1])) if keys else row['clear_cursor'],
        **(dict(phase='SOURCES') if len(keys) < limit else {}))
    return max(1, len(keys))


def _source(connection, current, row, point):
    from app import main
    if row['scope_type'] == 'source':
        identity = row['scope_id'] if row['source_cursor'] == 0 else None
        if identity and connection.scalar(select(main.Source.id).where(main.Source.id == identity)) is None:
            raise Changed('Reference source was removed')
    else:
        identity = connection.scalar(select(main.Source.id).where(main.Source.migration_project_id == row['scope_id'],
            main.Source.id > row['source_cursor']).order_by(main.Source.id).limit(1))
    if identity is None:
        _set(connection, row, phase='CONTEXTS')
        return
    stored = comparison._contexts(connection, point, [identity])[identity]
    if stored != context.create(connection, current, identity):
        raise Mismatch('Financial source context differs from original metadata')
    _set(connection, row, source_id=identity, phase='OBJECTS', object_key='', object_id=0)


def _objects(connection, current, row, point, limit, deadline):
    from app import main, console_read_models as rm
    table = main.ObjectRecord.__table__
    fields = ('id', 'wave_id', 'size_bytes', 'storage_class', 'archive_status', 'restored_at', 'transferred_at', 'restore_expires_at')
    rows = connection.execute(select(*(table.c[name] for name in fields), func.substr(table.c.object_key, 1, 2049).label('object_key'))
        .where(table.c.source_id == row['source_id'], tuple_(table.c.object_key, table.c.id) > (row['object_key'], row['object_id']))
        .order_by(table.c.object_key, table.c.id).limit(limit)).mappings().all()
    selected = []
    for item in rows:
        if selected and time.monotonic() >= deadline:
            break
        if not isinstance(item['object_key'], str) or len(item['object_key']) > 2048:
            raise ValueError('Invalid private reference cursor')
        selected.append(item)
    keys = {('source', row['source_id'])} | {('wave', item['wave_id']) for item in selected if item['wave_id'] is not None}
    cells = _raw_cells(connection, row, keys)
    for item in selected:
        contribution = quantities.contribution(size_bytes=item['size_bytes'], storage_class=item['storage_class'],
            requires_restore=main.object_requires_restore(SimpleNamespace(**item)), multipart_part_mib=point['part_mib'],
            restored_at=item['restored_at'], transferred_at=item['transferred_at'], expires_at=item['restore_expires_at'],
            at=driver._time(point['reference_at']))
        for key in [('source', row['source_id'])]+([('wave', item['wave_id'])] if item['wave_id'] is not None else []):
            cell = cells[key]
            for name, value in contribution.metrics.items():
                cell['metrics'][name] = cell['metrics'].get(name, 0)+value
            if key[0] == 'source' and item['wave_id'] is None:
                for name, value in (('unassigned_objects', 1), ('unassigned_bytes', contribution.metrics['bytes'])):
                    cell['metrics'][name] = cell['metrics'].get(name, 0)+value
            if contribution.active_open and contribution.metrics.get('observed_open_bytes'):
                previous = cell['latest_active_start_us']
                cell['latest_active_start_us'] = contribution.open_start_us if previous is None else max(previous, contribution.open_start_us)
    if selected:
        values = [dict(tenant_id=row['tenant_id'], scope_type=row['scope_type'], scope_id=row['scope_id'], cell_type=kind,
            cell_id=identity, metrics_json=rm.dumps(cell['metrics']), latest_active_start_us=cell['latest_active_start_us'])
            for (kind, identity), cell in cells.items()]
        rm._upsert(connection, state.reference_cells, values, ('tenant_id', 'scope_type', 'scope_id', 'cell_type', 'cell_id'),
            ('metrics_json', 'latest_active_start_us'), bulk_parameters=True)
    done = len(rows) < limit and len(selected) == len(rows)
    _set(connection, row, object_key=selected[-1]['object_key'] if selected else row['object_key'],
        object_id=selected[-1]['id'] if selected else row['object_id'], object_count=row['object_count']+len(selected),
        **(dict(phase='CHECK_SOURCE') if done else {}))
    return max(1, len(selected))


def _check_source(connection, current, row, point):
    raw = _raw_cells(connection, row, {('source', row['source_id'])})[('source', row['source_id'])]
    frozen = comparison._quantities(connection, point, 'source', [row['source_id']])[row['source_id']]
    if not _same_quantities(raw, frozen):
        raise Mismatch('Original source quantities differ')
    _set(connection, row, source_count=row['source_count']+1, source_cursor=row['source_id'], source_id=None, phase='SOURCES')


def _contexts(connection, current, row, point, limit):
    from app import main
    page = comparison.page(connection, current, point, phase='contexts', after=row['context_cursor'], limit=min(limit, 100))
    for value in page['values']:
        original = connection.execute(select(main.Source.id, main.Source.migration_project_id).where(main.Source.id == value['source_id'])).first()
        if original is None or (row['scope_type'] == 'project' and original[1] != row['scope_id']):
            raise Mismatch('Extra reference document source')
    count = row['context_count']+len(page['values'])
    if page['done'] and count != row['source_count']:
        raise Mismatch('Original source membership differs')
    _set(connection, row, context_cursor=page['cursor'], context_count=count,
        **(dict(phase='WAVES') if page['done'] else {}))
    return page['used']


def _waves(connection, current, row, point, limit):
    from app import main, console_read_models as rm, cost_wave_metadata
    table = main.Wave.__table__
    query = select(table.c.id, table.c.source_id, table.c.restore_tier, table.c.restore_days).where(table.c.id > row['wave_cursor'])
    if row['scope_type'] == 'source':
        query = query.where(table.c.source_id == row['scope_id'])
    else:
        query = query.join(main.Source, main.Source.id == table.c.source_id).where(main.Source.migration_project_id == row['scope_id'])
    originals = connection.execute(query.order_by(table.c.id).limit(min(limit, 100))).mappings().all()
    page = comparison.page(connection, current, point, phase='waves', after=row['wave_cursor'], limit=min(limit, 100))
    if [item['id'] for item in originals] != [item['wave_id'] for item in page['values']]:
        raise Mismatch('Original wave membership differs')
    keys = {('wave', value['id']) for value in originals} | {('source', value['source_id']) for value in originals}
    cells = _raw_cells(connection, row, keys)
    contexts = comparison._contexts(connection, point, sorted({value['source_id'] for value in originals}))
    aggregate = json.loads(row['aggregate_json'])
    currency = row['currency']
    for original, value in zip(originals, page['values']):
        if any(original[field] != value['policy'][field] for field in cost_wave_metadata.FIELDS):
            raise Mismatch('Original wave policy differs')
        raw = cells[('wave', original['id'])]
        if not _same_quantities(raw, value['quantities']):
            raise Mismatch('Original wave quantities differ')
        raw_wave = dict(raw, part_mib=point['part_mib'])
        raw_source = cells[('source', original['source_id'])]
        estimate = context.estimate(contexts[original['source_id']], dict(value['policy'], wave_id=original['id']), raw_wave, raw_source)
        expected = money.contribution(estimate)
        if expected != value['priced'] or money.wave_row(expected) != value['public']:
            raise Mismatch('Original financial wave estimate differs')
        aggregate = money.combine(aggregate, expected)
        currency = expected['currency'] if currency is None else currency
    count = row['wave_count']+len(originals)
    if page['done'] and count != point['header']['waves']:
        raise Mismatch('Original wave count differs')
    _set(connection, row, aggregate_json=rm.dumps(aggregate), currency=currency, wave_count=count,
        wave_cursor=page['cursor'], **(dict(phase='SEAL') if page['done'] else {}))
    return page['used']


def _seal(connection, current, row, point):
    aggregate = json.loads(row['aggregate_json'])
    if row['scope_type'] == 'source':
        original = _raw_cells(connection, row, {('source', row['scope_id'])})[('source', row['scope_id'])]['metrics']
        source = comparison._contexts(connection, point, [row['scope_id']])[row['scope_id']]
        expected = money.source_contract(aggregate, source_id=row['scope_id'], source_name=source['source_name'],
            connection_label=source['connection_label'], first_currency=row['currency'],
            unassigned_objects=original.get('unassigned_objects', 0), unassigned_bytes=original.get('unassigned_bytes', 0), wave_estimates=[])
        del expected['wave_estimates']
    else:
        expected = money.project_contract(aggregate, first_currency=row['currency'])
    if expected != point['header']:
        raise Mismatch('Original financial aggregate differs')
    _finish(connection, current, row, 'MATCH')


def advance(connection, current, row, at, limit, *, deadline=None):
    """One page/checkpoint in the existing maintenance-admitted Root unit."""
    if type(limit) is not int or not 1 <= limit <= 1000:
        raise ValueError('Invalid financial reference budget')
    frames._owned(connection, current, write=True)
    if row['tenant_id'] != current['tenant_id']:
        raise ValueError('Financial reference namespace changed')
    used = 1
    try:
        with connection.begin_nested():
            point = _guard(connection, current, row)
            phase = row['phase']
            if phase == 'CLEAR':
                used = _clear(connection, row, limit)
            elif phase == 'SOURCES':
                _source(connection, current, row, point)
            elif phase == 'OBJECTS':
                used = _objects(connection, current, row, point, limit, float('inf') if deadline is None else deadline)
            elif phase == 'CHECK_SOURCE':
                _check_source(connection, current, row, point)
            elif phase == 'CONTEXTS':
                used = _contexts(connection, current, row, point, limit)
            elif phase == 'WAVES':
                used = _waves(connection, current, row, point, limit)
            elif phase == 'SEAL':
                _seal(connection, current, row, point)
                return 1
            else:
                raise ValueError('Invalid financial reference phase')
            _guard(connection, current, row)
        return used
    except Pending:
        return used  # Attempted work is bounded even when its savepoint rolls back.
    except Exception as error:
        status = 'STALE' if isinstance(error, Changed) else 'MISMATCH' if isinstance(error, Mismatch) else 'ERROR'
        _finish(connection, current, row, status, error=type(error).__name__[:80])
        return limit
