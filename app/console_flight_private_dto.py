"""Canonical private DTO materials for one frozen flight-board point.

This module is intentionally pure: it accepts only already-frozen packets and
sealed private lane values.  It has no ORM model, database query, HTTP route or
reader flag.  Persisting and publishing the final board remain separate gates.
"""
import hashlib
import json

from app import console_flight_dto_inputs as inputs
from app import console_flight_lane_windows as windows
from app import console_flight_queue_projection as projection
from app import console_flight_idle as idle
from app.console_read_facts import timestamp


PROTOCOL = 1
SCOPE = 'FLIGHT_BOARD_PRIVATE_DTO_MATERIALS'
MAX_WAVES = windows.MAX_WAVES
MAX_PAGE = 8
MAX_PACKET = 2 * 1024 * 1024
PAGE_FIELDS = frozenset(('protocol', 'kind', 'after', 'next', 'items'))
OBJECT_FIELDS = frozenset((
    'total_objects', 'total_bytes', 'restored_objects',
    'transferred_objects', 'restore_requested_at', 'first_available_at',
    'last_available_at', 'transfer_started_at', 'transfer_completed_at',
    'nearest_pending_expiry_at',
))
TASK_FIELDS = frozenset(('latest_task_id', 'latest_task_state'))
ATTEMPT_FIELDS = frozenset(('restore_attempt_count', 'latest_restore_attempt'))
BACKLOG_FIELDS = frozenset(('object_count', 'size_bytes', 'progress_bytes',
                            'remaining_bytes'))
GOVERNANCE_FIELDS = frozenset(('capacity', 'occupied', 'backlog_seconds',
    'maximum_buffer_seconds', 'active_restore_waves',
    'submitted_restore_waves', 'active_remaining_bytes'))


def _identity(value, *, nullable=False):
    if value is None and nullable:
        return None
    if type(value) is not int or not 0 < value < 2**63:
        raise ValueError('Invalid private DTO identity')
    return value


def _count(value):
    if type(value) is not int or not 0 <= value < 2**127:
        raise ValueError('Invalid private DTO counter')
    return value


def _time(value):
    if value is None:
        return None
    value = timestamp(value)
    if value is None:
        raise ValueError('Invalid private DTO timestamp')
    return value.isoformat()


def _scalar(kind, value):
    if value is None:
        return None
    if type(value) is not dict or set(value) != set(inputs.FIELDS[kind]):
        raise ValueError('Incomplete private DTO scalar packet')
    encoded = inputs.encode(kind, value).get('flight_dto_input')
    if encoded is None or encoded != value:
        raise ValueError('Invalid private DTO scalar packet')
    return dict(value)


def _objects(value):
    if type(value) is not dict or set(value) != OBJECT_FIELDS:
        raise ValueError('Incomplete private DTO object aggregate')
    result = dict(value)
    for name in ('total_objects', 'total_bytes', 'restored_objects',
                 'transferred_objects'):
        result[name] = _count(value[name])
    if max(result['restored_objects'], result['transferred_objects']) > result['total_objects']:
        raise ValueError('Invalid private DTO object totals')
    for name in OBJECT_FIELDS - {'total_objects', 'total_bytes',
                                  'restored_objects', 'transferred_objects'}:
        result[name] = _time(value[name])
    if ((result['restored_objects'] == 0) != (result['first_available_at'] is None)
            or result['last_available_at'] is not None
            and result['restored_objects'] != result['total_objects']
            or result['transfer_completed_at'] is not None
            and result['transferred_objects'] != result['total_objects']):
        raise ValueError('Invalid private DTO object milestones')
    return result


def _task(value):
    if type(value) is not dict or set(value) != TASK_FIELDS:
        raise ValueError('Incomplete private DTO task head')
    identity = _identity(value['latest_task_id'], nullable=True)
    state = value['latest_task_state']
    if identity is None:
        if state is not None:
            raise ValueError('Invalid empty private DTO task head')
    elif type(state) is not str or not 1 <= len(state) <= 16:
        raise ValueError('Invalid private DTO task state')
    return dict(latest_task_id=identity, latest_task_state=state)


def _attempts(value):
    if type(value) is not dict or set(value) != ATTEMPT_FIELDS:
        raise ValueError('Incomplete private DTO attempt head')
    count = _count(value['restore_attempt_count'])
    latest = value['latest_restore_attempt']
    if count == 0:
        if latest is not None:
            raise ValueError('Invalid empty private DTO attempt head')
    else:
        if type(latest) is not dict or set(latest) != {'id', 'created_at'}:
            raise ValueError('Invalid private DTO attempt head')
        latest = dict(id=_identity(latest['id']), created_at=_time(latest['created_at']))
    return dict(restore_attempt_count=count, latest_restore_attempt=latest)


def wave(*, wave_id, source_id, project_id, run_id, source, project,
         wave, run, objects, task, attempts):
    """Normalize one wave without consulting mutable operational state."""
    wave_id, source_id = _identity(wave_id), _identity(source_id)
    project_id = _identity(project_id, nullable=True)
    run_id = _identity(run_id, nullable=True)
    source = _scalar('sources', source)
    project = _scalar('migration_projects', project) if project_id is not None else None
    wave_value = _scalar('waves', wave)
    run = _scalar('dynamic_pipeline_runs', run) if run_id is not None else None
    if (wave_value['source_id'] != source_id
            or source['migration_project_id'] != project_id
            or wave_value['pipeline_run_id'] != run_id
            or (project_id is None) != (project is None)
            or (run_id is None) != (run is None)
            or run is not None and run['source_id'] != source_id):
        raise ValueError('Private DTO ownership changed')
    return dict(protocol=PROTOCOL, wave_id=wave_id, source_id=source_id,
        project_id=project_id, run_id=run_id, source=source, project=project,
        wave=wave_value, run=run, objects=_objects(objects), task=_task(task),
        attempts=_attempts(attempts))


def validate_wave(value):
    """Rebuild one persisted wave without accepting extra or missing fields."""
    fields = {'protocol', 'wave_id', 'source_id', 'project_id', 'run_id',
              'source', 'project', 'wave', 'run', 'objects', 'task',
              'attempts'}
    if (type(value) is not dict or set(value) != fields
            or value.get('protocol') != PROTOCOL):
        raise ValueError('Invalid private DTO stored wave')
    rebuilt = wave(wave_id=value['wave_id'], source_id=value['source_id'],
        project_id=value['project_id'], run_id=value['run_id'],
        source=value['source'], project=value['project'], wave=value['wave'],
        run=value['run'], objects=value['objects'], task=value['task'],
        attempts=value['attempts'])
    if rebuilt != value:
        raise ValueError('Noncanonical private DTO stored wave')
    return rebuilt


def _phase(value, kind, names):
    if kind == 'OBSERVED':
        normalized = windows.phase(value, names)
    elif kind == 'FORECAST':
        normalized = projection.phase(value)
    else:
        raise ValueError('Unknown private DTO lane page')
    result = dict(normalized)
    for field in ('start_at', 'end_at', 'nearest_expiry_at'):
        result[field] = _time(result[field])
    return result


def lane_page(kind, values, *, names, after, next_cursor):
    """Normalize one already-sealed private page, preserving stable order."""
    if (type(values) not in (list, tuple) or len(values) > MAX_PAGE
            or type(names) is not dict or len(names) > MAX_WAVES
            or type(after) is not int or not 0 <= after < 2**63
            or (next_cursor is not None and
                (type(next_cursor) is not int or not after < next_cursor < 2**63))):
        raise ValueError('Invalid private DTO lane page')
    phases = [_phase(value, kind, names) for value in values]
    return dict(protocol=PROTOCOL, kind=kind, after=after,
                next=next_cursor, items=phases)


def validate_lane_page(value, kind, names):
    """Validate one persisted page independently from its surrounding chain."""
    if (type(value) is not dict or set(value) != PAGE_FIELDS
            or value.get('protocol') != PROTOCOL or value.get('kind') != kind
            or type(value.get('after')) is not int
            or not 0 <= value['after'] < 2**63
            or type(value.get('items')) is not list
            or not value['items'] or len(value['items']) > MAX_PAGE
            or type(names) is not dict or len(names) > MAX_WAVES):
        raise ValueError('Invalid private DTO stored page')
    cursor = value.get('next')
    if cursor is not None and (type(cursor) is not int
                               or not value['after'] < cursor < 2**63):
        raise ValueError('Invalid private DTO stored page cursor')
    items = [_saved_phase(item, kind) for item in value['items']]
    for item in items:
        if item['wave_id'] is not None and names.get(item['wave_id']) != item['wave_name']:
            raise ValueError('Private DTO phase label changed')
    rebuilt = dict(protocol=PROTOCOL, kind=kind, after=value['after'],
                   next=cursor, items=items)
    if rebuilt != value:
        raise ValueError('Noncanonical private DTO stored page')
    return rebuilt


def _saved_phase(value, kind):
    if type(value) is not dict or set(value) != projection.PHASE_FIELDS:
        raise ValueError('Invalid private DTO saved phase')
    result = dict(value)
    start, end = timestamp(value['start_at']), timestamp(value['end_at'])
    if start is None or end is None or end <= start:
        raise ValueError('Invalid private DTO phase interval')
    result['start_at'], result['end_at'] = start.isoformat(), end.isoformat()
    result['nearest_expiry_at'] = _time(value['nearest_expiry_at'])
    if (value['kind'] != 'TRANSFER' or type(value['planned']) is not bool
            or type(value['time_basis']) is not str
            or value['time_basis'] != ('WINDOW_UNION' if kind == 'OBSERVED'
                                       else 'READY_BACKLOG_PROJECTION')
            or value['planned'] is (kind == 'OBSERVED')
            or type(value['entry_reason']) is not str
            or (value['exit_reason'] is not None
                and type(value['exit_reason']) is not str)):
        raise ValueError('Invalid private DTO phase contract')
    for name in ('expected_seconds', 'bytes_transferred', 'object_count'):
        result[name] = _count(value[name])
    if type(value['elapsed_seconds']) is not int or value['elapsed_seconds'] < 0:
        raise ValueError('Invalid private DTO phase duration')
    seconds = max(1, int((end - start).total_seconds()))
    if (result['expected_seconds'] != seconds
            or value['elapsed_seconds'] != (seconds if kind == 'OBSERVED' else 0)):
        raise ValueError('Inconsistent private DTO phase duration')
    wave_id, wave_name = value['wave_id'], value['wave_name']
    if (wave_id is None) != (wave_name is None):
        raise ValueError('Invalid private DTO phase wave label')
    if wave_id is not None:
        _identity(wave_id)
        if type(wave_name) is not str or not 1 <= len(wave_name) <= 128:
            raise ValueError('Invalid private DTO phase wave label')
    return result


def _pages(kind, values, wave_names):
    if type(values) is not list:
        raise ValueError('Invalid private DTO pages')
    output, expected_after = [], 0
    for position, page in enumerate(values):
        if (type(page) is not dict or set(page) != PAGE_FIELDS
                or page['protocol'] != PROTOCOL or page['kind'] != kind
                or page['after'] != expected_after
                or type(page['items']) is not list
                or len(page['items']) > MAX_PAGE):
            raise ValueError('Invalid private DTO page chain')
        items = [_saved_phase(item, kind) for item in page['items']]
        for item in items:
            if item['wave_id'] is not None and (
                    wave_names.get(item['wave_id']) != item['wave_name']):
                raise ValueError('Private DTO phase label changed')
        cursor = page['next']
        if cursor is not None:
            if (type(cursor) is not int or cursor <= page['after']
                    or not items):
                raise ValueError('Invalid private DTO page cursor')
            expected_after = cursor
        elif position != len(values) - 1:
            raise ValueError('Private DTO page chain continues after EOF')
        output.append(dict(page, items=items))
    if output and output[-1]['next'] is not None:
        raise ValueError('Incomplete private DTO page chain')
    return output


def _capacity(value, generation, source_version, sampled_at, expected_waves):
    fields = {'tenant', 'generation', 'version', 'rates', 'waves'}
    if (type(value) is not dict or set(value) != fields
            or type(value['tenant']) is not str
            or not 1 <= len(value['tenant']) <= 64
            or value['generation'] != generation
            or value['version'] != source_version):
        raise ValueError('Invalid private DTO capacity basis')
    # The queue kernel is the canonical validation for numeric rates, bases,
    # labels and complete source coverage.  It performs no I/O.
    # The aggregate configured limit was intentionally removed from the lane
    # checkpoint: a multi-source cohort may have a different contract per
    # source and the projection uses only its frozen per-source rates.  Zero is
    # supplied solely to the pure legacy-compatible validator, where this
    # argument is validated but never used by the math or retained output.
    forecast = projection.empty(sampled_at, value['waves'], value['rates'], 0)
    if forecast['waves'] != expected_waves:
        raise ValueError('Private DTO capacity cohort changed')
    return json.loads(json.dumps(value, sort_keys=True, separators=(',', ':'),
                                 ensure_ascii=True, allow_nan=False))


def idle_breakdown(values):
    if type(values) is not dict or set(values) != set(idle.CATEGORIES):
        raise ValueError('Incomplete private DTO idle breakdown')
    return {name: _count(values[name]) for name in idle.CATEGORIES}


def backlog_breakdown(values):
    if type(values) is not dict or set(values) != BACKLOG_FIELDS:
        raise ValueError('Incomplete private DTO backlog breakdown')
    result = {name: _count(values[name]) for name in BACKLOG_FIELDS}
    if (result['progress_bytes'] > result['size_bytes']
            or result['remaining_bytes']
            != result['size_bytes'] - result['progress_bytes']):
        raise ValueError('Invalid private DTO backlog breakdown')
    return result


def restore_governance(values):
    if type(values) is not dict:
        raise ValueError('Invalid private DTO restore governance')
    result = {}
    for identity, row in values.items():
        try:
            run_id = (_identity(int(identity)) if type(identity) is str
                      and str(int(identity)) == identity else None)
        except (ValueError, TypeError, OverflowError):
            run_id = None
        if run_id is None or type(row) is not dict or set(row) != GOVERNANCE_FIELDS:
            raise ValueError('Invalid private DTO restore governance')
        normalized = {name: _count(row[name]) for name in GOVERNANCE_FIELDS}
        if (not 2 <= normalized['capacity'] <= 4
                or normalized['occupied'] != normalized['active_restore_waves']
                    + normalized['submitted_restore_waves']):
            raise ValueError('Invalid private DTO restore governance')
        result[str(run_id)] = normalized
    if list(result) != sorted(result, key=int):
        raise ValueError('Unordered private DTO restore governance')
    return result


def envelope(*, generation, source_version, sampled_at, waves, idle_by_source,
             observed_pages, forecast_pages, capacity_basis,
             backlog_by_source, restore_governance_by_run=None):
    """Create deterministic private materials; this is not reader approval."""
    if (type(generation) is not str or len(generation) != 32
            or any(character not in '0123456789abcdef' for character in generation)
            or type(source_version) is not int or not 0 <= source_version < 2**63
            or type(waves) is not list or not 0 < len(waves) <= MAX_WAVES
            or type(observed_pages) is not list or type(forecast_pages) is not list
            or type(capacity_basis) is not dict):
        raise ValueError('Invalid private DTO envelope')
    wave_ids = []
    for value in waves:
        if type(value) is not dict or value.get('protocol') != PROTOCOL:
            raise ValueError('Invalid private DTO wave material')
        wave_ids.append(_identity(value.get('wave_id')))
    if wave_ids != sorted(set(wave_ids)):
        raise ValueError('Unordered private DTO wave cohort')
    sources = sorted({value['source_id'] for value in waves})
    if type(idle_by_source) is not dict or sorted(idle_by_source) != sources:
        raise ValueError('Private DTO idle coverage changed')
    if type(backlog_by_source) is not dict or sorted(backlog_by_source) != sources:
        raise ValueError('Private DTO backlog coverage changed')
    stamp = _time(sampled_at)
    names = {value['wave_id']: value['wave']['name'] for value in waves}
    observed_pages = _pages('OBSERVED', observed_pages, names)
    forecast_pages = _pages('FORECAST', forecast_pages, names)
    descriptions = [[item['wave_id'], item['source_id'], item['wave']['name']]
                    for item in waves]
    capacity_basis = _capacity(capacity_basis, generation, source_version,
                               stamp, descriptions)
    body = dict(protocol=PROTOCOL, scope=SCOPE, generation=generation,
        source_version=source_version, sampled_at=stamp, waves=waves,
        idle_by_source={str(source): idle_breakdown(idle_by_source[source])
                        for source in sources},
        backlog_by_source={str(source): backlog_breakdown(
            backlog_by_source[source]) for source in sources},
        restore_governance_by_run=restore_governance(
            restore_governance_by_run or {}),
        observed_pages=observed_pages, forecast_pages=forecast_pages,
        capacity_basis=capacity_basis, coverage_verified=False,
        reader_approved=False)
    encoded = json.dumps(body, sort_keys=True, separators=(',', ':'),
                         ensure_ascii=True, allow_nan=False)
    if len(encoded) > MAX_PACKET:
        raise ValueError('Private DTO materials exceed packet budget')
    # Detach every nested caller-owned list/dict from the returned evidence.
    canonical = json.loads(encoded)
    canonical['sha256'] = hashlib.sha256(encoded.encode('ascii')).hexdigest()
    return canonical


def paged_manifest(*, generation, lane_generation, source_version, sampled_at,
                   wave_descriptions, idle_by_source, wave_count,
                   observed_page_count, forecast_page_count, materials_digest,
                   capacity_basis, backlog_by_source,
                   restore_governance_by_run=None):
    """Canonical bounded header for separately persisted waves and pages."""
    for value in (generation, lane_generation):
        if (type(value) is not str or len(value) != 32
                or any(character not in '0123456789abcdef'
                       for character in value)):
            raise ValueError('Invalid private DTO manifest identity')
    if (type(source_version) is not int or not 0 <= source_version < 2**63
            or type(wave_descriptions) is not list
            or not 0 < len(wave_descriptions) <= MAX_WAVES
            or type(materials_digest) is not str or len(materials_digest) != 64
            or any(character not in '0123456789abcdef'
                   for character in materials_digest)):
        raise ValueError('Invalid private DTO manifest')
    descriptions = []
    for value in wave_descriptions:
        if (type(value) is not list or len(value) != 3
                or type(value[2]) is not str or not 1 <= len(value[2]) <= 128):
            raise ValueError('Invalid private DTO manifest wave')
        descriptions.append([_identity(value[0]), _identity(value[1]), value[2]])
    if descriptions != sorted(descriptions) or len({row[0] for row in descriptions}) != len(descriptions):
        raise ValueError('Invalid private DTO manifest cohort')
    for value in (wave_count, observed_page_count, forecast_page_count):
        _count(value)
    if wave_count != len(descriptions):
        raise ValueError('Incomplete private DTO manifest cohort')
    sources = sorted({row[1] for row in descriptions})
    if type(idle_by_source) is not dict or sorted(idle_by_source) != sources:
        raise ValueError('Private DTO manifest idle coverage changed')
    if type(backlog_by_source) is not dict or sorted(backlog_by_source) != sources:
        raise ValueError('Private DTO manifest backlog coverage changed')
    stamp = _time(sampled_at)
    basis = _capacity(capacity_basis, generation, source_version, stamp,
                      descriptions)
    body = dict(protocol=PROTOCOL, scope=SCOPE, generation=generation,
        lane_generation=lane_generation, source_version=source_version,
        sampled_at=stamp, wave_descriptions=descriptions,
        idle_by_source={str(source): idle_breakdown(idle_by_source[source])
                        for source in sources},
        backlog_by_source={str(source): backlog_breakdown(
            backlog_by_source[source]) for source in sources},
        restore_governance_by_run=restore_governance(
            restore_governance_by_run or {}),
        wave_count=wave_count, observed_page_count=observed_page_count,
        forecast_page_count=forecast_page_count,
        materials_digest=materials_digest, capacity_basis=basis,
        coverage_verified=False, reader_approved=False)
    encoded = json.dumps(body, sort_keys=True, separators=(',', ':'),
                         ensure_ascii=True, allow_nan=False)
    if len(encoded) > MAX_PACKET:
        raise ValueError('Private DTO manifest exceeds packet budget')
    result = json.loads(encoded)
    result['sha256'] = hashlib.sha256(encoded.encode('ascii')).hexdigest()
    return result


def validate_paged_manifest(value):
    """Rebuild one stored header; unknown/missing/noncanonical fields fail."""
    fields = {'protocol', 'scope', 'generation', 'lane_generation',
        'source_version', 'sampled_at', 'wave_descriptions', 'idle_by_source',
        'backlog_by_source', 'restore_governance_by_run',
        'wave_count', 'observed_page_count', 'forecast_page_count',
        'materials_digest', 'capacity_basis', 'coverage_verified',
        'reader_approved', 'sha256'}
    if (type(value) is not dict or set(value) != fields
            or value.get('protocol') != PROTOCOL or value.get('scope') != SCOPE
            or value.get('coverage_verified') is not False
            or value.get('reader_approved') is not False
            or type(value.get('idle_by_source')) is not dict
            or type(value.get('backlog_by_source')) is not dict
            or type(value.get('restore_governance_by_run')) is not dict):
        raise ValueError('Invalid private DTO stored manifest')
    try:
        idle_values = {_identity(int(source)): breakdown
                       for source, breakdown in value['idle_by_source'].items()
                       if str(int(source)) == source}
    except (ValueError, TypeError, OverflowError) as error:
        raise ValueError('Invalid private DTO stored idle identity') from error
    if len(idle_values) != len(value['idle_by_source']):
        raise ValueError('Invalid private DTO stored idle identity')
    try:
        backlog_values = {_identity(int(source)): breakdown
                          for source, breakdown in value['backlog_by_source'].items()
                          if str(int(source)) == source}
    except (ValueError, TypeError, OverflowError) as error:
        raise ValueError('Invalid private DTO stored backlog identity') from error
    if len(backlog_values) != len(value['backlog_by_source']):
        raise ValueError('Invalid private DTO stored backlog identity')
    rebuilt = paged_manifest(generation=value['generation'],
        lane_generation=value['lane_generation'],
        source_version=value['source_version'], sampled_at=value['sampled_at'],
        wave_descriptions=value['wave_descriptions'],
        idle_by_source=idle_values, wave_count=value['wave_count'],
        observed_page_count=value['observed_page_count'],
        forecast_page_count=value['forecast_page_count'],
        materials_digest=value['materials_digest'],
        capacity_basis=value['capacity_basis'],
        backlog_by_source=backlog_values,
        restore_governance_by_run=value['restore_governance_by_run'])
    if rebuilt != value:
        raise ValueError('Noncanonical private DTO stored manifest')
    return rebuilt
