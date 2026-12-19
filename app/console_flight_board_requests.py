"""Durable opt-in requests for private board reference preparation.

The table is deliberately absent from migrations/startup.  A laboratory owner
must install it explicitly and enable its Root turn explicitly.  The request
owns reference comparison, one frozen source-capacity point, the exact lane
and fenced composition. Completion is still private evidence: it does not
certify rollout coverage or approve a public reader.
"""
import json
import math
import re
import time

from sqlalchemy import (BigInteger, Column, DateTime, Index, Integer, MetaData,
                        String, Table, Text, delete, func, inspect, or_, select,
                        update)

from app import console_flight_board_reference_jobs as references
from app import console_source_raw_closure as closure
from app import console_source_raw_epochs as raw
from app.console_read_facts import timestamp

PROTOCOL = 6
MAX_BASIS = 4096
MAX_CAPACITY_AGE_SECONDS = 30
MAX_PRIVATE_LANE_COHORT = 8
MAX_PRIVATE_LANE_COHORT_WAITS = 64
PHASES = ('OBJECTS', 'ATTEMPTS', 'TASKS', 'ATTEMPT_RECHECK_REQUIRED',
          'CAPTURE_START', 'CAPTURE_BUILD', 'CAPACITY_START', 'CAPACITY_BUILD',
          'LANE_START', 'LANE_BUILD',
          'COMPOSE_REQUIRED', 'DONE')
metadata = MetaData()
requests = Table('console_board_composition_requests', metadata,
    Column('tenant_id', String(64), primary_key=True),
    Column('source_id', BigInteger, primary_key=True),
    Column('wave_id', BigInteger, primary_key=True),
    Column('protocol', Integer, nullable=False),
    Column('generation', String(32), nullable=False),
    Column('execution_id', String(32), nullable=False),
    Column('phase', String(32), nullable=False),
    Column('state', String(16), nullable=False),
    Column('capacity_generation', String(32)),
    Column('lane_generation', String(32)),
    Column('yield_version', BigInteger),
    Column('cohort_waits', Integer, nullable=False),
    Column('basis_json', Text),
    Column('created_at', DateTime(timezone=True), nullable=False,
           server_default=func.now()),
    Column('updated_at', DateTime(timezone=True), nullable=False),
    Index('ix_console_board_requests_work', 'tenant_id', 'generation',
          'protocol', 'state', 'updated_at', 'source_id', 'wave_id'),
    Index('ix_console_board_requests_age', 'tenant_id', 'generation',
          'protocol', 'state', 'created_at', 'source_id', 'wave_id'))


def preflight(connection, *, mandatory=False):
    catalog = inspect(connection)
    if not catalog.has_table(requests.name):
        if mandatory:
            raise raw.Unavailable('BOARD_REQUEST_SCHEMA_UNAVAILABLE')
        return False
    actual = {column['name']: column for column in catalog.get_columns(requests.name)}
    if (set(actual) != set(requests.c.keys())
            or catalog.get_pk_constraint(requests.name).get('constrained_columns')
            != [column.name for column in requests.primary_key]):
        raise raw.Unavailable('BOARD_REQUEST_SCHEMA_INCOMPATIBLE')
    for column in requests.c:
        field = actual[column.name]
        compatible = isinstance(field['type'], type(column.type))
        if connection.dialect.name == 'sqlite' and isinstance(column.type, BigInteger):
            compatible = isinstance(field['type'], Integer)
        if isinstance(column.type, String):
            compatible = compatible and field['type'].length == column.type.length
        if not compatible or field['nullable'] != column.nullable:
            raise raw.Unavailable('BOARD_REQUEST_SCHEMA_INCOMPATIBLE')
    indices = {index['name']: index['column_names']
               for index in catalog.get_indexes(requests.name)}
    if any(indices.get(index.name) != [column.name for column in index.columns]
           for index in requests.indexes):
        raise raw.Unavailable('BOARD_REQUEST_SCHEMA_INCOMPATIBLE')
    return True


def install(connection):
    """Explicit experiment installation; never called by application boot."""
    if not preflight(connection):
        metadata.create_all(connection)


def _row(connection, current, source, wave, *, lock=True):
    query = select(requests).where(requests.c.tenant_id == current['tenant_id'],
        requests.c.source_id == source, requests.c.wave_id == wave)
    if lock:
        query = query.with_for_update()
    return connection.execute(query).mappings().first()


def _decode(row, current):
    if (row is None or row['protocol'] != PROTOCOL
            or row['generation'] != current['generation']
            or row['phase'] not in PHASES
            or row['state'] not in ('WORKING', 'DONE')
            or (row['state'] == 'DONE') != (row['phase'] == 'DONE')):
        raise raw.Unavailable('BOARD_REQUEST_CONFLICT_PRESERVED')
    references._identity(row['source_id'], row['wave_id'], row['generation'],
                         row['execution_id'])
    capacity, lane = row['capacity_generation'], row['lane_generation']
    for generation in (capacity,lane):
        if generation is not None and (type(generation) is not str
                or re.fullmatch(r'[a-f0-9]{32}', generation) is None):
            raise raw.Unavailable('BOARD_REQUEST_CONFLICT_PRESERVED')
    has_basis = row['basis_json'] is not None
    if ((row['phase'] in ('CAPTURE_BUILD','CAPACITY_START','CAPACITY_BUILD','LANE_START',
                          'LANE_BUILD','COMPOSE_REQUIRED','DONE')) != (capacity is not None)
            or (row['phase'] in ('LANE_START', 'LANE_BUILD', 'COMPOSE_REQUIRED', 'DONE')) != has_basis
            or (row['phase'] in ('LANE_BUILD', 'COMPOSE_REQUIRED', 'DONE')) != (lane is not None)
            or row['basis_json'] is not None and (type(row['basis_json']) is not str
                or len(row['basis_json']) > MAX_BASIS)
            or row['yield_version'] is not None and (
                type(row['yield_version']) is not int
                or not 0 <= row['yield_version'] <= current['version'])
            or type(row['cohort_waits']) is not int
            or not 0 <= row['cohort_waits'] <= MAX_PRIVATE_LANE_COHORT_WAITS):
        raise raw.Unavailable('BOARD_REQUEST_CONFLICT_PRESERVED')
    if (timestamp(row['created_at']) is None
            or timestamp(row['updated_at']) is None
            or timestamp(row['updated_at']) < timestamp(row['created_at'])):
        raise raw.Unavailable('BOARD_REQUEST_CONFLICT_PRESERVED')
    return row


def request(connection, current, source, wave):
    """Persist one exact closure identity without scheduling public work."""
    references._check(connection, current)
    preflight(connection, mandatory=True)
    receipt = closure.receipt(connection, current, source)
    execution = receipt['execution_id']
    references._identity(source, wave, current['generation'], execution)
    existing = _row(connection, current, source, wave)
    if existing is not None:
        row = _decode(existing, current)
        if row['execution_id'] != execution:
            raise raw.Unavailable('BOARD_REQUEST_CLOSURE_CHANGED')
        return dict(phase=row['phase'], state=row['state'], execution_id=execution,
                    coverage_verified=False, reader_approved=False)
    connection.execute(requests.insert().values(tenant_id=current['tenant_id'],
        source_id=source, wave_id=wave, protocol=PROTOCOL,
        generation=current['generation'], execution_id=execution,
        phase='OBJECTS', state='WORKING', capacity_generation=None, lane_generation=None,
        yield_version=None, cohort_waits=0, basis_json=None,
        created_at=func.now(), updated_at=func.now()))
    return dict(phase='OBJECTS', state='WORKING', execution_id=execution,
                coverage_verified=False, reader_approved=False)


def _finish_attempt_recheck(connection, current, row, remaining):
    """Refresh the invalidated attempt pass and verify both final references."""
    from app import console_flight_board_attempt_verify as attempt_verify
    from app import console_flight_board_task_verify as task_verify

    base = dict(source_id=row['source_id'], wave_id=row['wave_id'],
                coverage_verified=False, reader_approved=False)
    if raw.pending(connection, row['source_id']):
        return dict(base, phase='REPLAY_PENDING', request_phase=row['phase'], used=1)
    args = (connection, current, row['source_id'], row['wave_id'],
            row['execution_id'])
    _first, digest = attempt_verify._first(*args)
    stamp, state = attempt_verify._decode(
        attempt_verify._row(connection, row['source_id'], row['wave_id']),
        current, row['source_id'], row['wave_id'], row['execution_id'], digest)
    try:
        attempt_verify._live(connection, stamp)
    except raw.Unavailable as error:
        if str(error) != 'BOARD_ATTEMPT_VERIFY_CHANGED':
            raise
        restarted = attempt_verify.restart_changed(*args, work_budget=remaining)
        return dict(base, phase='ATTEMPT_RECHECK_STARTED',
                    request_phase=row['phase'], used=restarted['used'])
    if not state['done']:
        advanced = attempt_verify.advance(*args, work_budget=remaining)
        return dict(base, phase=('ATTEMPT_RECHECK_READY'
            if advanced['state']['done'] else 'ATTEMPT_RECHECK'),
            request_phase=row['phase'], used=advanced['used'])
    if remaining < 3:
        return dict(base, phase='DEFERRED', request_phase=row['phase'], used=1)
    attempt = attempt_verify.compare(*args)
    task = task_verify.compare(*args)
    if attempt.get('agreement') is not True or task.get('agreement') is not True:
        raise raw.Unavailable('BOARD_REQUEST_REFERENCE_DISAGREEMENT')
    changed = connection.execute(update(requests).where(
        requests.c.tenant_id == row['tenant_id'],
        requests.c.source_id == row['source_id'],
        requests.c.wave_id == row['wave_id'],
        requests.c.protocol == PROTOCOL,
        requests.c.generation == row['generation'],
        requests.c.execution_id == row['execution_id'],
        requests.c.phase == row['phase'], requests.c.state == 'WORKING')
        .values(phase='CAPTURE_START', updated_at=func.now())).rowcount
    if changed != 1:
        raise raw.Unavailable('BOARD_REQUEST_CONFLICT_PRESERVED')
    return dict(base, phase='REFERENCES_DONE', request_phase='CAPTURE_START', state='WORKING',
                used=3, attempt_comparison=attempt, task_comparison=task)


def _basis(raw_basis, current, source, wave, *, require_current=True):
    from app import console_flight_queue_projection as projection
    if type(raw_basis) is str:
        if len(raw_basis) > MAX_BASIS:
            raise ValueError('Board lane basis exceeds budget')
        try:
            value = json.loads(raw_basis)
        except (ValueError, TypeError, RecursionError) as error:
            raise ValueError('Invalid board lane basis') from error
    else:
        value = raw_basis
    if (type(value) is not dict
            or set(value) != {'tenant', 'generation', 'version',
                              'configured_mbps', 'rates', 'waves'}
            or value.get('tenant') != current['tenant_id']
            or value.get('generation') != current['generation']
            or type(value.get('version')) is not int
            or require_current and value['version'] != current['version']):
        raise ValueError('Board lane basis belongs to another Root point')
    # The forecast kernel owns numeric/rate validation.  Requiring one exact
    # wave prevents this request from silently composing a broader cohort.
    forecast = projection.empty(timestamp('2000-01-01T00:00:00+00:00'),
                                value['waves'], value['rates'],
                                value['configured_mbps'])
    descriptions = forecast['waves']
    if (len(descriptions) != 1 or descriptions[0][0] != wave
            or descriptions[0][1] != source):
        raise ValueError('Board lane basis has another cohort')
    encoded = json.dumps(value, sort_keys=True, separators=(',', ':'),
                         ensure_ascii=True, allow_nan=False)
    if len(encoded) > MAX_BASIS:
        raise ValueError('Board lane basis exceeds budget')
    return value, encoded


def _wave_name(connection, current, source, wave):
    """Read one bounded applied wave packet from this exact Root point."""
    from app import console_export_report_values as metadata
    from app import console_read_models as rm

    raw_packet = connection.scalar(select(func.substr(rm.ledger.c.payload_json,
        1, metadata.MAX_WAVE_LEDGER + 1)).where(
            rm.ledger.c.tenant_id == current['tenant_id'],
            rm.ledger.c.entity_type == 'waves',
            rm.ledger.c.entity_id == wave))
    try:
        if type(raw_packet) is not str or len(raw_packet) > metadata.MAX_WAVE_LEDGER:
            raise ValueError('Wave metadata exceeds admission')
        packet = json.loads(raw_packet)
        value = metadata.packet('waves', packet, wave)
        if value['source_id'] != source:
            raise ValueError('Wave metadata owner changed')
        return value['name']
    except (ValueError, TypeError, KeyError, RecursionError,
            metadata.jobs.Unavailable) as error:
        raise raw.Unavailable('BOARD_REQUEST_WAVE_METADATA_UNAVAILABLE') from error


def _current_capacity_contract(connection, current, source, wave):
    """Revalidate the two mutable labels before rebasing a frozen rate."""
    from app import console_completion_contexts as contexts
    from app import console_completion_inputs as inputs

    source_packet = contexts._read_live(connection, current, 'sources', [source]).get(source)
    settings = contexts._read_live(connection, current, 'runtime_settings', [1]).get(1)
    try:
        estimate = inputs.packet('sources', source_packet)['completion_estimate_json'] or {}
        configured = estimate.get('link_mbps')
        if configured is None:
            configured = inputs.packet('runtime_settings', settings)['max_throughput_mbps']
        if (type(configured) not in (int, float)
                or not math.isfinite(configured) or configured < 0):
            raise ValueError('Invalid throughput link contract')
        return float(configured), _wave_name(connection, current, source, wave)
    except (ValueError, TypeError, KeyError, raw.Unavailable) as error:
        raise raw.Unavailable('BOARD_REQUEST_CAPACITY_CONTRACT_UNAVAILABLE') from error


def _volatile_capacity_expired(basis, sampled_at, observed_at):
    """Only a live activity sample has a short freshness contract."""
    kind = basis['rates'][0][2]
    return (kind == 'ACTIVE_SNAPSHOT'
            and (observed_at - sampled_at).total_seconds()
            > MAX_CAPACITY_AGE_SECONDS)


def _lane_basis_at_current(connection, current, row):
    """Rebase one frozen capacity contract or restart it when unsafe."""
    from app import console_flight_source_capacity as capacity
    from app import console_read_models as rm

    basis, encoded = _basis(row['basis_json'], current,
        row['source_id'], row['wave_id'], require_current=False)
    job = capacity._get(connection, current, row['capacity_generation'])
    sampled_at = timestamp(job['sampled_at'])
    if _volatile_capacity_expired(basis, sampled_at, rm.now()):
        _restart_capacity(connection, current, row, row['phase'])
        return None
    if basis['version'] != current['version']:
        configured, name = _current_capacity_contract(
            connection, current, row['source_id'], row['wave_id'])
        if (configured != float(basis['configured_mbps'])
                or name != basis['waves'][0][2]):
            _restart_capacity(connection, current, row, row['phase'])
            return None
        basis = dict(basis, version=current['version'])
        _value, encoded = _basis(basis, current, row['source_id'],
                                 row['wave_id'])
    return basis, encoded


def _restart_capacity(connection, current, row, phase):
    """Discard only request ownership; sealed evidence remains for retention."""
    changed = connection.execute(update(requests).where(
        requests.c.tenant_id == row['tenant_id'],
        requests.c.source_id == row['source_id'],
        requests.c.wave_id == row['wave_id'],
        requests.c.protocol == PROTOCOL,
        requests.c.generation == row['generation'],
        requests.c.execution_id == row['execution_id'],
        requests.c.phase == phase, requests.c.state == 'WORKING')
        .values(phase='CAPTURE_START', capacity_generation=None,
                lane_generation=None, cohort_waits=0, basis_json=None,
                updated_at=func.now())).rowcount
    if changed != 1:
        raise raw.Unavailable('BOARD_REQUEST_CONFLICT_PRESERVED')


def _capacity_turn(connection, current, row, remaining, stable_root):
    from app import console_completion_geometry as completion_geometry
    from app import console_completion_queue_links as queue_links
    from app import console_flight_source_capacity as capacity
    from app import console_source_series_inputs as capture

    base = dict(source_id=row['source_id'], wave_id=row['wave_id'],
                coverage_verified=False, reader_approved=False)
    if not stable_root:
        return dict(base, phase='CAPACITY_STABILITY_WAIT',
                    request_phase=row['phase'], used=0)
    if row['phase'] == 'CAPTURE_START':
        head = capture._head(connection, current)
        if head and head['protocol'] == capture.VERSION and head['capturing_generation']:
            return dict(base, phase='CAPTURE_BUSY',
                        request_phase=row['phase'], used=0)
        # Prepare the historical reverse index before starting a capacity
        # point with a 30-second TTL.  Doing this at LANE_START can consume the
        # entire validity window and cause an endless capture/replay cycle.
        if not completion_geometry.ready(
                connection,current,queue_links.KIND):
            scheduled=completion_geometry.request_replay(
                connection,current,queue_links.KIND,
                limit=min(remaining,100))
            return dict(base,phase='IDLE_GEOMETRY_PREPARING',
                        request_phase='CAPTURE_START',used=max(1,scheduled))
        if not queue_links.ready(connection,current):
            queue_links.request(connection,current)
            return dict(base,phase='IDLE_LINKS_PREPARING',
                        request_phase='CAPTURE_START',used=1)
        point = capture.begin(connection, current, row['source_id'])
        changed = connection.execute(update(requests).where(
            requests.c.tenant_id == row['tenant_id'],
            requests.c.source_id == row['source_id'],
            requests.c.wave_id == row['wave_id'],
            requests.c.protocol == PROTOCOL,
            requests.c.generation == row['generation'],
            requests.c.execution_id == row['execution_id'],
            requests.c.phase == 'CAPTURE_START', requests.c.state == 'WORKING')
            .values(phase='CAPTURE_BUILD',
                    capacity_generation=point['generation'],
                    updated_at=func.now())).rowcount
        if changed != 1:
            raise raw.Unavailable('BOARD_REQUEST_CONFLICT_PRESERVED')
        return dict(base, phase='CAPTURE_STARTED',
                    request_phase='CAPTURE_BUILD',
                    capacity_generation=point['generation'], used=2)
    point = capture._get(connection, current, row['capacity_generation'])
    if point['source_id'] != row['source_id']:
        raise raw.Unavailable('BOARD_REQUEST_CAPACITY_OWNER_CHANGED')
    if row['phase'] == 'CAPTURE_BUILD':
        if point['state'] == 'ABORTED':
            _restart_capacity(connection, current, row, row['phase'])
            return dict(base, phase='CAPACITY_RESTART_REQUIRED',
                        request_phase='CAPTURE_START', used=1)
        used = 1 if point['state'] == 'SEALED' else capture.advance(
            connection, current, row['capacity_generation'],
            limit=max(1, remaining - 1))
        point = capture._get(connection, current, row['capacity_generation'])
        if point['state'] != 'SEALED':
            return dict(base, phase='CAPTURE_BUILD',
                        request_phase='CAPTURE_BUILD',
                        capacity_generation=row['capacity_generation'], used=used)
        changed = connection.execute(update(requests).where(
            requests.c.tenant_id == row['tenant_id'],
            requests.c.source_id == row['source_id'],
            requests.c.wave_id == row['wave_id'],
            requests.c.protocol == PROTOCOL,
            requests.c.generation == row['generation'],
            requests.c.execution_id == row['execution_id'],
            requests.c.phase == 'CAPTURE_BUILD', requests.c.state == 'WORKING')
            .values(phase='CAPACITY_START', updated_at=func.now())).rowcount
        if changed != 1:
            raise raw.Unavailable('BOARD_REQUEST_CONFLICT_PRESERVED')
        return dict(base, phase='CAPTURE_READY',
                    request_phase='CAPACITY_START',
                    capacity_generation=row['capacity_generation'],
                    used=min(remaining, used + 1))
    if row['phase'] == 'CAPACITY_START':
        capacity.begin_from_capture(connection, current,
            row['capacity_generation'], _enqueue=False)
        changed = connection.execute(update(requests).where(
            requests.c.tenant_id == row['tenant_id'],
            requests.c.source_id == row['source_id'],
            requests.c.wave_id == row['wave_id'],
            requests.c.protocol == PROTOCOL,
            requests.c.generation == row['generation'],
            requests.c.execution_id == row['execution_id'],
            requests.c.phase == 'CAPACITY_START', requests.c.state == 'WORKING')
            .values(phase='CAPACITY_BUILD', updated_at=func.now())).rowcount
        if changed != 1:
            raise raw.Unavailable('BOARD_REQUEST_CONFLICT_PRESERVED')
        return dict(base, phase='CAPACITY_STARTED',
                    request_phase='CAPACITY_BUILD',
                    capacity_generation=row['capacity_generation'], used=2)
    capacity_job = capacity._get(connection, current, row['capacity_generation'])
    if capacity_job['state'] != 'DONE':
        used, _done = capacity.advance_generation(connection, current,
            row['capacity_generation'], max(1, remaining - 1))
        return dict(base, phase='CAPACITY_BUILD',
                    request_phase='CAPACITY_BUILD',
                    capacity_generation=row['capacity_generation'], used=used)
    if remaining < 2:
        return dict(base, phase='DEFERRED', request_phase=row['phase'], used=1)
    answer = capacity.result(connection, current, row['capacity_generation'])
    configured = capacity_job['data']['configured']
    lane_basis = dict(tenant=current['tenant_id'], generation=current['generation'],
        version=current['version'], configured_mbps=configured,
        waves=[[row['wave_id'], row['source_id'],
                _wave_name(connection, current, row['source_id'], row['wave_id'])]],
        rates=[[row['source_id'], answer['profile']['effective_mbps'],
                answer['profile']['basis']]])
    _value, encoded = _basis(lane_basis, current, row['source_id'], row['wave_id'])
    changed = connection.execute(update(requests).where(
        requests.c.tenant_id == row['tenant_id'],
        requests.c.source_id == row['source_id'],
        requests.c.wave_id == row['wave_id'],
        requests.c.protocol == PROTOCOL,
        requests.c.generation == row['generation'],
        requests.c.execution_id == row['execution_id'],
        requests.c.phase == 'CAPACITY_BUILD', requests.c.state == 'WORKING')
        .values(phase='LANE_START', basis_json=encoded,
                lane_generation=None, cohort_waits=0,
                updated_at=func.now())).rowcount
    if changed != 1:
        raise raw.Unavailable('BOARD_REQUEST_CONFLICT_PRESERVED')
    return dict(base, phase='CAPACITY_READY', request_phase='LANE_START',
                capacity_generation=row['capacity_generation'], used=2)


def lane_work_pending(connection, current):
    """Whether a private page is due after yielding once at this Root point."""
    preflight(connection, mandatory=True)
    row = _next_request(connection, current, private_eligible=True)
    if row is None:
        return False
    row = _decode(row, current)
    return row['phase'] in ('CAPTURE_START','CAPTURE_BUILD','CAPACITY_START',
                            'CAPACITY_BUILD','LANE_START','LANE_BUILD')


def _next_request(connection, current, *, lock=False, private_eligible=False):
    """Oldest request not blocked behind a global capture/lane owner."""
    query = select(requests).where(
        requests.c.tenant_id == current['tenant_id'],
        requests.c.generation == current['generation'],
        requests.c.protocol == PROTOCOL,
        requests.c.state == 'WORKING')
    if private_eligible:
        query = query.where(
            requests.c.phase.in_(('CAPTURE_START','CAPTURE_BUILD','CAPACITY_START',
                                  'CAPACITY_BUILD','LANE_START','LANE_BUILD')),
            or_(requests.c.yield_version.is_(None),
                requests.c.yield_version != current['version']))
    from app import console_source_series_inputs as capture
    head = capture._head(connection, current)
    if head and head['protocol'] == capture.VERSION and head['capturing_generation']:
        # Exactly one capture owns the global before-image head.  Other
        # requests continue references/capacity/lane work, but cannot start a
        # second capture and hide the owner behind oldest-first ordering.
        query = query.where(requests.c.phase != 'CAPTURE_START')
    from app import console_flight_lane_builds as lane_builds
    lane_head = connection.execute(select(lane_builds.heads).where(
        lane_builds.heads.c.tenant_id == current['tenant_id'])).mappings().first()
    if lane_head and (lane_head['protocol'] != lane_builds.VERSION
                      or lane_head['generation'] is not None):
        # A lane has one global before-image head as well.  Its LANE_BUILD
        # owner remains selectable, while other requests wait before admission
        # instead of raising from frames.begin and aborting the Root turn.
        query = query.where(requests.c.phase != 'LANE_START')
    query = query.order_by(requests.c.updated_at, requests.c.source_id,
                           requests.c.wave_id).limit(1)
    if lock:
        query = query.with_for_update(skip_locked=True)
    return connection.execute(query).mappings().first()


def composition_work_pending(connection, current):
    """Whether the next private step must run after the Root commit."""
    preflight(connection, mandatory=True)
    row = connection.execute(select(requests).where(
        requests.c.tenant_id == current['tenant_id'],
        requests.c.generation == current['generation'],
        requests.c.protocol == PROTOCOL,
        requests.c.state == 'WORKING',
        requests.c.phase == 'COMPOSE_REQUIRED')
        .order_by(requests.c.updated_at, requests.c.source_id,
                  requests.c.wave_id).limit(1)).mappings().first()
    if row is None:
        return False
    _decode(row, current)
    return True


def finalize_fenced(engine, source, wave, *, budget_seconds=2.):
    """Atomically compose and complete one ready durable request."""
    from app import console_flight_board_composition as composition
    from app import console_read_models as rm

    with engine.connect() as connection:
        preflight(connection, mandatory=True)
        current = rm.state(connection)
        candidate = connection.execute(select(requests).where(
            requests.c.tenant_id == current['tenant_id'],
            requests.c.source_id == source, requests.c.wave_id == wave)
            .limit(1)).mappings().first()
    if (candidate is None or candidate['protocol'] != PROTOCOL
            or candidate['phase'] != 'COMPOSE_REQUIRED'
            or candidate['state'] != 'WORKING'
            or candidate['lane_generation'] is None):
        raise raw.Unavailable('BOARD_REQUEST_COMPOSITION_NOT_READY')

    def finish(connection, current, manifest):
        row = _decode(_row(connection, current, source, wave), current)
        if (row['phase'] != 'COMPOSE_REQUIRED' or row['state'] != 'WORKING'
                or row['execution_id'] != candidate['execution_id']
                or row['lane_generation'] != candidate['lane_generation']
                or manifest.get('source_id') != source
                or manifest.get('wave_id') != wave
                or manifest.get('commit_fenced') is not True):
            raise raw.Unavailable('BOARD_REQUEST_CONFLICT_PRESERVED')
        changed = connection.execute(update(requests).where(
            requests.c.tenant_id == row['tenant_id'],
            requests.c.source_id == source, requests.c.wave_id == wave,
            requests.c.protocol == PROTOCOL,
            requests.c.generation == row['generation'],
            requests.c.execution_id == row['execution_id'],
            requests.c.lane_generation == row['lane_generation'],
            requests.c.phase == 'COMPOSE_REQUIRED',
            requests.c.state == 'WORKING')
            .values(phase='DONE', state='DONE', updated_at=func.now())).rowcount
        if changed != 1:
            raise raw.Unavailable('BOARD_REQUEST_CONFLICT_PRESERVED')
        return dict(phase='DONE', state='DONE', source_id=source,
                    wave_id=wave, lane_generation=row['lane_generation'],
                    coverage_verified=False, reader_approved=False)

    return composition.compose_fenced_in_own_transaction(engine, source, wave,
        candidate['execution_id'], candidate['lane_generation'],
        budget_seconds=budget_seconds, _after_compose=finish)


def finalize_pending(engine, *, budget_seconds=2.):
    """Finalize the oldest ready request after its Root lane transaction."""
    from app import console_read_models as rm
    with engine.connect() as connection:
        preflight(connection, mandatory=True)
        current = rm.state(connection)
        candidate = connection.execute(select(requests.c.source_id,
            requests.c.wave_id).where(
            requests.c.tenant_id == current['tenant_id'],
            requests.c.protocol == PROTOCOL,
            requests.c.phase == 'COMPOSE_REQUIRED',
            requests.c.state == 'WORKING')
            .order_by(requests.c.updated_at, requests.c.source_id,
                      requests.c.wave_id).limit(1)).first()
    if candidate is None:
        return None
    return finalize_fenced(engine, candidate.source_id, candidate.wave_id,
                           budget_seconds=budget_seconds)


def _lane_turn(connection, current, row, remaining, stable_root):
    from app import console_completion_geometry as completion_geometry
    from app import console_completion_queue_links as queue_links
    from app import console_flight_board_inputs as board_inputs
    from app import console_flight_lane_builds as builds
    from app import console_flight_queue_frames as frames
    from app import console_read_models as rm

    base = dict(source_id=row['source_id'], wave_id=row['wave_id'],
                coverage_verified=False, reader_approved=False)
    if not stable_root:
        return dict(base, phase='LANE_STABILITY_WAIT',
                    request_phase=row['phase'], used=0)
    if row['phase'] == 'LANE_START':
        pending_peer = connection.execute(select(requests.c.source_id).where(
            requests.c.tenant_id == current['tenant_id'],
            requests.c.generation == current['generation'],
            requests.c.protocol == PROTOCOL,
            requests.c.state == 'WORKING',
            requests.c.phase.in_(('CAPTURE_START','CAPTURE_BUILD',
                                  'CAPACITY_START','CAPACITY_BUILD')),
            or_(requests.c.source_id != row['source_id'],
                requests.c.wave_id != row['wave_id'])).limit(1)).first()
        if (pending_peer is not None
                and row['cohort_waits'] < MAX_PRIVATE_LANE_COHORT_WAITS):
            changed = connection.execute(update(requests).where(
                requests.c.tenant_id == row['tenant_id'],
                requests.c.source_id == row['source_id'],
                requests.c.wave_id == row['wave_id'],
                requests.c.protocol == PROTOCOL,
                requests.c.generation == row['generation'],
                requests.c.execution_id == row['execution_id'],
                requests.c.phase == 'LANE_START',
                requests.c.state == 'WORKING')
                .values(cohort_waits=row['cohort_waits'] + 1,
                        updated_at=func.now())).rowcount
            if changed != 1:
                raise raw.Unavailable('BOARD_REQUEST_CONFLICT_PRESERVED')
            return dict(base, phase='LANE_COHORT_WAIT',
                        request_phase='LANE_START', used=1,
                        cohort_waits=row['cohort_waits'] + 1)
        prepared = _lane_basis_at_current(connection, current, row)
        if prepared is None:
            return dict(base, phase='CAPACITY_REFRESH_REQUIRED',
                        request_phase='CAPTURE_START', used=1)
        if not completion_geometry.ready(
                connection,current,queue_links.KIND):
            scheduled=completion_geometry.request_replay(
                connection,current,queue_links.KIND,
                limit=min(remaining,100))
            return dict(base,phase='IDLE_GEOMETRY_PREPARING',
                        request_phase='LANE_START',used=max(1,scheduled))
        if not queue_links.ready(connection,current):
            queue_links.request(connection,current)
            return dict(base,phase='IDLE_LINKS_PREPARING',
                        request_phase='LANE_START',used=1)
        basis, encoded = prepared
        cohort = [(row, basis, encoded)]
        candidates = connection.execute(select(requests).where(
            requests.c.tenant_id == current['tenant_id'],
            requests.c.generation == current['generation'],
            requests.c.protocol == PROTOCOL,
            requests.c.state == 'WORKING',
            requests.c.phase == 'LANE_START',
            or_(requests.c.source_id != row['source_id'],
                requests.c.wave_id != row['wave_id']))
            .order_by(requests.c.updated_at, requests.c.source_id,
                      requests.c.wave_id)
            .limit(MAX_PRIVATE_LANE_COHORT - 1)
            .with_for_update(skip_locked=True)).mappings()
        rates = {basis['rates'][0][0]: basis['rates'][0]}
        for candidate in candidates:
            candidate = _decode(candidate, current)
            prepared = _lane_basis_at_current(connection, current, candidate)
            if prepared is None:
                continue
            candidate_basis, candidate_encoded = prepared
            rate = candidate_basis['rates'][0]
            if rate[0] in rates and rates[rate[0]] != rate:
                continue
            rates[rate[0]] = rate
            cohort.append((candidate, candidate_basis, candidate_encoded))
        combined = dict(basis,
            waves=sorted((item[1]['waves'][0] for item in cohort),
                         key=lambda value: value[0]),
            rates=sorted(rates.values(), key=lambda value: value[0]))
        wave_ids=[item[0]['wave_id'] for item in cohort]
        if connection.execute(select(rm.facts.panel_jobs.c.scope_id).where(
                rm.facts.panel_jobs.c.tenant_id==current['tenant_id'],
                rm.facts.panel_jobs.c.family==board_inputs.FAMILY,
                rm.facts.panel_jobs.c.scope_id.in_(wave_ids)).limit(1)).first():
            return dict(base,phase='LANE_POINT_PREPARING',
                        request_phase='LANE_START',used=1)
        from app import console_flight_idle_builds as idle_builds
        if not idle_builds.attached_admission_available(connection,current):
            return dict(base,phase='IDLE_COMPANION_BUSY',
                        request_phase='LANE_START',used=1)
        lane_generation = frames.begin(connection, current,
            wave_ids, combined)
        idle_builds.begin_attached(connection,current,lane_generation)
        removed = connection.execute(delete(rm.facts.panel_jobs).where(
            rm.facts.panel_jobs.c.tenant_id == current['tenant_id'],
            rm.facts.panel_jobs.c.family == builds.FAMILY,
            rm.facts.panel_jobs.c.scope_id == 0)).rowcount
        if removed != 1:
            raise raw.Unavailable('BOARD_REQUEST_LANE_OWNERSHIP_CONFLICT')
        for candidate, _candidate_basis, candidate_encoded in cohort:
            changed = connection.execute(update(requests).where(
                requests.c.tenant_id == candidate['tenant_id'],
                requests.c.source_id == candidate['source_id'],
                requests.c.wave_id == candidate['wave_id'],
                requests.c.protocol == PROTOCOL,
                requests.c.generation == candidate['generation'],
                requests.c.execution_id == candidate['execution_id'],
                requests.c.phase == 'LANE_START',
                requests.c.state == 'WORKING')
                .values(phase='LANE_BUILD', lane_generation=lane_generation,
                        basis_json=candidate_encoded,
                        updated_at=func.now())).rowcount
            if changed != 1:
                raise raw.Unavailable('BOARD_REQUEST_CONFLICT_PRESERVED')
        return dict(base, phase='LANE_STARTED', request_phase='LANE_BUILD',
                    lane_generation=lane_generation, lane_cohort_size=len(cohort),
                    used=min(remaining, 2 + len(cohort) - 1))
    job = builds._get(connection, current, row['lane_generation'])
    used, done = builds.advance(connection, current, remaining)
    if not done:
        return dict(base, phase='LANE_BUILD', request_phase='LANE_BUILD',
                    lane_generation=row['lane_generation'], used=used)
    builds._get(connection, current, row['lane_generation'])
    changed = connection.execute(update(requests).where(
        requests.c.tenant_id == row['tenant_id'],
        requests.c.source_id == row['source_id'],
        requests.c.wave_id == row['wave_id'],
        requests.c.protocol == PROTOCOL,
        requests.c.generation == row['generation'],
        requests.c.execution_id == row['execution_id'],
        requests.c.phase == 'LANE_BUILD', requests.c.state == 'WORKING')
        .values(phase='COMPOSE_REQUIRED', updated_at=func.now())).rowcount
    if changed != 1:
        raise raw.Unavailable('BOARD_REQUEST_CONFLICT_PRESERVED')
    return dict(base, phase='LANE_READY', request_phase='COMPOSE_REQUIRED',
                lane_generation=row['lane_generation'], used=used)


def advance(connection, current, remaining, *, stable_root=True, dedicated=False):
    """Spend one residual Root unit on the oldest current request."""
    if (type(remaining) is not int or not 2 <= remaining <= 1000
            or type(stable_root) is not bool or type(dedicated) is not bool):
        raise ValueError('Invalid board request budget')
    references._check(connection, current)
    preflight(connection, mandatory=True)
    row = _next_request(connection, current, lock=True,
                        private_eligible=dedicated)
    if row is None:
        return dict(phase='IDLE', used=0, coverage_verified=False,
                    reader_approved=False)
    row = _decode(row, current)
    if row['phase'] in ('CAPTURE_START','CAPTURE_BUILD','CAPACITY_START','CAPACITY_BUILD'):
        result = _capacity_turn(connection, current, row, remaining, stable_root)
    elif row['phase'] in ('LANE_START', 'LANE_BUILD'):
        result = _lane_turn(connection, current, row, remaining, stable_root)
    else:
        result = None
    if result is not None:
        if result['used']:
            changed = connection.execute(update(requests).where(
                requests.c.tenant_id == row['tenant_id'],
                requests.c.source_id == row['source_id'],
                requests.c.wave_id == row['wave_id'],
                requests.c.protocol == PROTOCOL,
                requests.c.generation == row['generation'],
                requests.c.execution_id == row['execution_id'],
                requests.c.state == 'WORKING').values(
                    yield_version=current['version'],
                    updated_at=func.now())).rowcount
            if changed != 1:
                raise raw.Unavailable('BOARD_REQUEST_CONFLICT_PRESERVED')
        return result
    if row['phase'] == 'COMPOSE_REQUIRED':
        return dict(phase='COMPOSE_REQUIRED', request_phase=row['phase'], used=0,
                    source_id=row['source_id'], wave_id=row['wave_id'],
                    lane_generation=row['lane_generation'],
                    coverage_verified=False, reader_approved=False)
    if row['phase'] == 'ATTEMPT_RECHECK_REQUIRED':
        return _finish_attempt_recheck(connection, current, row, remaining)
    if row['phase'] == 'OBJECTS':
        result = references.residual_turn(connection, current,
            (row['source_id'], row['wave_id']), remaining)
    else:
        # Once enrollment changes the source epoch, the closure used by the
        # immutable object pass is expected to be old.  Revalidating that
        # closure before every attempt page would permanently return
        # CLOSURE_CHANGED.  The enrolled attempt/task jobs are instead bound to
        # the request's exact execution identity and have their own live epoch
        # checks around every page.
        from app import console_flight_board_attempt_verify as attempt_verify
        from app import console_flight_board_task_verify as task_verify
        deadline = connection.info['console_projection_budget'][1]
        seconds = min(2., deadline - time.monotonic())
        if seconds < .01:
            raise raw.Unavailable('RAW_EPOCH_TIME_BUDGET')
        prepare = attempt_verify.prepare_unit if row['phase'] == 'ATTEMPTS' \
            else task_verify.prepare_unit
        result = prepare(connection, current, row['source_id'], row['wave_id'],
            row['execution_id'], work_budget=remaining, budget_seconds=seconds)
    transitions = {'OBJECTS_COMPARED': 'ATTEMPTS',
                   'ATTEMPTS_COMPARED': 'TASKS',
                   'TASKS_COMPARED': 'ATTEMPT_RECHECK_REQUIRED'}
    next_phase = transitions.get(result['phase'], row['phase'])
    changed = connection.execute(update(requests).where(
        requests.c.tenant_id == row['tenant_id'],
        requests.c.source_id == row['source_id'],
        requests.c.wave_id == row['wave_id'],
        requests.c.protocol == PROTOCOL,
        requests.c.generation == row['generation'],
        requests.c.execution_id == row['execution_id'],
        requests.c.phase == row['phase'], requests.c.state == 'WORKING')
        .values(phase=next_phase, updated_at=func.now())).rowcount
    if changed != 1:
        raise raw.Unavailable('BOARD_REQUEST_CONFLICT_PRESERVED')
    return dict(result, request_phase=next_phase, source_id=row['source_id'],
                wave_id=row['wave_id'])
