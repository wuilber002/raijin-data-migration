"""Durable opt-in requests for private board reference preparation.

The table is deliberately absent from migrations/startup.  A laboratory owner
must install it explicitly and enable its Root turn explicitly.  Completion of
this request only means that the private object/attempt/task references reached
their comparison points; it is not lane coverage or reader admission.
"""
import json
import re
import time

from sqlalchemy import (BigInteger, Column, DateTime, Integer, MetaData, String,
                        Table, Text, delete, func, inspect, select, update)

from app import console_flight_board_reference_jobs as references
from app import console_source_raw_closure as closure
from app import console_source_raw_epochs as raw
from app.console_read_facts import timestamp

PROTOCOL = 2
MAX_BASIS = 4096
PHASES = ('OBJECTS', 'ATTEMPTS', 'TASKS', 'ATTEMPT_RECHECK_REQUIRED',
          'LANE_BASIS_REQUIRED', 'LANE_START', 'LANE_BUILD',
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
    Column('lane_generation', String(32)),
    Column('basis_json', Text),
    Column('updated_at', DateTime(timezone=True), nullable=False))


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
    lane = row['lane_generation']
    if lane is not None and (type(lane) is not str
            or re.fullmatch(r'[a-f0-9]{32}', lane) is None):
        raise raw.Unavailable('BOARD_REQUEST_CONFLICT_PRESERVED')
    has_basis = row['basis_json'] is not None
    if ((row['phase'] in ('LANE_START', 'LANE_BUILD', 'COMPOSE_REQUIRED', 'DONE')) != has_basis
            or (row['phase'] in ('LANE_BUILD', 'COMPOSE_REQUIRED', 'DONE')) != (lane is not None)
            or row['basis_json'] is not None and (type(row['basis_json']) is not str
                or len(row['basis_json']) > MAX_BASIS)):
        raise raw.Unavailable('BOARD_REQUEST_CONFLICT_PRESERVED')
    if timestamp(row['updated_at']) is None:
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
        phase='OBJECTS', state='WORKING', lane_generation=None,
        basis_json=None, updated_at=func.now()))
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
        .values(phase='LANE_BASIS_REQUIRED', updated_at=func.now())).rowcount
    if changed != 1:
        raise raw.Unavailable('BOARD_REQUEST_CONFLICT_PRESERVED')
    return dict(base, phase='REFERENCES_DONE', request_phase='LANE_BASIS_REQUIRED', state='WORKING',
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


def provide_lane_basis(connection, current, source, wave, basis):
    """Attach an exact same-Root capacity point after references converge."""
    references._check(connection, current)
    row = _decode(_row(connection, current, source, wave), current)
    if row['phase'] != 'LANE_BASIS_REQUIRED' or row['state'] != 'WORKING':
        raise raw.Unavailable('BOARD_REQUEST_LANE_BASIS_NOT_EXPECTED')
    _value, encoded = _basis(basis, current, source, wave)
    changed = connection.execute(update(requests).where(
        requests.c.tenant_id == row['tenant_id'],
        requests.c.source_id == source, requests.c.wave_id == wave,
        requests.c.protocol == PROTOCOL,
        requests.c.generation == row['generation'],
        requests.c.execution_id == row['execution_id'],
        requests.c.phase == 'LANE_BASIS_REQUIRED',
        requests.c.state == 'WORKING')
        .values(phase='LANE_START', basis_json=encoded,
                lane_generation=None, updated_at=func.now())).rowcount
    if changed != 1:
        raise raw.Unavailable('BOARD_REQUEST_CONFLICT_PRESERVED')
    return dict(phase='LANE_START', state='WORKING',
                coverage_verified=False, reader_approved=False)


def lane_work_pending(connection, current):
    """Whether an explicitly installed request owns one finite lane unit."""
    preflight(connection, mandatory=True)
    row = connection.execute(select(requests).where(
        requests.c.tenant_id == current['tenant_id'],
        requests.c.generation == current['generation'],
        requests.c.protocol == PROTOCOL,
        requests.c.state == 'WORKING',
        requests.c.phase.in_(('LANE_START', 'LANE_BUILD')))
        .order_by(requests.c.updated_at, requests.c.source_id,
                  requests.c.wave_id).limit(1)).mappings().first()
    if row is None:
        return False
    _decode(row, current)
    return True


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

    with engine.connect() as connection:
        preflight(connection, mandatory=True)
        candidate = connection.execute(select(requests).where(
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
    with engine.connect() as connection:
        preflight(connection, mandatory=True)
        candidate = connection.execute(select(requests.c.source_id,
            requests.c.wave_id).where(requests.c.protocol == PROTOCOL,
            requests.c.phase == 'COMPOSE_REQUIRED',
            requests.c.state == 'WORKING')
            .order_by(requests.c.updated_at, requests.c.source_id,
                      requests.c.wave_id).limit(1)).first()
    if candidate is None:
        return None
    return finalize_fenced(engine, candidate.source_id, candidate.wave_id,
                           budget_seconds=budget_seconds)


def _lane_turn(connection, current, row, remaining, stable_root):
    from app import console_flight_lane_builds as builds
    from app import console_flight_queue_frames as frames
    from app import console_read_models as rm

    base = dict(source_id=row['source_id'], wave_id=row['wave_id'],
                coverage_verified=False, reader_approved=False)
    if not stable_root:
        return dict(base, phase='LANE_STABILITY_WAIT',
                    request_phase=row['phase'], used=0)
    basis, _encoded = _basis(row['basis_json'], current,
        row['source_id'], row['wave_id'],
        require_current=row['phase'] == 'LANE_START')
    if row['phase'] == 'LANE_START':
        lane_generation = frames.begin(connection, current,
                                       [row['wave_id']], basis)
        removed = connection.execute(delete(rm.facts.panel_jobs).where(
            rm.facts.panel_jobs.c.tenant_id == current['tenant_id'],
            rm.facts.panel_jobs.c.family == builds.FAMILY,
            rm.facts.panel_jobs.c.scope_id == 0)).rowcount
        if removed != 1:
            raise raw.Unavailable('BOARD_REQUEST_LANE_OWNERSHIP_CONFLICT')
        changed = connection.execute(update(requests).where(
            requests.c.tenant_id == row['tenant_id'],
            requests.c.source_id == row['source_id'],
            requests.c.wave_id == row['wave_id'],
            requests.c.protocol == PROTOCOL,
            requests.c.generation == row['generation'],
            requests.c.execution_id == row['execution_id'],
            requests.c.phase == 'LANE_START', requests.c.state == 'WORKING')
            .values(phase='LANE_BUILD', lane_generation=lane_generation,
                    updated_at=func.now())).rowcount
        if changed != 1:
            raise raw.Unavailable('BOARD_REQUEST_CONFLICT_PRESERVED')
        return dict(base, phase='LANE_STARTED', request_phase='LANE_BUILD',
                    lane_generation=lane_generation, used=2)
    job = builds._get(connection, current, row['lane_generation'])
    if job['source_version'] != current['version']:
        builds.abort(connection, current, row['lane_generation'],
                     raw.Unavailable('BOARD_REQUEST_LANE_ROOT_CHANGED'))
        changed = connection.execute(update(requests).where(
            requests.c.tenant_id == row['tenant_id'],
            requests.c.source_id == row['source_id'],
            requests.c.wave_id == row['wave_id'],
            requests.c.protocol == PROTOCOL,
            requests.c.generation == row['generation'],
            requests.c.execution_id == row['execution_id'],
            requests.c.phase == 'LANE_BUILD', requests.c.state == 'WORKING')
            .values(phase='LANE_BASIS_REQUIRED', lane_generation=None,
                    basis_json=None, updated_at=func.now())).rowcount
        if changed != 1:
            raise raw.Unavailable('BOARD_REQUEST_CONFLICT_PRESERVED')
        return dict(base, phase='LANE_RESTART_REQUIRED',
                    request_phase='LANE_BASIS_REQUIRED', used=1)
    used, done = builds.advance(connection, current, remaining)
    if not done:
        return dict(base, phase='LANE_BUILD', request_phase='LANE_BUILD',
                    lane_generation=row['lane_generation'], used=used)
    sealed = builds._get(connection, current, row['lane_generation'])
    if sealed['source_version'] != current['version']:
        raise raw.Unavailable('BOARD_REQUEST_LANE_ROOT_CHANGED')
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


def advance(connection, current, remaining, *, stable_root=True):
    """Spend one residual Root unit on the oldest current request."""
    if (type(remaining) is not int or not 2 <= remaining <= 1000
            or type(stable_root) is not bool):
        raise ValueError('Invalid board request budget')
    references._check(connection, current)
    preflight(connection, mandatory=True)
    row = connection.execute(select(requests).where(
        requests.c.tenant_id == current['tenant_id'],
        requests.c.generation == current['generation'],
        requests.c.protocol == PROTOCOL,
        requests.c.state == 'WORKING')
        .order_by(requests.c.updated_at, requests.c.source_id, requests.c.wave_id)
        .limit(1).with_for_update(skip_locked=True)).mappings().first()
    if row is None:
        return dict(phase='IDLE', used=0, coverage_verified=False,
                    reader_approved=False)
    row = _decode(row, current)
    if row['phase'] == 'LANE_BASIS_REQUIRED':
        return dict(phase='LANE_BASIS_REQUIRED', request_phase=row['phase'],
                    used=0, source_id=row['source_id'], wave_id=row['wave_id'],
                    coverage_verified=False, reader_approved=False)
    if row['phase'] in ('LANE_START', 'LANE_BUILD'):
        return _lane_turn(connection, current, row, remaining, stable_root)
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
