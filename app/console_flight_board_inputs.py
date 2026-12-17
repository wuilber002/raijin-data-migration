"""Exact object timing points for the board, paid by the existing Root.

The board counts non-null timestamps, not state-based restored/transferred
counters. Raw availability comes from the existing completion packet: its
unconditional semantics must not change the report's request-filtered facts.
No HTTP reader, lane approximation, or second consolidator is registered here.
"""
import json
import time

from sqlalchemy import BigInteger, Boolean, Integer, func, inspect, select, update

from app import console_read_facts as facts, console_completion_inputs as completion

VERSION = 3
# Object coverage is independent of the DTO and metadata protocol. Updating
# task/attempt inputs must never replay a multi-million-object inventory.
OBJECT_VERSION = 1
ATTEMPT_VERSION = 1
FAMILY = 'flight-board-wave'
REPLAY = 'flight-board-replay'
ATTEMPT_REPLAY = 'flight-attempt-replay'
REPLAYS = {'objects': ('board_cursor', 'board_done', REPLAY),
    'restore_attempts': ('board_attempt_cursor', 'board_attempt_done', ATTEMPT_REPLAY),
    'transfer_lane_segments': ('board_lane_cursor', 'board_lane_done', 'flight-lane-replay'),
    'transfer_queue_items': ('board_queue_cursor','board_queue_done','flight-queue-replay')}
SCOPE = 'ui/'+FAMILY
DIMENSION = 'board:objects'
ATTEMPT_DIMENSION = 'board:attempts'
ALIAS = 'board_object_times'
MAX_POINT = 2048
COUNTS = ('objects', 'restored_objects', 'transferred_objects', 'invalid_objects')
TIMES = ('restore_requested_at', 'first_available_at', 'last_available_at',
    'transfer_started_at', 'transfer_completed_at', 'nearest_pending_expiry_at')


class InputsPending(RuntimeError):
    """Incomplete upgrade coverage is preparation, not an invented empty wave."""

    def __init__(self, kind='objects'):
        if kind not in REPLAYS:
            raise ValueError('Unknown board replay kind')
        self.kind = kind
        super().__init__('Board inputs pending: '+kind)


def preflight(connection, *, mandatory=False, attempts_mandatory=False, lane_mandatory=False, queue_mandatory=False):
    inspector=inspect(connection)
    table=facts.panel_bootstrap.name
    if not inspector.has_table(table):
        if mandatory or attempts_mandatory or lane_mandatory or queue_mandatory: raise ValueError('Board replay metadata is absent')
        return
    columns={column['name']:column for column in inspector.get_columns(table)}
    for name,expected,defaults,required in (
            ('board_cursor',BigInteger,{'0',"'0'::bigint"},mandatory),
            ('board_done',Boolean,{'true','1',"'true'::boolean"},mandatory),
            ('board_attempt_cursor',BigInteger,{'0',"'0'::bigint"},attempts_mandatory),
            ('board_attempt_done',Boolean,{'true','1',"'true'::boolean"},attempts_mandatory),
            ('board_lane_cursor',BigInteger,{'0',"'0'::bigint"},lane_mandatory),
            ('board_lane_done',Boolean,{'true','1',"'true'::boolean"},lane_mandatory),
            ('board_queue_cursor',BigInteger,{'0',"'0'::bigint"},queue_mandatory),
            ('board_queue_done',Boolean,{'true','1',"'true'::boolean"},queue_mandatory)):
        actual=columns.get(name)
        if actual is None:
            if required: raise ValueError('Board replay field is absent')
            continue
        compatible=isinstance(actual['type'],expected)
        if expected is BigInteger and connection.dialect.name=='sqlite':
            compatible=isinstance(actual['type'],Integer)
        if not compatible or actual['nullable'] or str(actual.get('default')).lower().strip('() ') not in defaults:
            raise ValueError('Board replay field is incompatible')


def encode(kind, row):
    if kind == 'restore_attempts' and 'created_at' in row:
        try:
            stamp = facts.timestamp(row['created_at'])
            value = stamp.isoformat() if stamp is not None else None
        except (ValueError, TypeError, OverflowError):
            value = None
        return dict(board_attempt_version=ATTEMPT_VERSION, board_attempt_created_at=value)
    required = {'restored_at', 'restore_requested_at', 'transferred_at',
        'restore_expires_at', 'transfer_started_at'}
    if kind != 'objects' or not required <= row.keys():
        return {}
    expiry = row['restore_expires_at'] if row['transferred_at'] is None else None
    return dict(board_input_version=OBJECT_VERSION,
        board_pending_expiry_at=facts.timestamp(expiry).isoformat() if expiry is not None else None)


def _valid_version(payload):
    return (payload and type(payload.get('board_input_version')) is int
        and payload['board_input_version'] == OBJECT_VERSION)


def _attempt_version(payload):
    return (payload and type(payload.get('board_attempt_version')) is int
        and payload['board_attempt_version'] == ATTEMPT_VERSION)


def attempt_time(payload):
    """Exact created-at, independent of unrelated Batch/report field validity."""
    value = payload['board_attempt_created_at']
    if type(value) is not str or not 1 <= len(value) <= 64:
        raise ValueError('Unknown attempt creation time')
    return facts.timestamp(value)


def attempt_contributions(payload):
    if not _attempt_version(payload) or payload.get('w') is None:
        return {}
    value = dict(objects=1)
    try:
        attempt_time(payload)
    except (ValueError, TypeError, KeyError, OverflowError):
        value['invalid_objects'] = 1
    return {('wave', payload['w'], ATTEMPT_DIMENSION): value}


def _values(payload):
    raw = completion.packet('objects', payload)
    if raw['source_id'] != payload.get('s') or raw['wave_id'] != payload.get('w'):
        raise ValueError('Board object ownership disagrees')
    for key in ('r', 'x'):
        if key not in payload or (payload[key] is not None and type(payload[key]) is not int):
            raise ValueError('Unknown board timestamp count')
    restored = raw['restored_at']
    if (restored is None) != (payload['r'] is None):
        raise ValueError('Board availability evidence disagrees')
    if restored is not None and int(facts.timestamp(restored).timestamp()) != payload['r']:
        raise ValueError('Board availability timestamp disagrees')
    completed = facts.timestamp(payload.get('fact_completed_at'))
    if (completed is None) != (payload['x'] is None) or (
            completed is not None and int(completed.timestamp()) != payload['x']):
        raise ValueError('Board completion timestamp disagrees')
    expiry = payload['board_pending_expiry_at']
    if expiry is not None:
        if type(expiry) is not str or len(expiry) > 64 or payload['x'] is not None:
            raise ValueError('Invalid pending board expiry')
        expiry = facts.timestamp(expiry)
    return restored, expiry


def contributions(payload):
    if not _valid_version(payload) or payload.get('w') is None:
        return {}
    value = dict(objects=1)
    try:
        restored, _expiry = _values(payload)
        value.update(restored_objects=int(restored is not None), transferred_objects=int(payload['x'] is not None))
    except (ValueError, TypeError, KeyError, OverflowError, completion.InputUpgradePending):
        value['invalid_objects'] = 1
    return {('wave', payload['w'], DIMENSION): value}


def aliases(kind, payload):
    if kind != 'objects':
        return {}
    value = None
    if _valid_version(payload) and payload.get('w') is not None:
        try:
            restored, expiry = _values(payload)
            if restored is not None or expiry is not None:
                value = dict(s=payload['s'], w=payload['w'], fact_restored_at=restored,
                    fact_expires_at=expiry, expiry_accounted=True)
        except (ValueError, TypeError, KeyError, OverflowError, completion.InputUpgradePending):
            pass  # Compensable invalid_objects blocks publication, never a false zero.
    return {ALIAS: value}  # Tombstone removes aliases after reparent/correction/delete.


def prepare_upgrade(connection, kind='objects'):
    """Independent Root cursor; do not pause every panel behind facts.ready()."""
    from app import console_read_models as rm
    cursor, done, family = REPLAYS[kind]
    owners = list(connection.execute(select(rm.control.c.tenant_id,rm.control.c.version).where(
        rm.control.c.id.in_((1, 2)),rm.control.c.capture_enabled.is_(True))))
    if not owners:
        return
    connection.execute(update(facts.panel_bootstrap).where(facts.panel_bootstrap.c.tenant_id.in_([row[0] for row in owners]))
        .values(**dict(wave_cursor=0,waves_done=False,**{cursor:0,done:False})))
    stamp=rm.now()
    rm._upsert(connection,facts.panel_jobs,[dict(tenant_id=tenant,family=family,scope_id=0,
        queued_at=stamp,due_at=stamp,attempts=0,requested_version=version) for tenant,version in owners],
        ('tenant_id','family','scope_id'),('queued_at','due_at','attempts','requested_version'))


def advance(connection,current,limit,kind='objects'):
    """One restartable applied-ledger page, sharing Root's entity/time budget.

    Legacy unassigned objects are skipped without re-reading their originals.
    Replay only queues IDs into the ordinary replacement/ack path; it cannot
    manufacture counters or mutate an operational object. Rotating this job's
    age lets unrelated panels continue during a multi-million-row upgrade.
    """
    from app import console_read_models as rm
    cursor, done, _family = REPLAYS[kind]
    if type(limit) is not int or not 1<=limit<=1000:
        raise ValueError('Invalid board replay budget')
    if rm.state(connection)['tenant_id']!=current['tenant_id']:
        _fail()
    budget=connection.info.get('console_projection_budget')
    def check():
        if budget and budget[0] is connection.get_transaction() and time.monotonic()>=budget[1]:
            raise InputsPending(kind)
    check()
    table=facts.panel_bootstrap
    row=connection.execute(select(table.c[cursor].label('cursor_id'),table.c[done].label('complete')).where(
        table.c.tenant_id==current['tenant_id'])).first()
    if row is not None and (type(row.cursor_id) is not int or not 0<=row.cursor_id<2**63):
        _fail()
    if row is None or row.complete:
        return 1,True
    page=list(connection.execute(select(rm.ledger.c.entity_id,
        func.substr(rm.ledger.c.payload_json,1,16385)).where(rm.ledger.c.tenant_id==current['tenant_id'],
            rm.ledger.c.entity_type==kind,rm.ledger.c.entity_id>row.cursor_id)
        .order_by(rm.ledger.c.entity_id).limit(limit)))
    requests=[];stamp=rm.now()
    for identity,raw in page:
        check()
        try:
            if len(raw)>16384: _fail()
            packet=json.loads(raw)
            if type(packet) is not dict: _fail()
        except (ValueError,TypeError,RecursionError):
            _fail()
        if kind == 'transfer_lane_segments':
            from app import console_flight_lane_inputs
            known = console_flight_lane_inputs.known(packet) and console_flight_lane_inputs.expiry_known(packet)
        elif kind=='transfer_queue_items':
            from app import console_flight_queue_inputs
            known=console_flight_queue_inputs.known(packet)
        else:
            known = _valid_version(packet) if kind=='objects' else _attempt_version(packet)
        if 'w' not in packet or packet['w'] is not None and not known:
            requests.append(dict(tenant_id=current['tenant_id'],entity_type=kind,entity_id=identity,
                bootstrap=False,queued_at=stamp,changed_at=stamp,source_id=packet.get('s')))
    if requests:
        rm._upsert(connection,rm.changes,requests,('tenant_id','entity_type','entity_id'),('changed_at',))
    connection.execute(update(table).where(table.c.tenant_id==current['tenant_id']).values(
        **{cursor:page[-1][0] if page else row.cursor_id,done:not page}))
    return max(1,len(page)),not page


def request_replay(connection,current,kind='objects'):
    """Root-only repair admission for an inherited pre-v110 namespace.

    Fresh captures already have exact counters and never need another full
    pass. A newly copied legacy namespace can request its first pass when a
    paid wave builder proves missing coverage. Never reset a completed pass
    repeatedly or override a replay job's existing error backoff.
    """
    from app import console_read_models as rm
    cursor, done, family = REPLAYS[kind]
    table=facts.panel_bootstrap
    row=connection.execute(select(table.c[cursor].label('cursor_id'),table.c[done].label('complete')).where(
        table.c.tenant_id==current['tenant_id'])).first()
    if row is None or row.complete and row.cursor_id>0:
        return
    if row.complete:
        connection.execute(update(table).where(table.c.tenant_id==current['tenant_id'])
            .values(**{done:False}))
    stamp=rm.now()
    rm._upsert(connection,facts.panel_jobs,dict(tenant_id=current['tenant_id'],family=family,scope_id=0,
        queued_at=stamp,due_at=stamp,attempts=0,requested_version=current['version']),
        ('tenant_id','family','scope_id'),('requested_version',),newer_version_only=True)


def _fail():
    from app import console_read_models as rm
    raise rm.ProjectionUnavailable('Insumos da timeline incompatíveis; nenhum inventário foi consultado pela leitura.')


def _counts(connection, tenant, identity):
    from app import console_read_models as rm
    cell = rm.cells
    raw = connection.scalar(select(func.substr(cell.c.metrics_json, 1, MAX_POINT+1)).where(
        cell.c.tenant_id == tenant, cell.c.scope_type == 'wave', cell.c.scope_id == identity,
        cell.c.dimension == DIMENSION))
    try:
        value = json.loads(raw) if raw is not None else {}
        if (type(value) is not dict or not set(value) <= set(COUNTS)
                or raw is not None and (len(raw) > MAX_POINT or not value.get('objects'))
                or any(type(item) is not int or not 0 <= item < 2**127 for item in value.values())
                or value.get('invalid_objects', 0)
                or max(value.get('restored_objects', 0), value.get('transferred_objects', 0)) > value.get('objects', 0)):
            _fail()
        return {key: value.get(key, 0) for key in COUNTS}
    except (ValueError, TypeError, RecursionError):
        _fail()


def _metadata(view, current, identity):
    """Fixed counters and two indexed heads, never historical bodies.

    Attempt ordering intentionally differs from report paging: the board's
    retry boundary is newest (created_at, id), tasks are newest id. Reuse the
    report time index without changing the report's public ID cursor.
    """
    from app import console_read_models as rm, console_report_records as records
    from app import console_report_statistics as statistics
    kinds = ('tasks', 'restore_attempts')
    for table, done in ((rm.bootstrap, 'enumerated'), (facts.checkpoint, 'done')):
        states = dict(view.connection.execute(select(table.c.entity_type, table.c[done]).where(
            table.c.tenant_id == view.tenant, table.c.entity_type.in_(kinds))).all())
        if set(states) != set(kinds) or not all(states.values()):
            raise InputsPending('restore_attempts')

    def counter(dimension, allowed, *, allow_invalid=False):
        table = rm.cells
        raw = view.connection.scalar(select(func.substr(table.c.metrics_json, 1, MAX_POINT+1)).where(
            table.c.tenant_id == view.tenant, table.c.scope_type == 'wave',
            table.c.scope_id == identity, table.c.dimension == dimension))
        try:
            value = json.loads(raw) if raw is not None else {}
            if (type(value) is not dict or not set(value) <= allowed
                    or raw is not None and (len(raw) > MAX_POINT or not value.get('objects'))
                    or any(type(item) is not int or not 0 <= item < 2**127 for item in value.values())
                    or value.get('invalid_objects', 0) > value.get('objects', 0)
                    or not allow_invalid and value.get('invalid_objects', 0)):
                _fail()
        except (ValueError, TypeError, RecursionError):
            _fail()
        return value.get('objects', 0)

    # Every captured report attempt contributes objects=1, even when its
    # unrelated request counters are malformed. That must not hide a valid
    # creation date or invent zero retries in this independent consumer.
    count = counter('report:restore_attempts', {'objects', 'invalid_objects',
        *statistics.FIELDS['restore_attempts']}, allow_invalid=True)
    covered = counter(ATTEMPT_DIMENSION, {'objects', 'invalid_objects'})
    if covered < count:
        raise InputsPending('restore_attempts')
    if covered != count:
        _fail()
    table = facts.facts
    task = view.connection.execute(select(table.c.entity_id, func.substr(table.c.state, 1, 81)).where(
        table.c.tenant_id == view.tenant, table.c.entity_type == 'tasks', table.c.wave_id == identity)
        .order_by(table.c.entity_id.desc()).limit(1)).first()
    if task and (type(task[0]) is not int or not 0 < task[0] < 2**63
            or type(task[1]) is not str or not 1 <= len(task[1]) <= 80):
        _fail()
    table = records.records
    attempt = view.connection.execute(select(table.c.entity_id, table.c.order_at).where(
        table.c.tenant_id == view.tenant, table.c.entity_type == 'restore_attempts', table.c.wave_id == identity)
        .order_by(table.c.order_at.desc(), table.c.entity_id.desc()).limit(1)).first()
    if bool(attempt) != bool(count):
        _fail()
    if attempt and (type(attempt[0]) is not int or not 0 < attempt[0] < 2**63 or attempt[1] is None):
        _fail()
    return dict(latest_task_id=task[0] if task else None, latest_task_state=task[1] if task else None,
        restore_attempt_count=count,
        latest_restore_attempt=dict(id=attempt[0], created_at=facts.timestamp(attempt[1])) if attempt else None)


def build(view, identity):
    """One paid wave: finite cells, indexed extrema/heads, no domain history SQL."""
    from app import console_read_models as rm, console_source_report_pages as pages, console_flight_lane_inputs as lane
    from app.console_export_report_values import MAX_WAVE_LEDGER
    if type(identity) is not int or not 0 < identity < 2**63:
        raise ValueError('Invalid board wave identity')
    current = pages._check(view)
    if not current['baseline_complete'] or not current['capture_enabled'] or current['state'] != 'SHADOW':
        raise InputsPending()
    raw = view.connection.scalar(select(func.substr(rm.ledger.c.payload_json, 1, MAX_WAVE_LEDGER+1)).where(
        rm.ledger.c.tenant_id == view.tenant, rm.ledger.c.entity_type == 'waves', rm.ledger.c.entity_id == identity))
    if raw is None:
        return None
    try:
        if len(raw) > MAX_WAVE_LEDGER:
            _fail()
        wave = json.loads(raw)
        source = wave['s']
        if type(source) is not int or not 0 < source < 2**63:
            _fail()
    except (ValueError, TypeError, KeyError, RecursionError):
        _fail()
    if not rm.scopes.source_allowed(view.connection, source):
        return None
    if rm.membership.panel_blocked(view.connection, view.tenant, FAMILY, identity):
        raise rm.membership.MembershipPending()
    total = pages._totals(view, identity, metrics=('objects',))['objects']
    counts = _counts(view.connection, view.tenant, identity)
    if counts['objects'] < total:
        raise InputsPending()
    if counts['objects'] != total:
        _fail()
    def edge(kind, name, *, last=False):
        return facts.edge(view.connection, view.tenant, kind, 'wave', identity, name, last=last)
    values = dict(total_objects=total, restored_objects=counts['restored_objects'],
        transferred_objects=counts['transferred_objects'],
        restore_requested_at=edge('objects', 'requested_at'),
        first_available_at=edge(ALIAS, 'restored_at'),
        last_available_at=edge(ALIAS, 'restored_at', last=True) if total and counts['restored_objects'] == total else None,
        transfer_started_at=edge('objects', 'started_at'),
        transfer_completed_at=edge('objects', 'completed_at', last=True) if total and counts['transferred_objects'] == total else None,
        nearest_pending_expiry_at=edge(ALIAS, 'expires_at'))
    # Counted milestones must have their matching indexed evidence, including
    # legacy availability without a restore request and historical revisions.
    if ((counts['restored_objects'] > 0) != (values['first_available_at'] is not None)
            or (bool(total) and counts['restored_objects'] == total) != (values['last_available_at'] is not None)
            or (bool(total) and counts['transferred_objects'] == total) != (values['transfer_completed_at'] is not None)):
        _fail()
    value = dict(protocol=VERSION, wave_id=identity, source_id=source, object_times=values,
        **_metadata(view, current, identity), lane_candidates=lane.counts(view, identity))
    pages._json(value, MAX_POINT)
    pages._check(view)
    return value
