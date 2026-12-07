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

VERSION = 1
FAMILY = 'flight-board-wave'
REPLAY = 'flight-board-replay'
SCOPE = 'ui/'+FAMILY
DIMENSION = 'board:objects'
ALIAS = 'board_object_times'
MAX_POINT = 2048
COUNTS = ('objects', 'restored_objects', 'transferred_objects', 'invalid_objects')
TIMES = ('restore_requested_at', 'first_available_at', 'last_available_at',
    'transfer_started_at', 'transfer_completed_at', 'nearest_pending_expiry_at')


class InputsPending(RuntimeError):
    """Incomplete upgrade coverage is preparation, not an invented empty wave."""


def preflight(connection, *, mandatory=False):
    inspector=inspect(connection)
    table=facts.panel_bootstrap.name
    if not inspector.has_table(table):
        if mandatory: raise ValueError('Board replay metadata is absent')
        return
    columns={column['name']:column for column in inspector.get_columns(table)}
    for name,expected,defaults in (
            ('board_cursor',BigInteger,{'0',"'0'::bigint"}),
            ('board_done',Boolean,{'true','1',"'true'::boolean"})):
        actual=columns.get(name)
        if actual is None:
            if mandatory: raise ValueError('Board replay field is absent')
            continue
        compatible=isinstance(actual['type'],expected)
        if expected is BigInteger and connection.dialect.name=='sqlite':
            compatible=isinstance(actual['type'],Integer)
        if not compatible or actual['nullable'] or str(actual.get('default')).lower().strip('() ') not in defaults:
            raise ValueError('Board replay field is incompatible')


def encode(kind, row):
    required = {'restored_at', 'restore_requested_at', 'transferred_at',
        'restore_expires_at', 'transfer_started_at'}
    if kind != 'objects' or not required <= row.keys():
        return {}
    expiry = row['restore_expires_at'] if row['transferred_at'] is None else None
    return dict(board_input_version=VERSION,
        board_pending_expiry_at=facts.timestamp(expiry).isoformat() if expiry is not None else None)


def _valid_version(payload):
    return (payload and type(payload.get('board_input_version')) is int
        and payload['board_input_version'] == VERSION)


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


def prepare_upgrade(connection):
    """Independent Root cursor; do not pause every panel behind facts.ready()."""
    from app import console_read_models as rm
    owners = list(connection.execute(select(rm.control.c.tenant_id,rm.control.c.version).where(
        rm.control.c.id.in_((1, 2)),rm.control.c.capture_enabled.is_(True))))
    if not owners:
        return
    connection.execute(update(facts.panel_bootstrap).where(facts.panel_bootstrap.c.tenant_id.in_([row[0] for row in owners]))
        .values(wave_cursor=0,waves_done=False,board_cursor=0,board_done=False))
    stamp=rm.now()
    rm._upsert(connection,facts.panel_jobs,[dict(tenant_id=tenant,family=REPLAY,scope_id=0,
        queued_at=stamp,due_at=stamp,attempts=0,requested_version=version) for tenant,version in owners],
        ('tenant_id','family','scope_id'),('queued_at','due_at','attempts','requested_version'))


def advance(connection,current,limit):
    """One restartable applied-ledger page, sharing Root's entity/time budget.

    Legacy unassigned objects are skipped without re-reading their originals.
    Replay only queues IDs into the ordinary replacement/ack path; it cannot
    manufacture counters or mutate an operational object. Rotating this job's
    age lets unrelated panels continue during a multi-million-row upgrade.
    """
    from app import console_read_models as rm
    if type(limit) is not int or not 1<=limit<=1000:
        raise ValueError('Invalid board replay budget')
    if rm.state(connection)['tenant_id']!=current['tenant_id']:
        _fail()
    budget=connection.info.get('console_projection_budget')
    def check():
        if budget and budget[0] is connection.get_transaction() and time.monotonic()>=budget[1]:
            raise InputsPending()
    check()
    table=facts.panel_bootstrap
    row=connection.execute(select(table.c.board_cursor,table.c.board_done).where(
        table.c.tenant_id==current['tenant_id'])).first()
    if row is not None and (type(row.board_cursor) is not int or not 0<=row.board_cursor<2**63):
        _fail()
    if row is None or row.board_done:
        return 1,True
    page=list(connection.execute(select(rm.ledger.c.entity_id,
        func.substr(rm.ledger.c.payload_json,1,16385)).where(rm.ledger.c.tenant_id==current['tenant_id'],
            rm.ledger.c.entity_type=='objects',rm.ledger.c.entity_id>row.board_cursor)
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
        if 'w' not in packet or packet['w'] is not None and not _valid_version(packet):
            requests.append(dict(tenant_id=current['tenant_id'],entity_type='objects',entity_id=identity,
                bootstrap=False,queued_at=stamp,changed_at=stamp,source_id=packet.get('s')))
    if requests:
        rm._upsert(connection,rm.changes,requests,('tenant_id','entity_type','entity_id'),('changed_at',))
    connection.execute(update(table).where(table.c.tenant_id==current['tenant_id']).values(
        board_cursor=page[-1][0] if page else row.board_cursor,board_done=not page))
    return max(1,len(page)),not page


def request_replay(connection,current):
    """Root-only repair admission for an inherited pre-v110 namespace.

    Fresh captures already have exact counters and never need another full
    pass. A newly copied legacy namespace can request its first pass when a
    paid wave builder proves missing coverage. Never reset a completed pass
    repeatedly or override a replay job's existing error backoff.
    """
    from app import console_read_models as rm
    table=facts.panel_bootstrap
    row=connection.execute(select(table.c.board_cursor,table.c.board_done).where(
        table.c.tenant_id==current['tenant_id'])).first()
    if row is None or row.board_done and row.board_cursor>0:
        return
    if row.board_done:
        connection.execute(update(table).where(table.c.tenant_id==current['tenant_id'])
            .values(board_done=False))
    stamp=rm.now()
    rm._upsert(connection,facts.panel_jobs,dict(tenant_id=current['tenant_id'],family=REPLAY,scope_id=0,
        queued_at=stamp,due_at=stamp,attempts=0,requested_version=current['version']),
        ('tenant_id','family','scope_id'),('requested_version',))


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


def build(view, identity):
    """One paid wave: finite state cells and six indexed extrema, no object SQL."""
    from app import console_read_models as rm, console_source_report_pages as pages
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
    value = dict(protocol=VERSION, wave_id=identity, source_id=source, object_times=values)
    pages._json(value, MAX_POINT)
    pages._check(view)
    return value
