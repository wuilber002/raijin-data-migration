"""Independent bounded original-object pages for a future board comparison.

This is not an HTTP reader or a promotion gate. Callers must freeze the input
generation and fence concurrent changes before treating a completed scan as a
proof; a sequence of pages alone is not a consistent snapshot.
"""
import json
import re

from sqlalchemy import select, text

from app import console_read_facts as facts

MAX_PAGE = 256
CHECKPOINT_VERSION = 2
MAX_CHECKPOINT = 4096
TIME_FIELDS = ('restore_requested_at', 'restored_at', 'transfer_started_at',
               'transferred_at', 'restore_expires_at')
STATE_TIMES = ('requested', 'first_available', 'last_available', 'transfer_started',
               'transfer_completed', 'pending_expiry')


def _unique_pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('Duplicate board reference checkpoint field')
        result[key] = value
    return result


def initial(wave_id, ceiling):
    if type(wave_id) is not int or not 0 < wave_id < 2**63:
        raise ValueError('Invalid wave identity')
    if type(ceiling) is not int or not 0 <= ceiling < 2**63:
        raise ValueError('Invalid board reference frontier')
    return dict(wave_id=wave_id, ceiling=ceiling, cursor=0, objects=0, bytes=0, restored=0, transferred=0,
                requested=None, first_available=None, last_available=None,
                transfer_started=None, transfer_completed=None, pending_expiry=None, done=False)


def wave_ordered_index_available(connection):
    """Recognize a usable full B-tree prefix; never install or modify it."""
    if connection.dialect.name != 'postgresql':
        return False
    return bool(connection.scalar(text('''SELECT EXISTS (
        SELECT 1 FROM pg_catalog.pg_index i
        JOIN pg_catalog.pg_class t ON t.oid=i.indrelid
        JOIN pg_catalog.pg_namespace n ON n.oid=t.relnamespace
        JOIN pg_catalog.pg_class x ON x.oid=i.indexrelid
        JOIN pg_catalog.pg_am am ON am.oid=x.relam
        JOIN pg_catalog.pg_attribute w ON w.attrelid=t.oid AND w.attname='wave_id' AND NOT w.attisdropped
        JOIN pg_catalog.pg_attribute k ON k.attrelid=t.oid AND k.attname='id' AND NOT k.attisdropped
        JOIN pg_catalog.pg_opclass ow ON ow.oid=i.indclass[0]
        JOIN pg_catalog.pg_namespace nw ON nw.oid=ow.opcnamespace
        JOIN pg_catalog.pg_opclass ok ON ok.oid=i.indclass[1]
        JOIN pg_catalog.pg_namespace nk ON nk.oid=ok.opcnamespace
        WHERE n.nspname=current_schema() AND t.relname='objects' AND am.amname='btree'
          AND i.indisvalid AND i.indisready AND i.indislive
          AND i.indpred IS NULL AND i.indexprs IS NULL AND i.indnkeyatts >= 2
          AND i.indkey[0]=w.attnum AND i.indkey[1]=k.attnum AND (i.indoption[1] & 1)=0
          AND nw.nspname='pg_catalog' AND nk.nspname='pg_catalog'
          AND ow.opcname IN ('int4_ops','int8_ops') AND ok.opcname IN ('int4_ops','int8_ops')
    )''')))


def page(session, wave_id, after, limit=MAX_PAGE, *, ceiling, _wave_ordered=False):
    """Read a bounded page; wave filtering requires a separately checked index.

    Without the opt-in indexed path foreign-wave rows are consumed by
    ``advance``. Either mode includes target-wave rows from any source. The
    caller must capture a finite ceiling and independently fence changes.
    """
    from app.main import ObjectRecord
    initial(wave_id, ceiling)
    if (type(after) is not int or type(ceiling) is not int or not 0 <= after <= ceiling < 2**63
            or type(limit) is not int or not 1 <= limit <= MAX_PAGE):
        raise ValueError('Invalid board reference cursor or budget')
    table = ObjectRecord.__table__
    query = select(table.c.id, table.c.wave_id, table.c.size_bytes,
        *(table.c[name] for name in TIME_FIELDS)).where(table.c.id > after,
        table.c.id <= ceiling)
    if _wave_ordered:
        query = query.where(table.c.wave_id == wave_id)
    return list(session.execute(query.order_by(table.c.id).limit(limit)).mappings())


def admitted_page(connection, source_id, wave_id, after, *, ceiling, limit=100,
                  budget_seconds=2., max_bytes=None, prefer_wave_index=False):
    """Read one original page under the existing Root time/byte admission.

    When requested, use wave filtering only if a compatible full B-tree is
    present; otherwise keep the global-PK walk. Catalog recognition is not a
    guarantee of planner choice or bounded physical I/O. This unit does not
    save a checkpoint or grant a promotion; mutations still need fencing.
    """
    from app.main import Wave
    from app import console_source_completion_originals as originals
    if type(limit) is not int or not 1 <= limit <= originals.MAX_PAGE or type(prefer_wave_index) is not bool:
        raise ValueError('Invalid board reference unit budget')
    original = originals.Originals(connection, source_id, budget_seconds=budget_seconds,
        max_bytes=originals.DEFAULT_BYTES if max_bytes is None else max_bytes)
    with original:
        original._reserve(originals.ROW_BYTES)
        owner = connection.scalar(select(Wave.source_id).where(Wave.id == wave_id))
        if owner != source_id:
            raise originals.OriginalInputUnavailable('ORIGINAL_REFERENCE_SCOPE_CHANGED')
        if prefer_wave_index:
            original._reserve(originals.ROW_BYTES)
        indexed = prefer_wave_index and wave_ordered_index_available(connection)
        original._reserve(limit * originals.ROW_BYTES)
        rows = page(connection, wave_id, after, limit, ceiling=ceiling, _wave_ordered=indexed)
        original.check()
        return rows


def admitted_start(connection, source_id, wave_id, *, budget_seconds=2., max_bytes=None):
    """Capture a finite original-PK frontier under the existing Root budget.

    Capturing a frontier is not a mutation fence: callers must separately
    detect updates, deletes, reparenting and late inserts before comparison.
    """
    from app.main import Wave
    from app import console_source_completion_originals as originals
    original = originals.Originals(connection, source_id, budget_seconds=budget_seconds,
        max_bytes=originals.DEFAULT_BYTES if max_bytes is None else max_bytes)
    with original:
        original._reserve(originals.ROW_BYTES)
        if connection.scalar(select(Wave.source_id).where(Wave.id == wave_id)) != source_id:
            raise originals.OriginalInputUnavailable('ORIGINAL_REFERENCE_SCOPE_CHANGED')
        ceiling = original.frontier('objects')
        original.check()
        return initial(wave_id, ceiling)


def advance(state, rows, limit=MAX_PAGE):
    """Fold one page without reading projections or retaining object bodies."""
    if type(state) is not dict or type(limit) is not int or not 1 <= limit <= MAX_PAGE:
        raise ValueError('Invalid board reference state')
    state = _validated_state(state)
    if state['done'] is not False or len(rows) > limit:
        raise ValueError('Invalid board reference checkpoint')
    result = dict(state)
    for row in rows:
        identity, size = row['id'], row['size_bytes']
        if type(identity) is not int or not result['cursor'] < identity <= result['ceiling']:
            raise ValueError('Invalid board reference page order')
        result['cursor'] = identity
        if row['wave_id'] != state['wave_id']:
            continue
        if type(size) is not int or not 0 <= size < 2**127:
            raise ValueError('Invalid board reference object size')
        result['objects'] += 1
        result['bytes'] += size
        if result['objects'] >= 2**127 or result['bytes'] >= 2**127:
            raise ValueError('Board reference counter overflow')
        times = {key: facts.timestamp(row[key]) for key in TIME_FIELDS}
        result['restored'] += int(times['restored_at'] is not None)
        result['transferred'] += int(times['transferred_at'] is not None)
        for name, value, operation in (
            ('requested', times['restore_requested_at'], min),
            ('first_available', times['restored_at'], min),
            ('last_available', times['restored_at'], max),
            ('transfer_started', times['transfer_started_at'], min),
            ('transfer_completed', times['transferred_at'], max),
            ('pending_expiry', times['restore_expires_at'] if times['transferred_at'] is None else None, min),
        ):
            if value is not None:
                result[name] = operation(result[name], value) if result[name] is not None else value
    result['done'] = len(rows) < limit
    return result


def _validated_state(state):
    if type(state) is not dict or set(state) != set(initial(state.get('wave_id'), state.get('ceiling'))):
        raise ValueError('Invalid board reference checkpoint')
    for name in ('cursor', 'objects', 'bytes', 'restored', 'transferred'):
        if type(state[name]) is not int or not 0 <= state[name] < 2**127:
            raise ValueError('Invalid board reference counter')
    if (type(state['done']) is not bool or state['cursor'] > state['ceiling']
            or max(state['restored'], state['transferred']) > state['objects']
            or state['cursor'] == 0 and state['objects'] != 0):
        raise ValueError('Inconsistent board reference checkpoint')
    value = dict(state)
    for name in STATE_TIMES:
        item = value[name]
        if item is not None:
            try:
                value[name] = facts.timestamp(item)
            except (TypeError, ValueError, OverflowError) as error:
                raise ValueError('Invalid board reference timestamp') from error
            if value[name] is None:
                raise ValueError('Invalid board reference timestamp')
    if ((value['restored'] == 0) != (value['first_available'] is None)
            or (value['restored'] == 0) != (value['last_available'] is None)
            or (value['transferred'] == 0) != (value['transfer_completed'] is None)
            or value['first_available'] is not None and value['first_available'] > value['last_available']):
        raise ValueError('Inconsistent board reference milestones')
    return value


def encode_checkpoint(state, *, generation, execution_id):
    """Encode bounded, generation-bound progress; it is not a consistency proof."""
    if not all(type(value) is str and re.fullmatch(r'[a-f0-9]{32}', value)
               for value in (generation, execution_id)):
        raise ValueError('Invalid board reference identity')
    state = _validated_state(state)
    body = dict(state, **{name: state[name].isoformat() if state[name] else None for name in STATE_TIMES})
    raw = json.dumps(dict(protocol=CHECKPOINT_VERSION, generation=generation,
                          execution_id=execution_id, state=body), sort_keys=True, separators=(',', ':'))
    if len(raw) > MAX_CHECKPOINT:
        raise ValueError('Board reference checkpoint too large')
    return raw


def decode_checkpoint(raw, *, generation, execution_id, wave_id):
    """Reject stale generation, execution, wave, malformed or oversized data."""
    if type(raw) is not str or len(raw) > MAX_CHECKPOINT:
        raise ValueError('Invalid board reference checkpoint size')
    try:
        body = json.loads(raw, object_pairs_hook=_unique_pairs)
        if (type(body) is not dict or set(body) != {'protocol', 'generation', 'execution_id', 'state'}
                or type(body['protocol']) is not int or body['protocol'] != CHECKPOINT_VERSION
                or body['generation'] != generation or body['execution_id'] != execution_id):
            raise ValueError('Board reference generation changed')
        value = _validated_state(body['state'])
        if type(wave_id) is not int or value['wave_id'] != wave_id:
            raise ValueError('Board reference wave changed')
        # Validate both supplied identities using the same rules as encoding.
        encode_checkpoint(value, generation=generation, execution_id=execution_id)
        return value
    except (KeyError, TypeError, json.JSONDecodeError, OverflowError, RecursionError) as error:
        raise ValueError('Invalid board reference checkpoint') from error


def result(state):
    """Return an unfenced fold, never a freshness or promotion certificate."""
    state = _validated_state(state)
    if state.get('done') is not True:
        raise ValueError('Incomplete board reference')
    total = state['objects']
    return dict(total_objects=total, total_bytes=state['bytes'],
        restored_objects=state['restored'], transferred_objects=state['transferred'],
        restore_requested_at=state['requested'], first_available_at=state['first_available'],
        last_available_at=state['last_available'] if total and state['restored'] == total else None,
        transfer_started_at=state['transfer_started'],
        transfer_completed_at=state['transfer_completed'] if total and state['transferred'] == total else None,
        nearest_pending_expiry_at=state['pending_expiry'])
