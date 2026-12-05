"""Paid independent idle reference over the ORIGINAL journal, never a gate.

Own queues + all linked segments build a chronological prefix maximum. Each
gap then uses two bounded indexed probes, not a queue scan. Decision keywords
are streamed from complete original text parts in native concatenation order.
No producer classification helper, live domain query, or full Text is used.
"""
from sqlalchemy import select, tuple_

from app import console_source_completion_originals as originals
from app import console_source_reference_windows as windows

VERSION = 1
CONTROL, QUEUES, REASONS = 'original-idle-control', 'original-idle-queue', 'original-idle-reason'
ARTIFACTS = (CONTROL, QUEUES, REASONS)
PHASES = ('IDLE_QUEUES', 'IDLE_LINKS', 'IDLE_PREFIX', 'IDLE_REASONS', 'IDLE_GAPS')
FIELDS = ('autoscale_reason', 'host_capacity_reason', 'reason')
CATEGORIES = ('initial_restore_wait_seconds', 'awaiting_restore_seconds', 'dispatch_or_lease_seconds',
    'worker_unavailable_seconds', 'throttle_retry_seconds', 'capacity_limited_seconds', 'unknown_seconds')


def _protocol(body, fields):
    if (not isinstance(body, dict) or set(body) != set(fields)
            or type(body['protocol']) is not int or body['protocol'] != VERSION):
        raise ValueError('Invalid independent original idle contract')
    return dict(body)


def _control(body):
    value = _protocol(body, ('protocol', 'cursor_at', 'cursor_id', 'max_started_at', 'first_available_at',
        'prefix_done', 'reasons_done', 'sealed', 'totals'))
    if (not originals._integer(value['cursor_id'])
            or any(type(value[key]) is not bool for key in ('prefix_done', 'reasons_done', 'sealed'))
            or value['reasons_done'] and not value['prefix_done']
            or value['sealed'] and not value['reasons_done']
            or not isinstance(value['totals'], dict) or set(value['totals']) != set(CATEGORIES)
            or any(not originals._integer(number, maximum=windows.MAX_SECONDS) for number in value['totals'].values())
            or sum(number for key, number in value['totals'].items() if key != 'initial_restore_wait_seconds') > windows.MAX_SECONDS):
        raise ValueError('Invalid independent idle checkpoint')
    dates = {key: windows._time(value[key]) for key in ('cursor_at', 'max_started_at', 'first_available_at')}
    if (dates['cursor_at'] is None and (value['cursor_id'] or any(dates.values()))
            or dates['cursor_at'] is not None and (not value['cursor_id']
                or dates['first_available_at'] is None or dates['first_available_at'] > dates['cursor_at'])):
        raise ValueError('Incoherent independent idle prefix')
    value.update({key: windows._stamp(date) for key, date in dates.items()})
    value['totals'] = dict(value['totals'])
    return value


def _queue(body):
    value = _protocol(body, ('protocol', 'observed_at', 'max_started_at', 'prefix_max_at', 'prefix_ready'))
    if type(value['prefix_ready']) is not bool: raise ValueError('Invalid independent queue prefix')
    dates = {key: windows._time(value[key]) for key in ('observed_at', 'max_started_at', 'prefix_max_at')}
    if (dates['observed_at'] is None or not value['prefix_ready'] and dates['prefix_max_at'] is not None
            or value['prefix_ready'] and dates['max_started_at'] is not None
            and (dates['prefix_max_at'] is None or dates['prefix_max_at'] < dates['max_started_at'])):
        raise ValueError('Incoherent independent queue prefix')
    value.update({key: windows._stamp(date) for key, date in dates.items()})
    return value


def _reason(body):
    value = _protocol(body, ('protocol', 'field', 'offset', 'field_bytes', 'tail',
        'has_text', 'throttle', 'capacity', 'complete'))
    if (not originals._integer(value['field'], maximum=3)
            or not originals._integer(value['offset'], maximum=2**31-1)
            or not originals._integer(value['field_bytes'])
            or not isinstance(value['tail'], str) or len(value['tail']) > 12
            or any(type(value[key]) is not bool for key in ('has_text', 'throttle', 'capacity', 'complete'))
            or value['complete'] != (value['field'] == 3)
            or value['complete'] and (value['offset'] or value['field_bytes'])
            or bool(value['offset']) != bool(value['field_bytes'])
            or value['offset'] % originals.PART_CHARS
            or not value['offset'] <= value['field_bytes'] <= 4*value['offset']
            or not value['has_text'] and (value['tail'] or value['throttle'] or value['capacity'])):
        raise ValueError('Invalid independent decision checkpoint')
    return value


def validate_artifact(kind, body):
    if kind == CONTROL: return _control(body)
    if kind == QUEUES: return _queue(body)
    if kind == REASONS: return _reason(body)
    raise ValueError('Unknown independent idle artifact')


def _read(reference, connection, current, job, kind, identity):
    body = reference._stored(connection, current, job, kind, [identity]).get(identity)
    return validate_artifact(kind, body)


def _write(reference, connection, current, job, kind, identity, body, *, create=False):
    body = validate_artifact(kind, body)
    if create: reference._store(connection, current, job, kind, identity, body)
    else:
        table = reference.rows
        result = connection.execute(table.update().where(
            *reference._request_key(table, current, job['request_id']), table.c.entity_type == kind,
            table.c.entity_id == identity, table.c.part_id == -1, table.c.protocol == reference.VERSION,
            table.c.root_generation == current['generation'], table.c.source_id == job['source_id'])
            .values(payload_json=reference._json(body),
                checksum=reference._checksum(current, job, kind, identity, -1, body)))
        if result.rowcount != 1: raise ValueError('Independent idle checkpoint disappeared')


def start(connection, current, job):
    from app import console_source_completion_reference as reference
    geometry = reference.captured_windows(connection, current, job)
    empty = geometry['transfer_actual']['windows'] == 0
    body = dict(protocol=VERSION, cursor_at=None, cursor_id=0, max_started_at=None, first_available_at=None,
        prefix_done=empty, reasons_done=empty, sealed=empty, totals=dict.fromkeys(CATEGORIES, 0))
    _write(reference, connection, current, job, CONTROL, job['source_id'], body, create=True)
    reference._save(connection, current, job, phase='DONE' if empty else 'IDLE_QUEUES',
        state='INPUTS_CAPTURED' if empty else 'WORKING', cursor_id=0, kind_index=0, text_field=0, text_offset=0)


def _queues(reference, connection, current, job, limit):
    records = reference._page_stored(connection, current, job, 'transfer_queue_items', limit)
    for record in records:
        item = record['body']
        if item and item['source_id'] == job['source_id'] and item['available_at'] is not None:
            _write(reference, connection, current, job, QUEUES, record['entity_id'],
                dict(protocol=VERSION, observed_at=windows._stamp(windows._time(item['available_at'])),
                    max_started_at=None, prefix_max_at=None, prefix_ready=False), create=True)
    done = len(records) < limit
    reference._save(connection, current, job, phase='IDLE_LINKS' if done else job['phase'],
        cursor_id=0 if done else records[-1]['entity_id'])
    return max(1, len(records))


def _links(reference, connection, current, job, limit):
    records = reference._page_stored(connection, current, job, 'transfer_lane_segments', limit)
    identities = list({record['body']['queue_item_id'] for record in records
        if record['body'] and record['body']['queue_item_id'] is not None})
    queues = reference._stored(connection, current, job, 'transfer_queue_items', identities)
    eligible = {identity for identity, body in queues.items() if body
        and body['source_id'] == job['source_id'] and body['available_at'] is not None}
    links = reference._stored(connection, current, job, QUEUES, list(eligible))
    for identity in eligible:
        links[identity] = _queue(links.get(identity))  # absence is not a zero/max fallback
    touched = set()
    for record in records:
        segment = record['body']
        if not segment or segment['queue_item_id'] not in eligible: continue
        identity, start = segment['queue_item_id'], windows._time(segment['started_at'])
        if start is not None:
            previous = windows._time(links[identity]['max_started_at'])
            if previous is None or start > previous:
                links[identity]['max_started_at'] = start.isoformat(); touched.add(identity)
    for identity in touched: _write(reference, connection, current, job, QUEUES, identity, links[identity])
    done = len(records) < limit
    reference._save(connection, current, job, phase='IDLE_PREFIX' if done else job['phase'],
        cursor_id=0 if done else records[-1]['entity_id'])
    return max(1, len(records))


def _prefix(reference, connection, current, job, limit):
    state = _read(reference, connection, current, job, CONTROL, job['source_id'])
    if state['prefix_done']: raise ValueError('Independent idle prefix already completed')
    table = reference.rows
    query = select(table.c.entity_id).where(*reference._request_key(table, current, job['request_id']),
        table.c.entity_type == QUEUES, table.c.part_id == -1)
    if state['cursor_at'] is not None:
        query = query.where(tuple_(table.c.at, table.c.entity_id) > (windows._time(state['cursor_at']), state['cursor_id']))
    identities = list(connection.scalars(query.order_by(table.c.at, table.c.entity_id).limit(limit)))
    bodies = reference._stored(connection, current, job, QUEUES, identities)
    maximum = windows._time(state['max_started_at'])
    for identity in identities:
        body = _queue(bodies[identity])
        if body['prefix_ready']: raise ValueError('Independent queue prefix replayed')
        start = windows._time(body['max_started_at'])
        if start is not None and (maximum is None or start > maximum): maximum = start
        if state['first_available_at'] is None: state['first_available_at'] = body['observed_at']
        body.update(prefix_ready=True, prefix_max_at=windows._stamp(maximum))
        _write(reference, connection, current, job, QUEUES, identity, body)
        state.update(cursor_at=body['observed_at'], cursor_id=identity, max_started_at=windows._stamp(maximum))
    done = len(identities) < limit
    if done:
        state['prefix_done'] = True
        first = reference.captured_windows(connection, current, job)['transfer_actual']['started_at']
        available = windows._time(state['first_available_at'])
        if available is not None and first is not None:
            state['totals']['initial_restore_wait_seconds'] = max(0, int((windows._time(first)-available).total_seconds()))
    _write(reference, connection, current, job, CONTROL, job['source_id'], state)
    reference._save(connection, current, job, phase='IDLE_REASONS' if done else 'IDLE_PREFIX', cursor_id=0, kind_index=0)
    return max(1, len(identities))


def _part(part, batch, source, field, offset):
    if (not isinstance(part, dict) or set(part) != {'batch_id', 'source_id', 'wave_id', 'field', 'offset', 'body', 'next_offset'}
            or not originals._integer(part['batch_id'], minimum=1) or not originals._integer(part['source_id'], minimum=1)
            or part['wave_id'] is not None and not originals._integer(part['wave_id'], minimum=1)
            or part['batch_id'] != batch['id'] or part['source_id'] != source or part['wave_id'] != batch['wave_id']
            or part['field'] != field or type(part['offset']) is not int or part['offset'] != offset
            or part['body'] is not None and (not isinstance(part['body'], str) or len(part['body']) > originals.PART_CHARS)
            or offset and not part['body']
            or part['next_offset'] is not None and (type(part['next_offset']) is not int
                or part['next_offset'] != offset+originals.PART_CHARS or not isinstance(part['body'], str)
                or len(part['body']) != originals.PART_CHARS)):
        raise ValueError('Invalid captured original decision part')
    return part['body'], part['next_offset']


def _reasons(reference, connection, current, job):
    table = reference.rows
    identity = connection.scalar(select(table.c.entity_id).where(
        *reference._request_key(table, current, job['request_id']), table.c.entity_type == 'transfer_dispatch_batches',
        table.c.part_id == -1, table.c.entity_id > job['cursor_id']).order_by(table.c.entity_id).limit(1))
    if identity is None:
        state = _read(reference, connection, current, job, CONTROL, job['source_id'])
        state['reasons_done'] = True
        _write(reference, connection, current, job, CONTROL, job['source_id'], state)
        reference._save(connection, current, job, phase='IDLE_GAPS', cursor_id=0, kind_index=0)
        return 1
    batch = reference._stored(connection, current, job, 'transfer_dispatch_batches', [identity])[identity]
    if not batch or batch['source_id'] != job['source_id']: raise ValueError('Independent decision owner changed')
    if job['kind_index'] not in {0, 1}: raise ValueError('Invalid independent decision continuation')
    create = job['kind_index'] == 0
    state = (dict(protocol=VERSION, field=0, offset=0, field_bytes=0, tail='', has_text=False,
        throttle=False, capacity=False, complete=False) if create else _read(reference, connection, current, job, REASONS, identity))
    if state['complete']: raise ValueError('Independent decision already completed')
    field, offset = FIELDS[state['field']], state['offset']
    raw, following = _part(reference.captured_text(connection, current, job, identity, field, offset),
        batch, job['source_id'], field, offset)
    declared = batch[field+'_bytes']
    if (declared is not None and not originals._integer(declared)
            or (raw is None) != (declared is None)):
        raise ValueError('Original decision byte metadata changed')
    state['field_bytes'] += len(raw.encode('utf-8')) if raw is not None else 0
    if raw:
        combined = state['tail']+(' ' if offset == 0 and state['has_text'] else '')+raw.lower()
        state.update(throttle=state['throttle'] or 'throttl' in combined or 'retry' in combined,
            capacity=state['capacity'] or 'marginal gain' in combined, tail=combined[-12:], has_text=True)
    if following is None:
        if declared is not None and state['field_bytes'] != declared: raise ValueError('Original decision tail missing')
        state.update(field=state['field']+1, offset=0, field_bytes=0)
    else:
        if state['field_bytes'] >= declared: raise ValueError('Original decision continuation invalid')
        state['offset'] = following
    state['complete'] = state['field'] == 3
    _write(reference, connection, current, job, REASONS, identity, state, create=create)
    reference._save(connection, current, job, cursor_id=identity if state['complete'] else job['cursor_id'],
        kind_index=0 if state['complete'] else 1)
    return 1


def _latest_queue(reference, connection, current, job, left):
    table = reference.rows
    identity = connection.scalar(select(table.c.entity_id).where(
        *reference._request_key(table, current, job['request_id']), table.c.entity_type == QUEUES,
        table.c.part_id == -1, table.c.at <= left).order_by(table.c.at.desc(), table.c.entity_id.desc()).limit(1))
    if identity is None: return None
    body = _read(reference, connection, current, job, QUEUES, identity)
    if not body['prefix_ready']: raise ValueError('Independent pending prefix incomplete')
    return windows._time(body['prefix_max_at'])


def _category(reference, connection, current, job, left, right):
    maximum = _latest_queue(reference, connection, current, job, left)
    if maximum is None or maximum < right: return 'awaiting_restore_seconds'
    table = reference.rows
    identity = connection.scalar(select(table.c.entity_id).where(
        *reference._request_key(table, current, job['request_id']), table.c.entity_type == 'transfer_dispatch_batches',
        table.c.part_id == -1, table.c.at >= right).order_by(table.c.at, table.c.entity_id).limit(1))
    if identity is None: return 'dispatch_or_lease_seconds'
    batch = reference._stored(connection, current, job, 'transfer_dispatch_batches', [identity])[identity]
    if not batch or batch['source_id'] != job['source_id']: raise ValueError('Independent gap batch missing/foreign')
    reasons = _read(reference, connection, current, job, REASONS, identity)
    if not reasons['complete']: raise ValueError('Independent gap reasons incomplete')
    if int(batch['worker_target'] or 0) <= 0: return 'worker_unavailable_seconds'
    if reasons['throttle']: return 'throttle_retry_seconds'
    if float(batch['host_capacity_factor'] or 1) < 1 or reasons['capacity']: return 'capacity_limited_seconds'
    return 'dispatch_or_lease_seconds'


def _gaps(reference, connection, current, job, limit):
    state = _read(reference, connection, current, job, CONTROL, job['source_id'])
    if not state['prefix_done'] or not state['reasons_done'] or state['sealed']:
        raise ValueError('Independent idle inputs incomplete')
    records = reference._page_stored(connection, current, job, windows.GAPS, limit)
    for record in records:
        left, right = windows._interval(record['body'])
        seconds = int((right-left).total_seconds())  # native classification truncates EACH gap
        if seconds: state['totals'][_category(reference, connection, current, job, left, right)] += seconds
    done = len(records) < limit
    state['sealed'] = done
    _write(reference, connection, current, job, CONTROL, job['source_id'], state)
    reference._save(connection, current, job, phase='DONE' if done else 'IDLE_GAPS',
        state='INPUTS_CAPTURED' if done else 'WORKING', cursor_id=0 if done else records[-1]['entity_id'])
    return max(1, len(records))


def advance(connection, current, job, limit):
    from app import console_source_completion_reference as reference
    if job['phase'] == 'IDLE_QUEUES': return _queues(reference, connection, current, job, limit)
    if job['phase'] == 'IDLE_LINKS': return _links(reference, connection, current, job, limit)
    if job['phase'] == 'IDLE_PREFIX': return _prefix(reference, connection, current, job, limit)
    if job['phase'] == 'IDLE_REASONS': return _reasons(reference, connection, current, job)
    if job['phase'] == 'IDLE_GAPS': return _gaps(reference, connection, current, job, limit)
    raise ValueError('Unknown independent idle phase')


def captured(connection, current, job):
    from app import console_source_completion_reference as reference
    value = _read(reference, connection, current, job, CONTROL, job['source_id'])
    if not value['sealed']: raise ValueError('Independent original idle is incomplete')
    return dict(value['totals'])
