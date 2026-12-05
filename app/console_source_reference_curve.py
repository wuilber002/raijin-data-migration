"""Independent native-stride curve over captured ORIGINAL journal inputs.

Chronological pages select at most121 small point references. A nonselected
terminal decision compares RAW scalars and complete original strings in paid,
restartable fragment pairs. No producer curve, signature or live history is an
oracle. This private result does not certify a point or enable any reader.
"""
from sqlalchemy import select, tuple_

from app import console_source_completion_originals as originals
from app import console_source_reference_windows as windows
from app import console_source_reference_batches as batches
from app import console_source_reference_idle as idle

VERSION = 1
CONTROL, POINTS = 'original-autoscale-control', 'original-autoscale-point'
ARTIFACTS = (CONTROL, POINTS)
PHASES = ('CURVE_SELECT', 'CURVE_TERMINAL', 'CURVE_TEXTS')
MAX_POINTS = 121
TEXTS = ('host_capacity_reason', 'autoscale_reason')
NUMBERS = ('worker_target', 'observed_lane_mbps', 'observed_per_raiju_mbps',
    'host_capacity_factor', 'marginal_gain_mbps')
FIELDS = {'protocol', 'total', 'stride', 'seen', 'samples', 'cursor_at', 'cursor_id',
    'terminal_added', 'sealed', 'comparison'}


def _comparison(body):
    fields = {'field', 'offset', 'left_bytes', 'right_bytes', 'left_done', 'right_done', 'different'}
    if (not isinstance(body, dict) or set(body) != fields
            or not originals._integer(body['field'], maximum=2)
            or not originals._integer(body['offset'], maximum=2**31-1)
            or body['offset'] % originals.PART_CHARS
            or any(not originals._integer(body[key], maximum=4*body['offset']) for key in ('left_bytes', 'right_bytes'))
            or any(type(body[key]) is not bool for key in ('left_done', 'right_done', 'different'))
            or body['left_done'] and body['right_done']
            or (body['left_done'] or body['right_done']) and (not body['offset'] or not body['different'])
            or any(not body[side+'_done'] and body[side+'_bytes'] < body['offset'] for side in ('left','right'))
            or not body['different'] and body['left_bytes'] != body['right_bytes']
            or body['field'] == 2 and (body['offset'] or body['left_done'] or body['right_done'])):
        raise ValueError('Invalid original curve text checkpoint')
    return dict(body)


def _empty_comparison():
    return dict(field=0, offset=0, left_bytes=0, right_bytes=0,
        left_done=False, right_done=False, different=False)


def _control(body):
    if (not isinstance(body, dict) or set(body) != FIELDS
            or type(body['protocol']) is not int or body['protocol'] != VERSION
            or any(not originals._integer(body[key]) for key in ('total', 'stride', 'seen', 'cursor_id'))
            or not originals._integer(body['samples'], maximum=MAX_POINTS)
            or any(type(body[key]) is not bool for key in ('terminal_added', 'sealed'))
            or body['stride'] != max(1, (body['total']+119)//120) or body['seen'] > body['total']):
        raise ValueError('Invalid original curve checkpoint')
    state = dict(body, comparison=_comparison(body['comparison']))
    regular = (state['seen']-1)//state['stride']+1 if state['seen'] else 0
    at = windows._time(state['cursor_at'])
    if (state['samples'] != regular+int(state['terminal_added'])
            or (state['seen'] == 0) != (at is None)
            or (state['seen'] == 0) != (state['cursor_id'] == 0)
            or state['sealed'] and state['seen'] != state['total']
            or state['terminal_added'] and (not state['sealed'] or not state['total']
                or (state['total']-1)%state['stride'] == 0)
            or state['seen'] < state['total'] and state['comparison'] != _empty_comparison()):
        raise ValueError('Incoherent original curve checkpoint')
    comparison = state['comparison']
    needs_terminal = state['total'] > 0 and (state['total']-1)%state['stride'] != 0
    if (comparison != _empty_comparison() and (state['seen'] != state['total'] or not needs_terminal
                or comparison['field'] == 2 and not state['sealed']
                or state['sealed'] and (comparison['field'] != 2 or comparison['different'] != state['terminal_added']))
            or state['sealed'] and needs_terminal and not state['terminal_added'] and comparison['field'] != 2):
        raise ValueError('Incoherent original curve text proof')
    state['cursor_at'] = windows._stamp(at)
    return state


def _point(body):
    if (not isinstance(body, dict) or set(body) != {'protocol', 'ordinal', 'position', 'batch_id', 'observed_at'}
            or type(body['protocol']) is not int or body['protocol'] != VERSION
            or not originals._integer(body['ordinal'], maximum=MAX_POINTS-1)
            or not originals._integer(body['position'])
            or not originals._integer(body['batch_id'], minimum=1)
            or windows._time(body['observed_at']) is None):
        raise ValueError('Invalid original curve point')
    return dict(body, observed_at=windows._stamp(windows._time(body['observed_at'])))


def validate_artifact(kind, body):
    if kind == CONTROL: return _control(body)
    if kind == POINTS: return _point(body)
    raise ValueError('Unknown original curve artifact')


def _read(reference, connection, current, job):
    body = _control(reference._stored(connection, current, job, CONTROL, [job['source_id']]).get(job['source_id']))
    statistics = batches._read(reference, connection, current, job)
    if (not statistics['sealed'] or statistics['batches'] != body['total']
            or body['seen'] == body['total'] and (body['cursor_at'], body['cursor_id']) != (
                statistics['cursor_at'], statistics['cursor_id'])):
        raise ValueError('Original curve differs from original batch statistics')
    return body


def _write(reference, connection, current, job, body, *, create=False):
    body = _control(body)
    if create:
        reference._store(connection, current, job, CONTROL, job['source_id'], body)
        return
    table = reference.rows
    result = connection.execute(table.update().where(
        *reference._request_key(table, current, job['request_id']), table.c.entity_type == CONTROL,
        table.c.entity_id == job['source_id'], table.c.part_id == -1, table.c.protocol == reference.VERSION,
        table.c.root_generation == current['generation'], table.c.source_id == job['source_id'])
        .values(payload_json=reference._json(body),
            checksum=reference._checksum(current, job, CONTROL, job['source_id'], -1, body)))
    if result.rowcount != 1: raise ValueError('Original curve checkpoint disappeared')


def start(connection, current, job):
    from app import console_source_completion_reference as reference
    statistics = batches._read(reference, connection, current, job)
    if not statistics['sealed']: raise ValueError('Original curve needs sealed batch statistics')
    total = statistics['batches']
    _write(reference, connection, current, job, dict(protocol=VERSION, total=total,
        stride=max(1, (total+119)//120), seen=0, samples=0, cursor_at=None, cursor_id=0,
        terminal_added=False, sealed=False, comparison=_empty_comparison()), create=True)
    reference._save(connection, current, job, phase='CURVE_SELECT', cursor_id=0, kind_index=0)


def _batch(item, identity, source):
    batches._sample(item, identity, source)
    if (item['wave_id'] is not None and not originals._integer(item['wave_id'], minimum=1)
            or any(item[key] is not None and not batches._number(item[key]) for key in NUMBERS[1:])
            or any(item[field+'_bytes'] is not None and not originals._integer(item[field+'_bytes']) for field in TEXTS)):
        raise ValueError('Invalid original curve scalar input')
    return item


def _append(reference, connection, current, job, state, item, position):
    if state['samples'] >= MAX_POINTS: raise ValueError('Original curve exceeds its point bound')
    point = _point(dict(protocol=VERSION, ordinal=state['samples'], position=position,
        batch_id=item['id'], observed_at=item['started_at']))
    reference._store(connection, current, job, POINTS, state['samples']+1, point)
    state['samples'] += 1


def _load_point(reference, connection, current, job, state, ordinal):
    if not originals._integer(ordinal, maximum=state['samples']-1): raise ValueError('Unknown original curve ordinal')
    body = _point(reference._stored(connection, current, job, POINTS, [ordinal+1]).get(ordinal+1))
    position = state['total']-1 if state['terminal_added'] and ordinal == state['samples']-1 else ordinal*state['stride']
    if body['ordinal'] != ordinal or body['position'] != position or position >= state['seen']:
        raise ValueError('Original curve point position changed')
    item = _batch(reference._stored(connection, current, job, batches.KIND, [body['batch_id']]).get(body['batch_id']),
        body['batch_id'], job['source_id'])
    if body['observed_at'] != windows._stamp(windows._time(item['started_at'])):
        raise ValueError('Original curve point timestamp changed')
    return item


def _seal(reference, connection, current, job, state):
    state['sealed'] = True
    _write(reference, connection, current, job, state)
    reference.reference_series.start(connection, current, job)


def _select(reference, connection, current, job, state, limit):
    table = reference.rows
    base = (*reference._request_key(table, current, job['request_id']),
        table.c.entity_type == batches.KIND, table.c.part_id == -1)
    if connection.scalar(select(table.c.entity_id).where(*base, table.c.at.is_(None)).limit(1)) is not None:
        raise ValueError('Original curve timestamp missing')
    query = select(table.c.entity_id).where(*base)
    if state['cursor_at'] is not None:
        query = query.where(tuple_(table.c.at, table.c.entity_id) > (windows._time(state['cursor_at']), state['cursor_id']))
    identities = list(connection.scalars(query.order_by(table.c.at, table.c.entity_id).limit(limit)))
    if state['seen']+len(identities) > state['total']: raise ValueError('Original curve input count increased')
    bodies = reference._stored(connection, current, job, batches.KIND, identities)
    for identity in identities:
        item = _batch(bodies.get(identity), identity, job['source_id'])
        at = windows._time(item['started_at'])
        if state['cursor_at'] is not None and (at, identity) <= (windows._time(state['cursor_at']), state['cursor_id']):
            raise ValueError('Original curve input order changed')
        if state['seen']%state['stride'] == 0:
            _append(reference, connection, current, job, state, item, state['seen'])
        state.update(seen=state['seen']+1, cursor_at=at.isoformat(), cursor_id=identity)
    done = len(identities) < limit
    if done and state['seen'] != state['total']: raise ValueError('Original curve input count decreased')
    _write(reference, connection, current, job, state)
    # Check the terminal cursor against the independent telemetry fold BEFORE
    # sealing, including an exact-full-page continuation followed by paid EOF.
    if done:
        _read(reference, connection, current, job)
        if not state['total'] or (state['total']-1)%state['stride'] == 0:
            _seal(reference, connection, current, job, state)
        else: reference._save(connection, current, job, phase='CURVE_TERMINAL')
    return max(1, len(identities))


def _terminal_inputs(reference, connection, current, job, state):
    left = _load_point(reference, connection, current, job, state, state['samples']-1)
    right = _batch(reference._stored(connection, current, job, batches.KIND,
        [state['cursor_id']]).get(state['cursor_id']), state['cursor_id'], job['source_id'])
    return left, right


def _scalars(item):
    return (windows._time(item['started_at']), *(item[key] for key in NUMBERS))


def _terminal(reference, connection, current, job, state):
    left, right = _terminal_inputs(reference, connection, current, job, state)
    if _scalars(left) != _scalars(right):
        _append(reference, connection, current, job, state, right, state['total']-1)
        state['terminal_added'] = True
        _seal(reference, connection, current, job, state)
    else: reference._save(connection, current, job, phase='CURVE_TEXTS')
    return 1


def _text_side(reference, connection, current, job, batch, field, checkpoint, side):
    if checkpoint[side+'_done']: return None, True
    raw, following = idle._part(reference.captured_text(connection, current, job,
        batch['id'], field, checkpoint['offset']), batch, job['source_id'], field, checkpoint['offset'])
    declared = batch[field+'_bytes']
    if (raw is None) != (declared is None): raise ValueError('Original curve text NULL metadata changed')
    checkpoint[side+'_bytes'] += len(raw.encode('utf-8')) if raw is not None else 0
    if following is None:
        if declared is not None and checkpoint[side+'_bytes'] != declared:
            raise ValueError('Original curve text tail missing')
    elif checkpoint[side+'_bytes'] >= declared:
        raise ValueError('Original curve text continuation invalid')
    return raw, following is None


def _texts(reference, connection, current, job, state):
    checkpoint = state['comparison']
    if checkpoint['field'] >= 2: raise ValueError('Original curve text comparison already completed')
    left, right = _terminal_inputs(reference, connection, current, job, state)
    field = TEXTS[checkpoint['field']]
    a, a_done = _text_side(reference, connection, current, job, left, field, checkpoint, 'left')
    b, b_done = _text_side(reference, connection, current, job, right, field, checkpoint, 'right')
    checkpoint['different'] = checkpoint['different'] or a != b or a_done != b_done
    if a_done and b_done:
        checkpoint.update(field=checkpoint['field']+1, offset=0, left_bytes=0, right_bytes=0,
            left_done=False, right_done=False)
    else:
        checkpoint.update(offset=checkpoint['offset']+originals.PART_CHARS, left_done=a_done, right_done=b_done)
    if checkpoint['field'] == 2:
        if checkpoint['different']:
            _append(reference, connection, current, job, state, right, state['total']-1)
            state['terminal_added'] = True
        _seal(reference, connection, current, job, state)
    else: _write(reference, connection, current, job, state)
    return 1


def advance(connection, current, job, limit):
    from app import console_source_completion_reference as reference
    state = _read(reference, connection, current, job)
    if state['sealed']: raise ValueError('Original curve is already sealed')
    if job['phase'] == 'CURVE_SELECT':
        if state['comparison'] != _empty_comparison(): raise ValueError('Original curve selection has text progress')
        return _select(reference, connection, current, job, state, limit)
    if state['seen'] != state['total'] or not state['total'] or (state['total']-1)%state['stride'] == 0:
        raise ValueError('Original curve terminal comparison is incoherent')
    if job['phase'] == 'CURVE_TERMINAL':
        if state['comparison'] != _empty_comparison(): raise ValueError('Original curve terminal already has text progress')
        return _terminal(reference, connection, current, job, state)
    if job['phase'] == 'CURVE_TEXTS': return _texts(reference, connection, current, job, state)
    raise ValueError('Unknown original curve continuation')


def page(connection, current, job, *, after=-1, limit=100):
    """Private bounded numeric points + original text IDs, not a public reader."""
    from app import console_source_completion_reference as reference
    if not originals._integer(after, minimum=-1, maximum=MAX_POINTS-1) or not originals._integer(limit, minimum=1, maximum=100):
        raise ValueError('Invalid original curve page')
    state = _read(reference, connection, current, job)
    if not state['sealed']: raise ValueError('Original curve is incomplete')
    points = []
    for ordinal in range(after+1, min(state['samples'], after+1+limit)):
        item = _load_point(reference, connection, current, job, state, ordinal)
        points.append(dict(ordinal=ordinal, batch_id=item['id'], at=windows._time(item['started_at']),
            workers=int(item['worker_target'] or 0), lane_mbps=round(float(item['observed_lane_mbps'] or 0), 2),
            per_raiju_mbps=round(float(item['observed_per_raiju_mbps'] or 0), 2),
            host_capacity_factor=round(float(item['host_capacity_factor'] or 1), 2),
            marginal_gain_mbps=round(float(item['marginal_gain_mbps'] or 0), 2)))
    following = after+len(points) if after+len(points)+1 < state['samples'] else None
    return dict(items=points, next_after=following)
