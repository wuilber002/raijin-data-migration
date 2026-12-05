"""Independent, paid interval reference over captured ORIGINAL journal rows.

No producer window kernel, Root ledger, domain ORM query or public serializer
is used here. This is a comparison input, NOT a reader approval. Its capture
still needs the operational-change fence before it can certify a snapshot.
"""
from datetime import datetime, timedelta, timezone
import math

from sqlalchemy import select, tuple_

VERSION = 1
KINDS = ('restore_expected', 'restore_actual', 'transfer_actual')
INTERVALS = tuple('original-window/'+kind for kind in KINDS)
FOLDS = tuple('original-window-fold/'+kind for kind in KINDS)
GAPS = 'original-transfer-gap'
ARTIFACTS = (*INTERVALS, *FOLDS, GAPS)
PHASES = ('WAVE_WINDOWS', 'LANE_WINDOWS', 'FOLD_WINDOWS')
MAX_SECONDS = 400_000_000_000
STATE_FIELDS = {'protocol', 'cursor_at', 'cursor_id', 'first_at', 'last_at',
    'open_start', 'open_end', 'active_seconds', 'idle_seconds', 'closed_windows',
    'accepted', 'sealed'}


def _time(value):
    if value is None: return None
    if isinstance(value, str) and len(value) <= 48:
        value = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if not isinstance(value, datetime): raise ValueError('Invalid original-window timestamp')
    return value.replace(tzinfo=value.tzinfo or timezone.utc).astimezone(timezone.utc)


def _stamp(value): return value.isoformat() if value is not None else None


def _empty():
    return dict(protocol=VERSION, cursor_at=None, cursor_id=0, first_at=None,
        last_at=None, open_start=None, open_end=None, active_seconds=0.,
        idle_seconds=0., closed_windows=0, accepted=0, sealed=False)


def _state(body):
    from app import console_source_completion_originals as original
    if (not isinstance(body, dict) or set(body) != STATE_FIELDS
            or type(body['protocol']) is not int or body['protocol'] != VERSION
            or type(body['sealed']) is not bool
            or any(not original._integer(body[key]) for key in ('cursor_id', 'closed_windows', 'accepted'))
            or any(type(body[key]) not in (int, float) or not math.isfinite(body[key])
                or not 0 <= body[key] <= MAX_SECONDS for key in ('active_seconds', 'idle_seconds'))):
        raise ValueError('Invalid independent original-window checkpoint')
    value = dict(body)
    dates = {key: _time(body[key]) for key in ('cursor_at', 'first_at', 'last_at', 'open_start', 'open_end')}
    first, last, start, end, cursor = (dates[key] for key in ('first_at', 'last_at', 'open_start', 'open_end', 'cursor_at'))
    if value['accepted'] == 0:
        if any(dates.values()) or any(value[key] for key in ('cursor_id', 'closed_windows', 'active_seconds', 'idle_seconds')):
            raise ValueError('Nonempty original-window checkpoint without input')
    elif (first is None or last is None or cursor is None or not first <= cursor < last
            or value['cursor_id'] < 1 or value['closed_windows']+int(not value['sealed']) > value['accepted']
            or value['sealed'] and (start is not None or end is not None or value['closed_windows'] < 1)
            or not value['sealed'] and (start is None or end is None or not first <= start <= cursor < end or end != last)):
        raise ValueError('Incoherent original-window checkpoint')
    if ((value['closed_windows'] == 0) != (value['active_seconds'] == 0)
            or value['closed_windows'] + int(not value['sealed'] and value['accepted'] > 0) <= 1
            and value['idle_seconds'] != 0):
        raise ValueError('Incoherent original-window duration')
    value.update({key: _stamp(date) for key, date in dates.items()})
    return value


def _interval(body):
    if not isinstance(body, dict) or set(body) != {'started_at', 'completed_at'}:
        raise ValueError('Invalid independent original interval')
    start, end = _time(body['started_at']), _time(body['completed_at'])
    if start is None or end is None or end <= start: raise ValueError('Non-positive original interval')
    return start, end


def validate_artifact(kind, body):
    """Unknown nested protocols/contracts must survive old-request cleanup."""
    if kind in FOLDS: return _state(body)
    if kind in INTERVALS or kind == GAPS: return _interval(body)
    raise ValueError('Unknown independent original-window artifact')


def _append(reference, connection, current, job, kind, identity, start, end):
    start, end = _time(start), _time(end)
    if start is not None and end is not None and end > start:
        reference._store(connection, current, job, kind, identity,
            dict(started_at=start.isoformat(), completed_at=end.isoformat()))


def _write_state(reference, connection, current, job, kind, body, *, create=False):
    body = _state(body)
    if create:
        reference._store(connection, current, job, kind, job['source_id'], body)
    else:
        table = reference.rows
        result = connection.execute(table.update().where(
            *reference._request_key(table, current, job['request_id']), table.c.entity_type == kind,
            table.c.entity_id == job['source_id'], table.c.part_id == -1,
            table.c.protocol == reference.VERSION, table.c.root_generation == current['generation'],
            table.c.source_id == job['source_id']).values(payload_json=reference._json(body),
                checksum=reference._checksum(current, job, kind, job['source_id'], -1, body)))
        if result.rowcount != 1: raise ValueError('Original-window checkpoint disappeared')


def _wave_inputs(reference, connection, current, job, limit):
    records = reference._page_stored(connection, current, job, 'waves', limit)
    owned = [record for record in records if record['body'] and record['body']['source_id'] == job['source_id']]
    folds = reference._stored(connection, current, job, 'wave-objects', [record['entity_id'] for record in owned])
    for record in owned:
        wave, identity = record['body'], record['entity_id']
        fold = folds.get(identity) or {}
        requested, available = _time(fold.get('requested_at')), _time(fold.get('available_at'))
        planned = _time(wave['planned_restore_at']) or requested
        if planned is not None:
            seconds = wave['predicted_restore_complete_seconds'] or (
                48*3600 if str(wave['restore_tier'] or 'STANDARD').upper() == 'BULK' else 12*3600)
            _append(reference, connection, current, job, INTERVALS[0], identity,
                planned, planned+timedelta(seconds=seconds))
        _append(reference, connection, current, job, INTERVALS[1], identity, requested, available)
    done = len(records) < limit
    reference._save(connection, current, job, phase='LANE_WINDOWS' if done else job['phase'],
        cursor_id=0 if done else records[-1]['entity_id'])
    return max(1, len(records))


def _lane_inputs(reference, connection, current, job, limit):
    records = reference._page_stored(connection, current, job, 'transfer_lane_segments', limit)
    owned = [record for record in records if record['body'] and record['body']['source_id'] == job['source_id']]
    queues = reference._stored(connection, current, job, 'transfer_queue_items', list({
        record['body']['queue_item_id'] for record in owned if record['body']['queue_item_id'] is not None}))
    waves = reference._stored(connection, current, job, 'waves', list({
        record['body']['wave_id'] for record in owned if record['body']['wave_id'] is not None}))
    objects = reference._stored(connection, current, job, 'objects', list({
        queue['object_id'] for queue in queues.values() if queue and queue['object_id'] is not None}))
    for record in owned:
        segment = record['body']
        queue, wave = queues.get(segment['queue_item_id']), waves.get(segment['wave_id'])
        # Match the native inner queue/wave joins, and the optional object join.
        if queue is None or wave is None: continue
        start, end = _time(segment['started_at']), _time(segment['completed_at'])
        if start is not None and (end is None or end <= start):
            elapsed = float((objects.get(queue['object_id']) or {}).get('transfer_elapsed_seconds') or 0)
            end = start+timedelta(seconds=elapsed) if elapsed > 0 else _time(wave['transfer_observed_completed_at'])
        _append(reference, connection, current, job, INTERVALS[2], record['entity_id'], start, end)
    done = len(records) < limit
    if done:
        for kind in FOLDS: _write_state(reference, connection, current, job, kind, _empty(), create=True)
    reference._save(connection, current, job, phase='FOLD_WINDOWS' if done else job['phase'],
        cursor_id=0 if done else records[-1]['entity_id'], kind_index=0)
    return max(1, len(records))


def _fold(reference, connection, current, job, limit):
    index = job['kind_index']
    if index >= len(KINDS): raise ValueError('Invalid original-window continuation')
    state_kind, interval_kind = FOLDS[index], INTERVALS[index]
    found = reference._stored(connection, current, job, state_kind, [job['source_id']])
    value = _state(found.get(job['source_id']))
    if value['sealed']: raise ValueError('Original-window fold already sealed')
    table = reference.rows
    query = select(table.c.entity_id).where(*reference._request_key(table, current, job['request_id']),
        table.c.entity_type == interval_kind, table.c.part_id == -1)
    if value['cursor_at'] is not None:
        query = query.where(tuple_(table.c.at, table.c.entity_id) > (_time(value['cursor_at']), value['cursor_id']))
    identities = list(connection.scalars(query.order_by(table.c.at, table.c.entity_id).limit(limit)))
    intervals = reference._stored(connection, current, job, interval_kind, identities)
    for identity in identities:
        start, end = _interval(intervals[identity])
        if value['cursor_at'] is not None and (start, identity) <= (_time(value['cursor_at']), value['cursor_id']):
            raise ValueError('Original-window order changed')
        open_start, open_end = _time(value['open_start']), _time(value['open_end'])
        if open_start is None:
            value['first_at'] = start.isoformat()
            open_start, open_end = start, end
        elif start > open_end:
            value['active_seconds'] += (open_end-open_start).total_seconds()
            value['closed_windows'] += 1
            value['idle_seconds'] += (start-open_end).total_seconds()
            if index == 2:
                _append(reference, connection, current, job, GAPS, value['closed_windows'], open_end, start)
            open_start, open_end = start, end
        else:
            open_end = max(open_end, end)
        value.update(cursor_at=start.isoformat(), cursor_id=identity, open_start=open_start.isoformat(),
            open_end=open_end.isoformat(), last_at=open_end.isoformat(), accepted=value['accepted']+1)
    done = len(identities) < limit
    if done:
        if value['open_start'] is not None:
            value['active_seconds'] += (_time(value['open_end'])-_time(value['open_start'])).total_seconds()
            value['closed_windows'] += 1
        value.update(sealed=True, open_start=None, open_end=None)
    _write_state(reference, connection, current, job, state_kind, value)
    following = index+int(done)
    reference._save(connection, current, job, kind_index=0 if following == 3 else following,
        phase='TEXTS' if following == 3 else 'FOLD_WINDOWS', cursor_id=0)
    return max(1, len(identities))


def advance(connection, current, job, limit):
    from app import console_source_completion_reference as reference
    if job['phase'] == 'WAVE_WINDOWS': return _wave_inputs(reference, connection, current, job, limit)
    if job['phase'] == 'LANE_WINDOWS': return _lane_inputs(reference, connection, current, job, limit)
    if job['phase'] == 'FOLD_WINDOWS': return _fold(reference, connection, current, job, limit)
    raise ValueError('Invalid original-window phase')


def captured(connection, current, job):
    """Three fixed-size journal reads; never a fallback to live originals."""
    from app import console_source_completion_reference as reference
    result = {}
    for name, kind in zip(KINDS, FOLDS):
        found = reference._stored(connection, current, job, kind, [job['source_id']])
        value = _state(found.get(job['source_id']))
        if not value['sealed']: raise ValueError('Independent original windows are incomplete')
        result[name] = dict(started_at=value['first_at'], completed_at=value['last_at'],
            active_seconds=int(value['active_seconds']), idle_seconds=int(value['idle_seconds']),
            windows=value['closed_windows'], intervals=value['accepted'])
    return result
