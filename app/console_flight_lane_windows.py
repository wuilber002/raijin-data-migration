"""Bounded observed flight-board lane composition over ONE frozen input point.

This is not the source-completion union: the board retains instantaneous and
open events, terminal-wave/CONTROL precedence, positive-queue deduplication,
wave membership, bytes and expiry. A Root owner must freeze dependencies and
commit its input cursor, emitted windows and checkpoint together. Nothing here
reads a database, claims EOF, activates a reader or publishes partial results.
"""
from datetime import timedelta

from app import console_completion_inputs as inputs, console_completion_windows as times

VERSION = 1
MAX_PAGE = 100
MAX_WAVES = 500  # Existing board's explicit selected-wave boundary.
MAX_VALUE = 2**127-1
INTERVAL = frozenset(('source_id', 'start_at', 'end_at', 'wave_ids',
    'bytes_transferred', 'object_count', 'nearest_expiry_at', 'segment_count'))
CHECKPOINT = frozenset(('protocol', 'last_key', 'current', 'segments', 'sealed'))


def _id(value):
    if type(value) is not int or not 0 < value < 2**63:
        raise ValueError('Invalid board lane identity')
    return value


def _count(value, *, minimum=0):
    if type(value) is not int or not minimum <= value <= MAX_VALUE:
        raise ValueError('Invalid board lane counter')
    return value


def _stamp(value, *, required=False):
    value = times._time(value)
    if required and value is None:
        raise ValueError('Missing board lane timestamp')
    return value.isoformat() if value is not None else None


def _page(value):
    if type(value) not in (list, tuple) or len(value) > MAX_PAGE:
        raise ValueError('Board lane page exceeds its budget')


def _first(value):
    if type(value) not in (list, tuple) or len(value) != 2:
        raise ValueError('Invalid first joined board segment')
    return times._time(_stamp(value[0], required=True)), _id(value[1])


def _waves(waves):
    if type(waves) is not dict or len(waves) > MAX_WAVES:
        raise ValueError('Invalid board lane cohort')
    result, first_ids = {}, set()
    for identity, value in waves.items():
        _id(identity)
        if type(value) is not dict or set(value) != {'source_id', 'transfer_completed_at', 'first_segment'}:
            raise ValueError('Invalid board lane wave context')
        result[identity] = dict(source_id=_id(value['source_id']),
            transfer_completed_at=times._time(_stamp(value['transfer_completed_at'])),
            first_segment=_first(value['first_segment']) if value['first_segment'] is not None else None)
        if value['first_segment'] is not None:
            first_id = result[identity]['first_segment'][1]
            if first_id in first_ids:
                raise ValueError('One first board segment cannot belong to two waves')
            first_ids.add(first_id)
    return result


def positive_winner(waves, candidates):
    """Collapse per-wave positive heads in the ORIGINAL joined-group order.

    Candidates contain EVERY selected wave, explicitly None where absent.
    Greatest segment ID or greatest global timestamp would both be wrong:
    legacy grouping orders waves by their first *joined* (start,id), then
    overwrites each queue with that wave's latest positive (start,id).
    """
    cohort = _waves(waves)
    if type(candidates) is not dict or candidates.keys() != cohort.keys():
        raise inputs.InputUpgradePending('Positive candidates do not cover the selected board waves')
    winner, positive_ids = None, set()
    for identity, item in candidates.items():
        if item is None:
            continue
        if type(item) is not dict or set(item) != {'id', 'started_at'}:
            raise ValueError('Invalid positive board candidate')
        key = _first((item['started_at'], item['id']))
        if item['id'] in positive_ids:
            raise ValueError('One positive board segment cannot belong to two waves')
        positive_ids.add(item['id'])
        first = cohort[identity]['first_segment']
        if first is None or key < first:
            raise ValueError('Positive board candidate precedes its joined group')
        if winner is None or first > winner[0]:
            winner = (first, item['id'])
    return winner[1] if winner is not None else None


def _dependency(values, kind, identity):
    if identity not in values:
        raise inputs.InputUpgradePending('Board lane dependency has not been frozen')
    return inputs.packet(kind, values[identity]) if values[identity] is not None else None


def intervals(page, *, waves, queues, objects, positive_ids, now):
    """Resolve one paid page; do not infer missing evidence from current state.

    queues/objects are frozen completion packets, with explicit None for absent
    PKs. Cross-owner links are intentional: original SQL joins IDs, not current
    parent equality. positive_ids maps each positive joined queue to its winner
    over the selected cohort, not the latest segment of the whole database.
    This output is NOT globally sorted; the owner must order it by source,
    start and effective end before passing pages to advance().
    """
    _page(page)
    cohort = _waves(waves)
    for values in (queues, objects, positive_ids):
        if type(values) is not dict or len(values) > MAX_PAGE:
            raise ValueError('Invalid board lane dependency page')
        for identity in values:
            _id(identity)
    clock = times._time(_stamp(now, required=True))
    result = []
    for segment in page:
        if type(segment) is not dict or set(segment) != {'id', 'wave_id', 'queue_item_id',
                'started_at', 'completed_at', 'bytes_transferred', 'nearest_expiry_at'}:
            raise ValueError('Invalid board lane segment')
        identity, wave_id, queue_id = (_id(segment[key]) for key in ('id', 'wave_id', 'queue_item_id'))
        if wave_id not in cohort:
            raise ValueError('Board lane segment is outside the selected cohort')
        start = times._time(_stamp(segment['started_at'], required=True))
        completed = times._time(_stamp(segment['completed_at']))
        size = inputs._field(segment['bytes_transferred'], 'count')
        expiry = _stamp(segment['nearest_expiry_at'])
        queue = _dependency(queues, 'transfer_queue_items', queue_id)
        if queue is None:
            continue  # Preserve the original INNER queue join.
        obj = _dependency(objects, 'objects', queue['object_id'])
        wave = cohort[wave_id]
        first = wave['first_segment']
        if first is None or (start, identity) < first:
            raise ValueError('Board lane first joined segment is inconsistent')
        terminal = wave['transfer_completed_at']
        elapsed = float(obj['transfer_elapsed_seconds'] or 0) if obj is not None else 0.0
        if completed is not None and completed > start:
            end = completed
        elif terminal is not None and (terminal > start or first[0] < terminal):
            end = max(start+timedelta(seconds=1), terminal)
        elif elapsed > 0:
            end = start+timedelta(seconds=elapsed)
        elif completed is None and clock > start:
            end = clock
        else:
            end = start+timedelta(seconds=1)
        winner = None
        if size > 0:
            if queue_id not in positive_ids:
                raise inputs.InputUpgradePending('Positive queue selection has not been frozen')
            winner = positive_ids[queue_id]
            if winner is None:
                raise ValueError('Positive joined segment without a positive winner')
            _id(winner)
        result.append(dict(source_id=wave['source_id'], start_at=start.isoformat(), end_at=end.isoformat(),
            wave_ids=[wave_id], bytes_transferred=size if winner == identity else 0,
            object_count=int(size > 0 and winner == identity), nearest_expiry_at=expiry, segment_count=1))
    return result


def empty():
    return dict(protocol=VERSION, last_key=None, current=None, segments=0, sealed=False)


def _interval(value):
    if type(value) is not dict or set(value) != INTERVAL:
        raise ValueError('Invalid observed board lane interval')
    waves = value['wave_ids']
    if type(waves) is not list or not 1 <= len(waves) <= MAX_WAVES:
        raise ValueError('Invalid observed board lane membership')
    if waves != sorted({_id(identity) for identity in waves}):
        raise ValueError('Unordered or duplicated board lane membership')
    row = dict(value, wave_ids=list(waves), source_id=_id(value['source_id']),
        start_at=_stamp(value['start_at'], required=True), end_at=_stamp(value['end_at'], required=True),
        nearest_expiry_at=_stamp(value['nearest_expiry_at']))
    for key in ('bytes_transferred', 'object_count', 'segment_count'):
        row[key] = _count(value[key], minimum=int(key == 'segment_count'))
    if (times._time(row['end_at']) <= times._time(row['start_at'])
            or not len(waves) <= row['segment_count'] or row['object_count'] > row['segment_count']):
        raise ValueError('Inconsistent observed board lane interval')
    return row


def order_key(value):
    return value['source_id'], times._time(value['start_at']), times._time(value['end_at'])


def _checkpoint(value):
    if (type(value) is not dict or set(value) != CHECKPOINT or type(value['protocol']) is not int
            or value['protocol'] != VERSION or type(value['sealed']) is not bool):
        raise ValueError('Invalid board lane checkpoint')
    row = dict(value, segments=_count(value['segments']))
    key = value['last_key']
    if key is not None:
        if type(key) is not list or len(key) != 3:
            raise ValueError('Invalid board lane order checkpoint')
        row['last_key'] = [_id(key[0]), _stamp(key[1], required=True), _stamp(key[2], required=True)]
        if times._time(key[2]) <= times._time(key[1]):
            raise ValueError('Invalid board lane order checkpoint')
    row['current'] = _interval(value['current']) if value['current'] is not None else None
    if ((row['segments'] == 0) != (key is None)
            or row['sealed'] and row['current'] is not None
            or row['segments'] > 0 and not row['sealed'] and row['current'] is None):
        raise ValueError('Inconsistent board lane checkpoint')
    if row['current'] is not None:
        current = row['current']
        if (current['segment_count'] > row['segments'] or current['source_id'] != key[0]
                or not times._time(current['start_at']) <= times._time(key[1]) < times._time(current['end_at'])
                or times._time(key[2]) > times._time(current['end_at'])):
            raise ValueError('Inconsistent board lane open window')
    return row


def advance(checkpoint, page):
    """Union a globally sorted page with bounded state and no partial mutation.

    Emits only closed windows. Overlap AND adjacency merge, sources never do;
    expiry is the minimum and membership is complete. No calendar rounding is
    performed here. Persist these windows with this checkpoint/input cursor.
    """
    row = _checkpoint(checkpoint)
    _page(page)
    if row['sealed']:
        raise ValueError('Board lane checkpoint is sealed')
    closed = []
    for value in page:
        interval = _interval(value)
        key = order_key(interval)
        if row['last_key'] is not None and key < (row['last_key'][0],
                times._time(row['last_key'][1]), times._time(row['last_key'][2])):
            raise ValueError('Board lane intervals are not globally ordered')
        current = row['current']
        if current is not None and current['source_id'] == interval['source_id'] \
                and times._time(interval['start_at']) <= times._time(current['end_at']):
            current['end_at'] = max(current['end_at'], interval['end_at'])
            current['wave_ids'] = sorted(set(current['wave_ids']) | set(interval['wave_ids']))
            for field in ('bytes_transferred', 'object_count', 'segment_count'):
                current[field] = _count(current[field]+interval[field])
            expiry = interval['nearest_expiry_at']
            if expiry is not None and (current['nearest_expiry_at'] is None or expiry < current['nearest_expiry_at']):
                current['nearest_expiry_at'] = expiry
        else:
            if current is not None:
                closed.append(current)
            row['current'] = interval
        row['segments'] = _count(row['segments']+interval['segment_count'])
        row['last_key'] = [key[0], interval['start_at'], interval['end_at']]
    return dict(checkpoint=_checkpoint(row), windows=closed)


def seal(checkpoint):
    """Flush only after the owner proves EOF; does not certify EOF itself."""
    row = _checkpoint(checkpoint)
    windows = [row['current']] if row['current'] is not None else []
    row.update(current=None, sealed=True)
    return dict(checkpoint=_checkpoint(row), windows=windows)


def phase(window, names):
    """The existing observed phase contract, for one completely closed union."""
    value = _interval(window)
    if type(names) is not dict or len(names) > MAX_WAVES:
        raise ValueError('Invalid board lane labels')
    involved = value['wave_ids']
    labels = []
    for identity in involved:
        name = names.get(identity)
        if type(name) is not str or not 1 <= len(name) <= 128:
            raise ValueError('Missing or invalid board lane label')
        labels.append(f'#{identity}: {name}')
    start, end = times._time(value['start_at']), times._time(value['end_at'])
    seconds = max(1, int((end-start).total_seconds()))
    return dict(kind='TRANSFER', start_at=start, end_at=end, planned=False, time_basis='WINDOW_UNION',
        expected_seconds=seconds, elapsed_seconds=seconds, bytes_transferred=value['bytes_transferred'],
        object_count=value['object_count'], wave_id=involved[0] if len(involved) == 1 else None,
        wave_name=names[involved[0]] if len(involved) == 1 else None,
        entry_reason=f"{value['segment_count']} segmento(s) observados na lane; "+', '.join(labels),
        exit_reason='janela observada consolidada', nearest_expiry_at=times._time(value['nearest_expiry_at']))
