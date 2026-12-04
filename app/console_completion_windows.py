"""Constant-size, resumable union of source-completion calendar windows.

Input pages must be ordered by start time, after freezing their derived input
generation. The caller commits its input cursor and this checkpoint together.
This pure kernel neither selects inputs nor publishes a partial result. Gaps
are returned per page for durable, separately budgeted idle classification.

Keep legacy floating-point accumulation order and truncate only at the end:
rounding each page/window would change the existing report's second counters.
"""

from datetime import datetime, timezone
import math

VERSION = 1
MAX_PAGE = 1000
MAX_COUNT = 2**63-1
# More than the entire representable datetime calendar, not a per-source cap.
MAX_SECONDS = 400_000_000_000
FIELDS = frozenset({'protocol', 'first_at', 'last_at', 'current_start', 'current_end',
    'last_start', 'closed_seconds', 'gap_seconds', 'closed_windows', 'accepted', 'discarded', 'sealed'})


def empty():
    return dict(protocol=VERSION, first_at=None, last_at=None, current_start=None, current_end=None,
        last_start=None, closed_seconds=0.0, gap_seconds=0.0, closed_windows=0,
        accepted=0, discarded=0, sealed=False)


def _time(value):
    if value is None:
        return None
    if isinstance(value, str):
        if len(value) > 48:
            raise ValueError('Invalid completion timestamp')
        value = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if not isinstance(value, datetime):
        raise ValueError('Invalid completion timestamp')
    return value.replace(tzinfo=value.tzinfo or timezone.utc).astimezone(timezone.utc)


def _stamp(value):
    return value.isoformat() if value is not None else None


def _checkpoint(checkpoint):
    if not isinstance(checkpoint, dict) or set(checkpoint) != FIELDS:
        raise ValueError('Invalid completion window checkpoint')
    row = dict(checkpoint)  # Failures must never partly advance the caller.
    if type(row['protocol']) is not int or row['protocol'] != VERSION or type(row['sealed']) is not bool:
        raise ValueError('Unsupported completion window checkpoint protocol')
    for field in ('closed_windows', 'accepted', 'discarded'):
        if type(row[field]) is not int or not 0 <= row[field] <= MAX_COUNT:
            raise ValueError('Invalid completion window counter')
    for field in ('closed_seconds', 'gap_seconds'):
        if (type(row[field]) not in (float, int) or not 0 <= row[field] <= MAX_SECONDS
                or not math.isfinite(row[field])):
            raise ValueError('Invalid completion window duration')
    merged = row['closed_windows'] + int(row['accepted'] > 0 and not row['sealed'])
    if ((row['closed_windows'] == 0) != (row['closed_seconds'] == 0)
            or merged <= 1 and row['gap_seconds'] != 0):
        raise ValueError('Incoherent completion window duration')
    dates = {key: _time(row[key]) for key in ('first_at', 'last_at', 'current_start', 'current_end', 'last_start')}
    first, last, start, end, order = (dates[key] for key in ('first_at', 'last_at', 'current_start', 'current_end', 'last_start'))
    if row['accepted'] == 0:
        if any(value is not None for value in dates.values()) or any(row[key] for key in ('closed_windows', 'closed_seconds', 'gap_seconds')):
            raise ValueError('Nonempty completion checkpoint without intervals')
    elif (first is None or last is None or order is None or not first <= order < last
            or row['closed_windows'] + int(not row['sealed']) > row['accepted']
            or row['sealed'] and (start is not None or end is not None or row['closed_windows'] == 0)
            or not row['sealed'] and (start is None or end is None or not first <= start <= order < end or end != last)):
        raise ValueError('Incoherent completion window checkpoint')
    for key, value in dates.items():
        row[key] = _stamp(value)
    return row


def advance(checkpoint, page):
    """Consume one bounded page, returning a new checkpoint and closed gaps.

    Equal starts are allowed in any end/ID order: union is identical. Missing
    or non-positive intervals are discarded exactly as in the legacy union.
    Malformed timestamps and decreasing valid starts fail the whole page.
    """
    row = _checkpoint(checkpoint)
    if row['sealed']:
        raise ValueError('Completion window checkpoint is already sealed')
    if not isinstance(page, (list, tuple)) or len(page) > MAX_PAGE:
        raise ValueError('Completion interval page must contain at most 1000 rows')
    gaps = []
    current_start, current_end = _time(row['current_start']), _time(row['current_end'])
    last_start = _time(row['last_start'])
    for interval in page:
        if not isinstance(interval, (list, tuple)) or len(interval) != 2:
            raise ValueError('Invalid completion interval')
        start, end = map(_time, interval)
        if start is None or end is None or end <= start:
            row['discarded'] += 1
            continue
        if last_start is not None and start < last_start:
            raise ValueError('Completion intervals are not ordered by start')
        if current_start is None:
            current_start, current_end = start, end
            row['first_at'] = _stamp(start)
        elif start <= current_end:
            current_end = max(current_end, end)
        else:
            row['closed_seconds'] += (current_end-current_start).total_seconds()
            row['closed_windows'] += 1
            row['gap_seconds'] += (start-current_end).total_seconds()
            gaps.append(dict(left_end=_stamp(current_end), right_start=_stamp(start)))
            current_start, current_end = start, end
        last_start = start
        row['accepted'] += 1
    row.update(current_start=_stamp(current_start), current_end=_stamp(current_end),
        last_start=_stamp(last_start), last_at=_stamp(current_end))
    return dict(checkpoint=_checkpoint(row), gaps=gaps)


def seal(checkpoint):
    """Only the owner that reached input EOF may seal; repeated seal is a no-op."""
    row = _checkpoint(checkpoint)
    if not row['sealed']:
        if row['current_start'] is not None:
            row['closed_seconds'] += (_time(row['current_end'])-_time(row['current_start'])).total_seconds()
            row['closed_windows'] += 1
        row.update(sealed=True, current_start=None, current_end=None)
    return _checkpoint(row)


def result(checkpoint):
    row = _checkpoint(checkpoint)
    if not row['sealed']:
        raise ValueError('Completion windows are not fully consumed')
    return dict(started_at=row['first_at'], completed_at=row['last_at'],
        active_seconds=int(row['closed_seconds']), idle_seconds=int(row['gap_seconds']),
        windows=row['closed_windows'], intervals=row['accepted'], discarded=row['discarded'])
