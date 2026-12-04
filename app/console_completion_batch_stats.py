"""Fixed-size, ordered dispatch telemetry fold for a frozen source context.

These are aggregate-lane samples, not per-object transfer rates or live worker
heartbeats. Completion/provenance/publication belong to the owning producer.
"""
import json
import math

from app import console_completion_inputs as inputs, console_completion_windows as windows

FIELDS = frozenset(('batches', 'worker_samples', 'worker_sum', 'peak_workers',
    'link_samples', 'link_sum', 'link_min', 'link_max', 'last_at', 'last_id'))


def empty():
    return dict(batches=0, worker_samples=0, worker_sum=0, peak_workers=0,
        link_samples=0, link_sum=0., link_min=None, link_max=None, last_at=None, last_id=None)


def decode(value):
    if (not isinstance(value, dict) or set(value) != FIELDS
            or any(type(value[name]) is not int or not 0 <= value[name] <= windows.MAX_COUNT
                for name in ('batches', 'worker_samples', 'peak_workers', 'link_samples'))
            or value['worker_samples'] > value['batches'] or value['link_samples'] > value['batches']
            or type(value['worker_sum']) is not int or not 0 <= value['worker_sum'] <= value['worker_samples']*windows.MAX_COUNT
            or value['worker_sum'] < value['worker_samples'] or value['peak_workers'] > value['worker_sum']
            or (value['peak_workers'] == 0) != (value['worker_samples'] == 0)
            or type(value['link_sum']) is not float or not math.isfinite(value['link_sum']) or value['link_sum'] < 0):
        raise ValueError('Invalid completion dispatch statistics')
    if value['link_samples']:
        if (any(type(value[name]) is not float or not math.isfinite(value[name]) or value[name] <= 0
                for name in ('link_min', 'link_max')) or value['link_max'] < value['link_min'] or value['link_sum'] <= 0):
            raise ValueError('Invalid completion observed-link extrema')
    elif value['link_min'] is not None or value['link_max'] is not None or value['link_sum'] != 0:
        raise ValueError('Absent completion link sample has values')
    at = windows._time(value['last_at'])
    if (value['batches'] == 0 and (at is not None or value['last_id'] is not None)
            or value['batches'] > 0 and (at is None or type(value['last_id']) is not int
                or not 0 < value['last_id'] <= windows.MAX_COUNT)):
        raise ValueError('Invalid completion dispatch cursor')
    if len(json.dumps(value, allow_nan=False)) > 2048:
        raise ValueError('Oversized completion dispatch statistics')
    return dict(value)


def fold(value, rows):
    result = decode(value)
    if not isinstance(rows, (list, tuple)) or len(rows) > windows.MAX_PAGE:
        raise ValueError('Completion dispatch page exceeds budget')
    for identity, packet in rows:
        if type(identity) is not int or not 0 < identity <= windows.MAX_COUNT:
            raise ValueError('Invalid completion dispatch identity')
        item = inputs.packet('transfer_dispatch_batches', packet)
        at = windows._time(item['started_at'])
        if result['last_at'] is not None and (at, identity) <= (windows._time(result['last_at']), result['last_id']):
            raise ValueError('Completion dispatch page is not strictly chronological')
        result['batches'] += 1
        workers, link = item['worker_target'], item['observed_lane_mbps']
        if workers > 0:
            result['worker_samples'] += 1
            result['worker_sum'] += workers
            result['peak_workers'] = max(result['peak_workers'], workers)
        if link is not None and link > 0:
            result['link_samples'] += 1
            result['link_sum'] += float(link)
            result['link_min'] = min(result['link_min'], link) if result['link_min'] is not None else link
            result['link_max'] = max(result['link_max'], link) if result['link_max'] is not None else link
        result.update(last_at=at.isoformat(), last_id=identity)
    return decode(result)


def result(value):
    value = decode(value)
    workers, link = value['worker_samples'], value['link_samples']
    return dict(samples=workers, peak_workers=value['peak_workers'],
        average_workers=round(value['worker_sum']/workers, 1) if workers else 0,
        observed_link_mbps=dict(minimum=round(value['link_min'], 2) if link else None,
            average=round(value['link_sum']/link, 2) if link else None,
            maximum=round(value['link_max'], 2) if link else None, samples=link))
