"""Bounded joins of already frozen completion inputs, without live SQL.

An explicit None is evidence of an absent identity at the frame's point.
A missing key is NOT absence: the producer has not frozen that dependency yet.
The owner must supply one coherent immutable frame and persist its page cursor
with the resulting window checkpoint. This module does not certify that fence.
"""

from datetime import timedelta

from app import console_completion_inputs as inputs, console_completion_windows as windows


def _page(segments):
    if not isinstance(segments, (list, tuple)) or len(segments) > windows.MAX_PAGE:
        raise ValueError('Completion dependency page must contain at most 1000 segments')
    for segment in segments:
        if not isinstance(segment, dict):
            raise ValueError('Invalid completion segment')
        for name in ('entity_id', 'queue_item_id', 'wave_id'):
            value = segment.get(name)
            if name == 'wave_id' and value is None:
                continue
            if type(value) is not int or not 0 < value < 2**63:
                raise ValueError('Invalid completion segment identity')
        if windows._time(segment.get('started_at')) is None:
            raise ValueError('Missing completion segment start')
        windows._time(segment.get('completed_at'))


def _map(values):
    if (not isinstance(values, dict) or len(values) > windows.MAX_PAGE
            or any(type(identity) is not int or not 0 < identity < 2**63 for identity in values)):
        raise ValueError('Invalid completion dependency map')


def _get(values, kind, identity):
    if identity not in values:
        raise inputs.InputUpgradePending('Completion dependency has not been frozen')
    return inputs.packet(kind, values[identity]) if values[identity] is not None else None


def references(segments, queues):
    """Two fixed-PK waves of dependency capture, each within the paid page.

First supply keys for every queue reference, then freeze the returned object
and wave identities. Callers must not interpret a missing context as NULL.
Wave ownership is deliberately not checked against queue/object ownership:
the original SQL joins identities, including historical cross-owner links.
"""
    _page(segments)
    _map(queues)
    objects, waves = set(), set()
    for segment in segments:
        if segment['wave_id'] is None:
            continue
        queue = _get(queues, 'transfer_queue_items', segment['queue_item_id'])
        if queue is not None:
            objects.add(queue['object_id'])
            waves.add(segment['wave_id'])
    return dict(objects=sorted(objects), waves=sorted(waves))


def intervals(segments, *, queues, objects, waves):
    """Preserve the report's inner queue/wave joins and outer object fallback.

All segments participate, including zero-byte reservations and open/reversed
ends. Do not substitute the last-positive-only throughput-series filter here.
Invalid duration windows are left for the legacy-equivalent union to discard.
No source/wave scope is inferred from the mutable queue's current parent.
"""
    _page(segments)
    for context in (queues, objects, waves):
        _map(context)
    result = []
    for segment in segments:
        if segment['wave_id'] is None:
            continue
        queue = _get(queues, 'transfer_queue_items', segment['queue_item_id'])
        if queue is None:
            continue
        wave = _get(waves, 'waves', segment['wave_id'])
        if wave is None:
            continue
        obj = _get(objects, 'objects', queue['object_id'])
        start, end = windows._time(segment['started_at']), windows._time(segment.get('completed_at'))
        if end is None or end <= start:
            elapsed = float(obj['transfer_elapsed_seconds'] or 0) if obj is not None else 0.0
            end = start+timedelta(seconds=elapsed) if elapsed > 0 else windows._time(wave['transfer_observed_completed_at'])
        result.append((start, end))
    return result


def idle_kind(batch):
    """The original gap-classifier precedence, including factor=0's `or 1`."""
    if batch is None:
        return 'dispatch_or_lease_seconds'
    value = inputs.packet('transfer_dispatch_batches', batch)
    if int(value['worker_target'] or 0) <= 0:
        return 'worker_unavailable_seconds'
    if value['completion_throttle_retry']:
        return 'throttle_retry_seconds'
    if float(value['host_capacity_factor'] or 1) < 1 or value['completion_marginal_gain']:
        return 'capacity_limited_seconds'
    return 'dispatch_or_lease_seconds'
