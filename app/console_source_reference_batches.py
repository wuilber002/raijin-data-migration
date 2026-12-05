"""Paid independent dispatch statistics over the ORIGINAL reference journal.

No producer accumulator, operational history or native serializer is consulted.
The fixed-size checkpoint is advanced with its chronological cursor in the
owning Root savepoint. This result is input to comparison, never a MATCH gate.
"""
import math

from sqlalchemy import select, tuple_

from app import console_source_completion_originals as originals
from app import console_source_reference_windows as windows

VERSION = 1
CONTROL = 'original-batch-statistics'
ARTIFACTS = (CONTROL,)
PHASES = ('BATCH_STATISTICS',)
KIND = 'transfer_dispatch_batches'
COUNTS = ('batches', 'worker_samples', 'worker_sum', 'peak_workers', 'link_samples')
FIELDS = {'protocol', 'cursor_at', 'cursor_id', 'sealed', *COUNTS,
    'link_sum', 'link_min', 'link_max'}


def _number(value):
    try: return type(value) in (int, float) and math.isfinite(value)
    except OverflowError: return False


def _state(body):
    if (not isinstance(body, dict) or set(body) != FIELDS
            or type(body['protocol']) is not int or body['protocol'] != VERSION
            or type(body['sealed']) is not bool
            or not originals._integer(body['cursor_id'])
            or any(not originals._integer(body[name]) for name in COUNTS if name != 'worker_sum')
            or not originals._integer(body['worker_sum'], maximum=body['worker_samples']*(2**63-1))
            or body['worker_samples'] > body['batches'] or body['link_samples'] > body['batches']
            or body['worker_sum'] < body['worker_samples']
            or body['peak_workers'] > body['worker_sum']
            or (body['worker_samples'] == 0) != (body['peak_workers'] == 0)
            or body['worker_samples'] and body['worker_sum'] > body['worker_samples']*body['peak_workers']
            or type(body['link_sum']) is not float or not _number(body['link_sum']) or body['link_sum'] < 0):
        raise ValueError('Invalid independent batch statistics')
    if body['link_samples']:
        if (any(not _number(body[name]) or body[name] <= 0 for name in ('link_min', 'link_max'))
                or body['link_min'] > body['link_max'] or body['link_sum'] < body['link_max']):
            raise ValueError('Invalid independent batch link extrema')
    elif body['link_min'] is not None or body['link_max'] is not None or body['link_sum'] != 0:
        raise ValueError('Independent batch link values without samples')
    at = windows._time(body['cursor_at'])
    if ((body['batches'] == 0) != (at is None)
            or (body['batches'] == 0) != (body['cursor_id'] == 0)
            or body['batches'] == 0 and any(body[name] for name in COUNTS)):
        raise ValueError('Incoherent independent batch cursor')
    return dict(body, cursor_at=windows._stamp(at))


def validate_artifact(kind, body):
    if kind != CONTROL: raise ValueError('Unknown independent batch artifact')
    return _state(body)


def _read(reference, connection, current, job):
    return _state(reference._stored(connection, current, job, CONTROL, [job['source_id']]).get(job['source_id']))


def _write(reference, connection, current, job, body, *, create=False):
    body = _state(body)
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
    if result.rowcount != 1: raise ValueError('Independent batch checkpoint disappeared')


def start(connection, current, job):
    from app import console_source_completion_reference as reference
    body = dict(protocol=VERSION, cursor_at=None, cursor_id=0, sealed=False,
        **dict.fromkeys(COUNTS, 0), link_sum=0., link_min=None, link_max=None)
    _write(reference, connection, current, job, body, create=True)
    reference._save(connection, current, job, phase=PHASES[0], cursor_id=0, kind_index=0,
        text_field=0, text_offset=0)


def _sample(item, identity, source):
    if (not isinstance(item, dict) or type(item['id']) is not int or item['id'] != identity
            or type(item['source_id']) is not int or item['source_id'] != source
            or item['worker_target'] is not None and not originals._integer(
                item['worker_target'], minimum=-(2**63))
            or item['observed_lane_mbps'] is not None and not _number(item['observed_lane_mbps'])):
        raise ValueError('Invalid independent batch sample')
    at = windows._time(item['started_at'])
    if at is None: raise ValueError('Independent batch timestamp missing')
    return at, int(item['worker_target'] or 0), float(item['observed_lane_mbps'] or 0)


def advance(connection, current, job, limit):
    from app import console_source_completion_reference as reference
    state = _read(reference, connection, current, job)
    if state['sealed']: raise ValueError('Independent batch fold already sealed')
    table = reference.rows
    base = (*reference._request_key(table, current, job['request_id']),
        table.c.entity_type == KIND, table.c.part_id == -1)
    # NULL timestamps are impossible for valid original dispatch rows. An
    # explicit indexed probe prevents silently skipping a corrupt journal row
    # when the continuation tuple excludes NULL in SQL.
    if connection.scalar(select(table.c.entity_id).where(*base, table.c.at.is_(None)).limit(1)) is not None:
        raise ValueError('Independent batch journal timestamp missing')
    query = select(table.c.entity_id).where(*base)
    if state['cursor_at'] is not None:
        query = query.where(tuple_(table.c.at, table.c.entity_id) > (
            windows._time(state['cursor_at']), state['cursor_id']))
    identities = list(connection.scalars(query.order_by(table.c.at, table.c.entity_id).limit(limit)))
    bodies = reference._stored(connection, current, job, KIND, identities)
    for identity in identities:
        at, workers, link = _sample(bodies.get(identity), identity, job['source_id'])
        if state['cursor_at'] is not None and (at, identity) <= (windows._time(state['cursor_at']), state['cursor_id']):
            raise ValueError('Independent batch order changed')
        state['batches'] += 1
        if workers > 0:
            state['worker_samples'] += 1
            state['worker_sum'] += workers
            state['peak_workers'] = max(state['peak_workers'], workers)
        if link > 0:
            state['link_samples'] += 1
            state['link_sum'] += link
            state['link_min'] = min(state['link_min'], link) if state['link_min'] is not None else link
            state['link_max'] = max(state['link_max'], link) if state['link_max'] is not None else link
        state.update(cursor_at=at.isoformat(), cursor_id=identity)
    state['sealed'] = len(identities) < limit
    _write(reference, connection, current, job, state)
    if state['sealed']: reference.reference_curve.start(connection, current, job)
    return max(1, len(identities))


def captured(connection, current, job):
    from app import console_source_completion_reference as reference
    state = _read(reference, connection, current, job)
    if not state['sealed']: raise ValueError('Independent batch statistics incomplete')
    workers, links = state['worker_samples'], state['link_samples']
    return dict(samples=workers, peak_workers=state['peak_workers'],
        average_workers=round(state['worker_sum']/workers, 1) if workers else 0,
        observed_link_mbps=dict(samples=links,
            minimum=round(state['link_min'], 2) if links else None,
            average=round(state['link_sum']/links, 2) if links else None,
            maximum=round(state['link_max'], 2) if links else None))
