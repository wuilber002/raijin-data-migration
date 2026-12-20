"""Ordered source history for managed reads; no list of segments or item IDs."""
from itertools import chain

from sqlalchemy import func, select


def _stream(session, statement):
    # Keep bounds and rows on the same statement snapshot, even at READ COMMITTED.
    result = session.execute(statement.execution_options(yield_per=512))
    try:
        first = next(result, None)
        if first is None:
            yield 0, None, None
            return
        yield tuple(first[-3:])
        for row in chain((first,), result):
            yield tuple(row[:3])
    finally:
        result.close()


def measurements(session, source):
    from app.main import TransferLaneMeasurement as sample
    return _stream(session, select(
        sample.observed_at, sample.aggregate_mbps, sample.active_workers,
        func.count().over(), func.min(sample.observed_at).over(), func.max(sample.observed_at).over(),
    ).where(sample.source_id == source, sample.aggregate_mbps > 0, sample.active_workers > 0)
      .order_by(sample.observed_at, sample.id))


def intervals(session, source):
    from app.main import TransferLaneSegment as segment
    # Ignore unfinished or nonpositive attempts before ranking. A completed
    # attempt with invalid duration still supersedes its predecessor.
    rank = func.row_number().over(partition_by=segment.queue_item_id,
                                  order_by=(segment.started_at.desc(), segment.id.desc()))
    latest = select(segment.id, segment.started_at, segment.completed_at, segment.bytes_transferred,
                    rank.label("position")).where(
        segment.source_id == source, segment.started_at.is_not(None),
        segment.completed_at.is_not(None), segment.bytes_transferred > 0,
    ).subquery().c
    return _stream(session, select(
        latest.started_at, latest.completed_at, latest.bytes_transferred,
        func.count().over(), func.min(latest.started_at).over(), func.max(latest.completed_at).over(),
    ).where(latest.position == 1, latest.completed_at > latest.started_at)
      .order_by(latest.started_at, latest.id))
