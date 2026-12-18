"""Bound round trips when classifying timeline gaps; no durable projection."""
from itertools import islice

from sqlalchemy import DateTime, literal, select, union_all

PAGE_SIZE = 32


def probes(session, source_id, windows):
    """Yield gap seconds, pending evidence and nearest batch in original order.

    Each gap retains the native existence and earliest-batch predicates. Pages
    limit SQL parameters and memory, not the total number or cost of probes.
    """
    from app.main import TransferDispatchBatch as Batch, TransferLaneSegment as Segment, TransferQueueItem as Item

    def gaps():
        for left, right in zip(windows, islice(windows, 1, None)):
            seconds = int(max(0, (right[0] - left[1]).total_seconds()))
            if seconds:
                yield left[1], right[0], seconds

    iterator = iter(gaps())
    while page := list(islice(iterator, PAGE_SIZE)):
        terms = [select(literal(i).label('position'), literal(left, type_=DateTime(timezone=True)).label('left_at'),
                        literal(right, type_=DateTime(timezone=True)).label('right_at'))
                 for i, (left, right, _seconds) in enumerate(page)]
        inputs = (union_all(*terms) if len(terms) > 1 else terms[0]).subquery()
        pending = select(Item.id).join(Segment, Segment.queue_item_id == Item.id).where(
            Item.source_id == source_id, Item.available_at.is_not(None), Item.available_at <= inputs.c.left_at,
            Segment.started_at >= inputs.c.right_at).correlate(inputs).exists()
        positions = [i for i, found in session.execute(select(inputs.c.position, pending)) if found]
        batches = {}
        if positions:
            terms = [select(literal(i).label('position'),
                            literal(page[i][1], type_=DateTime(timezone=True)).label('right_at')) for i in positions]
            inputs = (union_all(*terms) if len(terms) > 1 else terms[0]).subquery()
            earliest = select(Batch.id).where(Batch.source_id == source_id, Batch.started_at >= inputs.c.right_at).order_by(
                Batch.started_at, Batch.id).limit(1).correlate(inputs).scalar_subquery()
            for position, batch in session.execute(select(inputs.c.position, Batch).select_from(inputs)
                                                   .outerjoin(Batch, Batch.id == earliest)):
                batches[position] = batch
        for i, (_left, _right, seconds) in enumerate(page):
            yield seconds, i in batches, batches.get(i)
