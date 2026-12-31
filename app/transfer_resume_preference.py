"""One preferential recovery claim between fresh claims on the physical lane."""
from sqlalchemy import Boolean, CheckConstraint, Column, Integer, MetaData, Table, exists, false, select, text, update

metadata = MetaData()
turn = Table('transfer_resume_preference', metadata,
    Column('id', Integer, primary_key=True),
    Column('fresh_due', Boolean, nullable=False, server_default=false()),
    CheckConstraint('id = 1'))
REASON = 'Eligible retry/resume preferred in the next ordinary slot'
DEADLINE_REASON = 'Temporary restore selected before ordinary work'
DEADLINE_BATCHES = 8


def ordinary_due(session):
    """Only actual admissions count; probes and restarts do not change the turn."""
    from app.main import TransferDispatchBatch as Batch

    reasons = list(session.scalars(select(Batch.reason).order_by(Batch.id.desc()).limit(DEADLINE_BATCHES)))
    return len(reasons) == DEADLINE_BATCHES and all(
        (reason or '').startswith(DEADLINE_REASON) for reason in reasons)


def fresh_due(session):
    return bool(session.scalar(select(turn.c.fresh_due).where(turn.c.id == 1)))


def spend(session):
    # The guarded update serializes preference across owners. Read-only
    # scheduling probes never create or consume a turn.
    session.execute(text('INSERT INTO transfer_resume_preference (id, fresh_due) '
                         'VALUES (1, false) ON CONFLICT (id) DO NOTHING'))
    return session.execute(update(turn).where(turn.c.id == 1, turn.c.fresh_due.is_(False))
                           .values(fresh_due=True)).rowcount == 1


def repay(session):
    session.execute(update(turn).where(turn.c.id == 1, turn.c.fresh_due.is_(True))
                    .values(fresh_due=False))


def without_uncertain_reservation(eligible):
    from app.main import TransferQueueItem as Item
    from app.express_window_reservation import reservation

    return eligible.where(~exists(select(reservation.c.id).where(reservation.c.item_id == Item.id)))


def confirmed_part():
    from app.main import MultipartCheckpointPart, ObjectRecord, TransferQueueItem as Item

    confirmed = exists(select(MultipartCheckpointPart.object_id).where(
        MultipartCheckpointPart.object_id == Item.object_id,
        MultipartCheckpointPart.size_bytes > 0,
        MultipartCheckpointPart.checksum_sha256 != ''))
    return exists(select(ObjectRecord.id).where(
        ObjectRecord.id == Item.object_id, ObjectRecord.multipart_upload_id.is_not(None), confirmed))


def candidate(session, eligible, *, lock=False, include_checkpoint=False):
    from app.main import TransferQueueItem as Item

    # Start with a retry-only query. A cheap existence probe avoids touching
    # checkpoint storage at all for a source with no eligible recovery work.
    query = eligible.order_by(None).where(Item.state.in_(('RETRY_WAIT', 'MULTIPART_RESUME')))
    if session.scalar(query.with_only_columns(Item.id).limit(1)) is None:
        return None
    has_checkpoint = confirmed_part()
    query = query.order_by(has_checkpoint.desc(), Item.priority_score.desc(),
                           Item.last_dispatched_at.asc().nulls_first(), Item.available_at, Item.id).limit(1)
    if lock:
        query = query.with_for_update(of=Item, skip_locked=True).execution_options(populate_existing=True)
    if include_checkpoint:
        return session.execute(query.add_columns(has_checkpoint)).first()
    return session.scalar(query)


def ordinary_claim(session, eligible, fallback, limit):
    """Preserve deadline handling upstream; reserve at most one preferred retry."""
    from app.main import TransferQueueItem as Item

    def fetch(query, count):
        return list(session.scalars(query.execution_options(populate_existing=True)
            .with_for_update(of=Item, skip_locked=True).limit(count)))

    due = fresh_due(session)
    if not due:
        retry = candidate(session, eligible, lock=True)
        if retry is not None:
            if limit == 1:
                return [retry], retry.id
            fresh = fetch(fallback.where(Item.state == 'READY'), limit - 1)
            return [retry, *fresh], retry.id
    else:
        fresh = fetch(fallback.where(Item.state == 'READY'), limit)
        if not fresh:
            fresh = fetch(eligible.where(Item.state == 'READY'), limit)
        if fresh:
            return fresh, None
    return fetch(fallback, limit), None
