"""Close durable OCI deliveries off the lane dispatcher, one bounded batch at a time."""
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime

from sqlalchemy import select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session

from app import copy_retry
from app.main import (ObjectRecord, ObjectState, TransferDispatchBatch, TransferLaneSegment,
                      TransferQueueItem, TransferQueueState, utcnow)


@dataclass(frozen=True)
class Delivery:
    object_id: int
    size: int
    transferred_at: datetime
    # Only parts matched to both the remote upload and durable receipts.
    # The full size remains the delivery and integrity contract.
    reused_bytes: int = 0


@dataclass(frozen=True)
class Completion:
    item_id: int
    token: str
    segment_id: int
    delivery: Delivery
    observed_at: datetime


def finalize_batch(engine, completions):
    by_id = {entry.item_id: entry for entry in completions}
    with Session(engine) as db, db.begin():
        db.execute(text("SET LOCAL lock_timeout = '2s'"))
        db.execute(text("SET LOCAL statement_timeout = '5s'"))
        rows = db.execute(
            select(TransferQueueItem, ObjectRecord, TransferLaneSegment)
            .select_from(TransferQueueItem)
            .join(ObjectRecord, ObjectRecord.id == TransferQueueItem.object_id)
            .join(TransferLaneSegment, TransferLaneSegment.queue_item_id == TransferQueueItem.id)
            .where(TransferQueueItem.id.in_(by_id),
                   TransferLaneSegment.id.in_([c.segment_id for c in completions]))
            .order_by(TransferQueueItem.id).with_for_update()
        ).all()
        batches = set()
        for item, obj, segment in rows:
            entry = by_id[item.id]
            if item.state != TransferQueueState.LEASED or item.lease_token != entry.token:
                continue  # Already reconciled, returned, or claimed by another worker.
            if (not entry.token or segment.id != entry.segment_id or segment.completed_at
                    or obj.id != entry.delivery.object_id or obj.size_bytes != entry.delivery.size
                    or obj.state not in (ObjectState.TRANSFERRED, ObjectState.VERIFIED)
                    or obj.delivery_integrity_status != "OCI_ACCEPTED"
                    or obj.transferred_at != entry.delivery.transferred_at):
                raise RuntimeError("Raiju completion no longer matches durable delivery")
            item.state, item.transferred_at = TransferQueueState.TRANSFERRED, obj.transferred_at
            item.lease_token = item.lease_owner = item.lease_expires_at = None
            item.decision_reason = segment.exit_reason = "OCI delivery accepted with cryptographic evidence"
            segment.completed_at, segment.bytes_transferred = entry.observed_at, obj.size_bytes
            policy = copy_retry.policy(item)
            if policy:
                policy["oci_401_failures"] = 0
                copy_retry.save_policy(item, policy)
            if item.dispatch_batch_id:
                batches.add(item.dispatch_batch_id)
        if len(rows) != len(by_id):
            raise RuntimeError("Missing Raiju completion records")
        if batches:
            db.flush()
            remaining = select(TransferQueueItem.id).where(
                TransferQueueItem.dispatch_batch_id == TransferDispatchBatch.id,
                TransferQueueItem.state == TransferQueueState.LEASED).exists()
            db.execute(update(TransferDispatchBatch).where(
                TransferDispatchBatch.id.in_(batches), ~remaining
            ).values(state="COMPLETED", completed_at=utcnow()).execution_options(synchronize_session=False))


class LaneFinalizer:
    def __init__(self, engine, timing):
        self.engine = engine
        self.timing = timing
        self.pending = None
        self.keys = ()
        self.executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="raiju-finalizer")

    def __enter__(self):
        return self

    def __exit__(self, *_):
        try:
            self.drain()
        finally:
            self.executor.shutdown()

    def drain(self):
        if self.pending is not None:
            future, self.pending = self.pending, None
            self.keys = ()
            self.timing.call("finalizer_wait", future.result)

    def submit(self, entries):
        self.drain()
        if entries:
            self.keys = tuple((c.item_id, c.token) for c in entries)
            self.pending = self.executor.submit(self._run, tuple(entries))

    def _run(self, entries):
        try:
            self.timing.call("async_finalize", finalize_batch, self.engine, entries)
        except DBAPIError:
            # Fresh transaction; token fencing makes an ambiguous commit safe to replay.
            self.timing.call("async_finalize", finalize_batch, self.engine, entries)
