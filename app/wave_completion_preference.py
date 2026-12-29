"""Prefer a wave's executable tail using bounded, prepared progress evidence."""
from datetime import timedelta, timezone
import json

from sqlalchemy import Text, cast, func, select

REASON = "Wave completion golden rule: fewer than 5% of files and bytes remain"
MAX_WAVES = 256
MAX_PACKET = 8192
MAX_AGE_SECONDS = 90
ACTIVE = ("TRANSFER_DRAINING", "TRANSFERRING", "RESTORING", "RESTORED")


def nearly_finished(metrics):
    """Use strict integer comparisons; exactly 5% is not eligible."""
    if not isinstance(metrics, dict):
        return False
    fields = ("objects", "bytes", "transferred_objects", "transferred_bytes")
    if any(type(metrics.get(key)) is not int or metrics[key] < 0 for key in fields):
        return False
    total, size, copied, copied_bytes = (metrics[key] for key in fields)
    return (total > 0 and size > 0 and 0 < total-copied
            and 0 <= size-copied_bytes and 20*(total-copied) < total
            and 20*(size-copied_bytes) < size)


def wave_ids(session, source_ids, now):
    """Read only fresh same-identity counters, never scan the object inventory."""
    from app.main import Wave
    from app.source_wave_statistics import points

    if not source_ids:
        return set()
    if now.tzinfo is None:
        now = now.replace(tzinfo=timezone.utc)
    p = points.c
    rows = session.execute(select(Wave.id, func.substr(cast(p.metrics, Text), 1, MAX_PACKET+1))
        .join(points, (p.wave_id == Wave.id) & (p.source_id == Wave.source_id)
              & (p.created_at == Wave.created_at) & (p.status == Wave.status))
        .where(Wave.source_id.in_(source_ids), Wave.status.in_(ACTIVE), p.failures == 0,
               p.observed_at >= now-timedelta(seconds=MAX_AGE_SECONDS), p.observed_at <= now)
        .order_by(Wave.id).limit(MAX_WAVES+1)).all()
    if len(rows) > MAX_WAVES:
        return set()
    preferred = set()
    for identity, raw in rows:
        try:
            metrics = json.loads(raw) if raw and len(raw) <= MAX_PACKET else None
        except (ValueError, TypeError, RecursionError):
            continue
        if nearly_finished(metrics):
            preferred.add(identity)
    return preferred


def active_wave_ids(session, preferred, now):
    """Use live leases only as a tie-breaker, never as permission to dispatch."""
    from app.main import TransferQueueItem as Item

    if not preferred:
        return set()
    return set(session.scalars(select(Item.wave_id).where(Item.wave_id.in_(preferred),
        Item.state == "LEASED", Item.lease_expires_at > now).distinct().limit(MAX_WAVES)))


def restrict(session, eligible, preferred, *, active=()):
    """A completion preference never creates eligibility or reserves idle slots."""
    from app.main import TransferQueueItem as Item

    for identities in (preferred.intersection(active), preferred):
        if not identities:
            continue
        tail = eligible.where(Item.wave_id.in_(identities))
        if session.scalar(tail.with_only_columns(Item.id).order_by(None).limit(1)) is not None:
            return tail, True
    return eligible, False
