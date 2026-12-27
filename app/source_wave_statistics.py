"""Operational counters prepared by Kei, independent of UI reader promotion."""
from datetime import datetime, timedelta, timezone

from sqlalchemy import (BigInteger, Column, DateTime, Integer, JSON, MetaData, String,
                        Table, case, func, select, text, true)
from sqlalchemy.exc import DBAPIError

from app.restore_monitor_totals import DELIVERED

points = Table("source_wave_statistics", MetaData(),
    Column("wave_id", BigInteger, primary_key=True, autoincrement=False),
    Column("source_id", BigInteger, nullable=False),
    Column("created_at", DateTime(timezone=True), nullable=False),
    Column("status", String(32), nullable=False),
    Column("observed_at", DateTime(timezone=True)),
    Column("next_check", DateTime(timezone=True), nullable=False),
    Column("failures", Integer, nullable=False),
    Column("metrics", JSON))

QUIET = ("PAUSED", "FAILED", "VERIFIED", "COMPLETED", "TRANSFERRED", "TRANSFERRED_WITH_ERRORS",
         "VERIFICATION_FAILED", "RESTORE_REQUEST_FAILED", "RESTORE_REAPPROVAL_REQUIRED")


def measure(connection, wave):
    """Independent aggregates in one statement: never multiply files by queue rows."""
    from app.main import ObjectRecord as obj, TransferQueueItem as item
    copied = obj.state.in_(("TRANSFERRED", "VERIFIED"))
    requested = obj.restore_requested_at.is_not(None)
    objects = select(
        func.count().label("objects"),
        func.coalesce(func.sum(obj.size_bytes), 0).label("bytes"),
        func.count().filter(copied).label("transferred_objects"),
        func.coalesce(func.sum(obj.size_bytes).filter(copied), 0).label("transferred_bytes"),
        func.count().filter(obj.state == "FAILED").label("failed_objects"),
        func.sum(obj.transfer_elapsed_seconds).label("work_seconds"),
        func.min(obj.restore_requested_at).label("requested_at"),
        func.max(obj.restored_at).filter(requested).label("completed_at"),
        func.count().filter(requested, obj.restored_at.is_(None)).label("waiting"),
        func.min(obj.restore_expires_at).filter(requested, obj.state.notin_(DELIVERED)).label("expires_at")
    ).where(obj.wave_id == wave.id, obj.source_id == wave.source_id).subquery()
    queue = select(
        func.count().filter(item.state.in_(("AVAILABLE", "READY"))).label("available"),
        func.count().filter(item.state.in_(("RETRY_WAIT", "MULTIPART_RESUME"))).label("retry"),
        func.count().filter(item.state == "LEASED").label("copying")
    ).where(item.wave_id == wave.id, item.source_id == wave.source_id,
            item.state.in_(("AVAILABLE", "READY", "RETRY_WAIT", "MULTIPART_RESUME", "LEASED"))).subquery()
    data = dict(connection.execute(select(objects, queue).select_from(objects.join(queue, true()))).mappings().one())
    if data.pop("waiting"):
        data["completed_at"] = None
    for key in ("bytes", "transferred_bytes", "work_seconds"):
        if data[key] is not None:
            data[key] = int(data[key])
    for key in ("requested_at", "completed_at", "expires_at"):
        if data[key]:
            data[key] = data[key].isoformat()
    return data


def advance(engine, *, now=None):
    """Refresh one due wave per admitted turn. Back off on timeout, retaining the last good point."""
    from app.main import Wave, WaveRecoverySnapshot
    now = now or datetime.now(timezone.utc)
    p = points.c
    with engine.begin() as connection:
        if connection.dialect.name == "postgresql":
            connection.execute(text("SET LOCAL statement_timeout = '1500ms'"))
            connection.execute(text("SET LOCAL lock_timeout = '100ms'"))
            if not connection.scalar(text("SELECT pg_try_advisory_xact_lock(824195)")):
                return
        changed = (p.status != Wave.status) | (p.source_id != Wave.source_id) | (p.created_at != Wave.created_at)
        wave = connection.execute(select(Wave.id, Wave.source_id, Wave.created_at, Wave.status,
            p.wave_id, p.failures, changed.label("changed")).outerjoin(points, p.wave_id == Wave.id)
            .where((p.wave_id.is_(None) | changed | (p.next_check <= now)),
                   Wave.status != "SUPERSEDED",
                   ~select(WaveRecoverySnapshot.wave_id).where(WaveRecoverySnapshot.wave_id == Wave.id).exists())
            .order_by(case((changed, 0), (p.wave_id.is_(None) & ~Wave.status.in_(QUIET), 1), else_=2),
                      func.coalesce(p.next_check, now - timedelta(seconds=10)), Wave.id.desc()).limit(1)).first()
        if not wave:
            return
        values = dict(source_id=wave.source_id, created_at=wave.created_at, status=wave.status)
        try:
            with connection.begin_nested():
                metrics = measure(connection, wave)
        except DBAPIError as error:
            if (getattr(error.orig, "sqlstate", None) or getattr(error.orig, "pgcode", None)) not in ("57014", "55P03"):
                raise
            failures = min(6, (wave.failures or 0) + 1)
            values.update(failures=failures, next_check=now + timedelta(seconds=15 * 2**failures))
            if wave.changed:
                values.update(metrics=None, observed_at=None)
        else:
            interval = 1800 if wave.status in QUIET else 30
            values.update(metrics=metrics, observed_at=now, failures=0,
                          next_check=now + timedelta(seconds=interval))
        if wave.wave_id is None:
            connection.execute(points.insert().values(wave_id=wave.id, **values))
        else:
            connection.execute(points.update().where(p.wave_id == wave.id).values(**values))
