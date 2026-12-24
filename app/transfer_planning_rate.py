"""Bounded planning estimate for the shared Raiju lane, independent of wave history."""
from datetime import datetime, timedelta, timezone
from math import isfinite

from sqlalchemy import CheckConstraint, Column, DateTime, Float, Integer, MetaData, String, Table, select, text

WINDOW_SECONDS = 6 * 3600
MAX_GAP_SECONDS = 60
MIN_COVERAGE_SECONDS = 120
STALE_SECONDS = 5 * 60
# Raiju emits at most one independent positive sample per 20 seconds.
MAX_SAMPLES = 1200

metadata = MetaData()
summary = Table("runtime_transfer_planning_rate", metadata,
    Column("id", Integer, primary_key=True, autoincrement=False),
    Column("computed_at", DateTime(timezone=True), nullable=False),
    Column("sampled_at", DateTime(timezone=True)),
    Column("status", String(24), nullable=False),
    Column("coverage_seconds", Integer, nullable=False),
    Column("sample_count", Integer, nullable=False),
    Column("seconds_per_tb", Integer),
    Column("tb_per_hour", Float),
    CheckConstraint("id = 1"))


def utc(value):
    return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value.astimezone(timezone.utc)


def estimate(rows, now):
    """Use the ending sample's rate per interval, excluding unobserved gaps."""
    cutoff = now - timedelta(seconds=WINDOW_SECONDS)
    latest, previous = None, None
    coverage = weighted = count = 0
    for stamp, mbps in rows:
        stamp = utc(stamp)
        valid = mbps is not None and isfinite(mbps) and mbps > 0
        if stamp > now:
            break
        if valid and previous and stamp > previous[0]:
            elapsed = (stamp - previous[0]).total_seconds()
            if elapsed <= MAX_GAP_SECONDS and previous[1] and stamp > cutoff:
                seconds = (stamp - max(previous[0], cutoff)).total_seconds()
                coverage += seconds
                weighted += seconds * mbps
                count += 1
                latest = stamp
        previous = stamp, valid
    available = count >= 5 and coverage >= MIN_COVERAGE_SECONDS and isfinite(weighted) and weighted > 0
    rate = weighted / coverage if available else 0
    seconds_per_tb = 8_000_000 / rate if rate > 0 else float("inf")
    available = available and seconds_per_tb <= 2_147_483_647
    return dict(computed_at=now, sampled_at=latest,
        status="AVAILABLE" if available else "INSUFFICIENT",
        coverage_seconds=int(coverage), sample_count=count,
        seconds_per_tb=max(1, round(seconds_per_tb)) if available else None,
        tb_per_hour=rate * 3600 / 8_000_000 if available else None)


def refresh(engine, now=None):
    """Statistics worker only: read the indexed time range and publish one row."""
    from app.main import RuntimeLaneMeasurement as Measurement

    now = now or datetime.now(timezone.utc)
    with engine.begin() as connection:
        if connection.dialect.name == "postgresql":
            connection.execute(text("SET LOCAL statement_timeout = '1s'"))
        lower = now - timedelta(seconds=WINDOW_SECONDS + MAX_GAP_SECONDS)
        rows = connection.execute(select(Measurement.observed_at, Measurement.aggregate_mbps)
            .where(Measurement.observed_at >= lower, Measurement.observed_at <= now)
            .order_by(Measurement.observed_at.desc(), Measurement.id.desc()).limit(MAX_SAMPLES)).all()
        values = estimate(reversed(rows), now)
        if connection.execute(summary.update().where(summary.c.id == 1).values(**values)).rowcount == 0:
            connection.execute(summary.insert().values(id=1, **values))


def read(session, now):
    """Only the singleton is read on the request path, for any reader mode."""
    row = session.execute(select(summary).where(summary.c.id == 1)).mappings().one_or_none()
    if row is None:
        return {"status": "INSUFFICIENT"}
    result = dict(row)
    result.pop("id")
    result["computed_at"] = utc(result["computed_at"])
    result["window_seconds"] = WINDOW_SECONDS
    if result["sampled_at"] is not None:
        result["sampled_at"] = utc(result["sampled_at"])
    if result["status"] == "AVAILABLE":
        expires = result["sampled_at"] + timedelta(seconds=STALE_SECONDS)
        result["valid_until"] = expires
        if now >= expires:
            result["status"] = "STALE"
    return result
