"""Bounded preparation of advisory copy durations for executive summaries."""

import json
import math
import time
from datetime import datetime, timedelta, timezone
from statistics import median

from sqlalchemy import BigInteger, Column, DateTime, Integer, MetaData, String, Table, Text, select, text


LIMITS = (1024**2, 16 * 1024**2, 256 * 1024**2)
FIELDS = ("objects", "bytes", "confirmed_objects", "confirmed_bytes")
HISTORY_DAYS = 14
MIN_SAMPLES = 20
MAX_SAMPLES = 12000
MAX_SOURCES = 5000
PAGE_SIZE = 1000
metadata = MetaData()
calibration = Table("executive_copy_calibration", metadata,
    Column("id", Integer, primary_key=True, autoincrement=False),
    Column("checked_at", DateTime(timezone=True), nullable=False),
    Column("profile_json", Text, nullable=False))
points = Table("executive_copy_estimates", metadata,
    Column("project_id", BigInteger, primary_key=True, autoincrement=False),
    Column("tenant_id", String(64), nullable=False),
    Column("checked_at", DateTime(timezone=True), nullable=False),
    Column("computed_at", DateTime(timezone=True), nullable=False),
    Column("payload_json", Text, nullable=False))
profile_turn = Table("executive_copy_profile_turn", metadata,
    Column("tenant_id", String(64), primary_key=True),
    Column("source_id", BigInteger, nullable=False))


def band(size):
    return str(sum(size > limit for limit in LIMITS))


def band_sql(size):
    # Only used with an internal SQL expression, never user input.
    return "CASE " + " ".join(f"WHEN {size}<={limit} THEN '{i}'"
                              for i, limit in enumerate(LIMITS)) + " ELSE '3' END"


def add_band(profile, bucket, values):
    counts = profile.setdefault(bucket, dict.fromkeys(FIELDS, 0))
    for field in FIELDS:
        counts[field] += int(values[field])
    if not any(counts.values()):
        del profile[bucket]


def valid_profile(totals, profile):
    if not isinstance(profile, dict) or set(profile) - {"0", "1", "2", "3"}:
        return False
    for row in profile.values():
        if (not isinstance(row, dict) or any(type(row.get(field)) is not int or row[field] < 0 for field in FIELDS)
                or row["confirmed_objects"] > row["objects"] or row["confirmed_bytes"] > row["bytes"]):
            return False
    return all(sum(row[field] for row in profile.values()) == totals[field] for field in FIELDS)


def calibrate(samples, lane_samples):
    """Median per-file time for small files, median bandwidth for large files."""
    groups = {str(i): [] for i in range(4)}
    for size, elapsed in samples:
        if size < 0 or not elapsed or not math.isfinite(elapsed) or elapsed < .001:
            continue
        bucket = band(size)
        groups[bucket].append(elapsed if int(bucket) < 2 else size / elapsed)
    lane = sorted((rate * 125_000, int(workers)) for rate, workers in lane_samples
                  if rate and math.isfinite(rate) and 0 < rate <= 1_000_000 and workers > 0)
    if len(lane) < MIN_SAMPLES:
        return {}
    # Conservative reference for the shared lane, independent of any project.
    bandwidth = lane[(len(lane) - 1) // 4][0]
    slots = sorted(workers for _, workers in lane)[(len(lane) - 1) // 4]
    return {"bandwidth": bandwidth, "slots": slots,
            "rates": {key: median(values) for key, values in groups.items() if len(values) >= MIN_SAMPLES}}


def source_estimate(totals, profile, reference):
    if totals["objects"] == 0:
        return {"remaining_seconds": 0, "total_seconds": 0, "preliminary": False}
    if not reference or not valid_profile(totals, profile):
        return None
    bandwidth, slots = reference["bandwidth"], reference["slots"]
    rates = reference["rates"]
    total = remaining = 0.
    preliminary = False
    for bucket, counts in profile.items():
        if not counts["objects"]:
            continue
        small = int(bucket) < 2
        rate = rates.get(bucket)
        preliminary |= rate is None

        def duration(count, size):
            if not count:
                return 0.
            byte_floor = size / bandwidth
            # Band and link are competing constraints, not additive penalties.
            worker_time = ((count * (rate or 1.25)) if small else
                size / rate if rate else 0.) / slots
            return max(byte_floor, worker_time)

        total += duration(counts["objects"], counts["bytes"])
        remaining += duration(counts["objects"] - counts["confirmed_objects"],
                              counts["bytes"] - counts["confirmed_bytes"])
    return {"remaining_seconds": math.ceil(remaining), "total_seconds": math.ceil(total),
            "preliminary": preliminary}


def _utc(value):
    return value if value.tzinfo else value.replace(tzinfo=timezone.utc)


def _reference(connection, now):
    from app.main import ObjectRecord as Object, RuntimeLaneMeasurement as Lane
    row = connection.execute(select(calibration).where(calibration.c.id == 1)).mappings().first()
    previous = json.loads(row["profile_json"]) if row else {}
    if row and now - _utc(row["checked_at"]) < timedelta(minutes=15):
        return previous if previous.get("valid_until", "") > now.isoformat() else {}
    since = now - timedelta(days=HISTORY_DAYS)
    # Limit before filtering by state and elapsed to keep this an index walk,
    # even on deployments that have no usable completion timings yet.
    recent = select(Object.size_bytes, Object.transfer_elapsed_seconds, Object.state).where(
        Object.transferred_at >= since, Object.transferred_at <= now
    ).order_by(Object.transferred_at.desc()).limit(MAX_SAMPLES).subquery()
    samples = connection.execute(select(recent.c.size_bytes, recent.c.transfer_elapsed_seconds).where(
        recent.c.state.in_(("TRANSFERRED", "VERIFIED")))).all()
    lane = connection.execute(select(Lane.aggregate_mbps, Lane.active_workers, Lane.observed_at).where(
        Lane.observed_at >= since, Lane.observed_at <= now
    ).order_by(Lane.observed_at.desc()).limit(1200)).all()
    result = calibrate(samples, ((rate, workers) for rate, workers, _ in lane))
    if result:
        # Hysteresis on the common rate and established band observations;
        # newly measured bands can replace a fallback immediately.
        def damp(value, old):
            if not old or abs(value / old - 1) >= .15:
                return value
            return old
        result["bandwidth"] = damp(result["bandwidth"], previous.get("bandwidth"))
        for key, rate in result["rates"].items():
            result["rates"][key] = damp(rate, previous.get("rates", {}).get(key))
        last = next(stamp for rate, workers, stamp in lane if rate and math.isfinite(rate)
                    and 0 < rate <= 1_000_000 and workers > 0)
        result["valid_until"] = (_utc(last) + timedelta(days=HISTORY_DAYS)).isoformat()
    values = dict(checked_at=now, profile_json=json.dumps(result, sort_keys=True))
    if row:
        connection.execute(calibration.update().where(calibration.c.id == 1).values(**values))
    else:
        connection.execute(calibration.insert().values(id=1, **values))
    return result


def _project(connection, tenant, project_id, reference):
    from app import console_inventory_generations as inv
    from app.main import Source
    head, gen = inv.heads, inv.generations
    rows = connection.execute(select(Source.id, head.c.active_generation, head.c.requested_token,
        head.c.active_token, head.c.paused, head.c.building_generation, head.c.rebuild_requested,
        gen.c.summary_json).select_from(Source.__table__.outerjoin(head,
        (head.c.source_id == Source.id) & (head.c.tenant_id == tenant)).outerjoin(gen,
        (gen.c.tenant_id == tenant) & (gen.c.generation == head.c.active_generation)))
        .where(Source.migration_project_id == project_id).order_by(Source.id).limit(MAX_SOURCES + 1)).mappings()
    result = dict(total_sources=0, covered_sources=0, preliminary=False, remaining_seconds=0,
                  total_seconds=0, sources={})
    for row in rows:
        result["total_sources"] += 1
        if result["total_sources"] > MAX_SOURCES:
            return None
        if (not row["summary_json"] or row["active_token"] != row["requested_token"]
                or row["paused"] or row["building_generation"] or row["rebuild_requested"]):
            continue
        summary = json.loads(row["summary_json"])
        value = source_estimate(summary["totals"], summary.get("copy_profile"), reference)
        if value is None:
            continue
        result["sources"][str(row["id"])] = {"generation": row["active_generation"], **value}
        result["covered_sources"] += 1
        result["preliminary"] |= value["preliminary"]
        for field in ("remaining_seconds", "total_seconds"):
            result[field] += value[field]
    if result["total_sources"] and not result["covered_sources"]:
        result.update(remaining_seconds=None, total_seconds=None)
    return result


def advance(engine, *, now=None):
    """One project, plus small resumable pages; never runs on a web request."""
    from app import console_inventory_generations as inv, console_read_models as rm
    from app.main import MigrationProject as Project
    now = now or datetime.now(timezone.utc)
    if rm.generation_context.slot() != 1:
        return
    with rm.projection_transaction(engine) as connection:
        if connection.dialect.name == "postgresql":
            connection.execute(text("SET LOCAL statement_timeout = '750ms'"))
            connection.execute(text("SET LOCAL lock_timeout = '100ms'"))
        if not rm._lock(connection):
            return
        current = rm.state(connection)
        if not current["capture_enabled"] or current["state"] == "SUSPENDED":
            return
        tenant = current["tenant_id"]
        deadline = time.monotonic() + .25
        try:
            with connection.begin_nested():
                for _ in range(4):
                    if time.monotonic() >= deadline or not inv.backfill_copy_profile(connection, tenant, PAGE_SIZE):
                        break
        except Exception as error:
            print(f"executive copy profile backfill failed: {rm.safe_error_code(error)}", flush=True)
        latest = points.c.checked_at
        project = connection.execute(select(Project.id, points.c.project_id, points.c.tenant_id,
            points.c.payload_json, points.c.computed_at).outerjoin(points,
            points.c.project_id == Project.id).where((points.c.tenant_id != tenant) | latest.is_(None)
            | (latest <= now - timedelta(seconds=30)))
            .order_by(latest.asc().nulls_first(), Project.id).limit(1)).first()
        if not project:
            return
        reference = _reference(connection, now)
        estimate = _project(connection, tenant, project[0], reference)
        encoded = json.dumps(estimate, sort_keys=True)
        unchanged = project.tenant_id == tenant and project.payload_json == encoded
        values = dict(tenant_id=tenant, checked_at=now, payload_json=encoded,
                      computed_at=project.computed_at if unchanged else now)
        if project[1] is not None:
            connection.execute(points.update().where(points.c.project_id == project[0]).values(**values))
        else:
            connection.execute(points.insert().values(project_id=project[0], **values))


def read(connection, tenant, project_id, executive):
    """Read one small point; fence against the inventory generations on screen."""
    row = connection.execute(select(points.c.payload_json, points.c.checked_at, points.c.computed_at).where(
        points.c.tenant_id == tenant, points.c.project_id == project_id)).first()
    sources = executive["sources"]
    available = {s["source_id"]: s.get("inventory_generation") for s in sources
                 if s.get("inventory_generation")
                 and s.get("summary", {}).get("state", "AVAILABLE") == "AVAILABLE"}
    empty = dict(total_sources=len(sources), covered_sources=0, preliminary=False,
                 remaining_seconds=None, total_seconds=None, sources={})
    if row is None:
        return empty
    estimate = json.loads(row.payload_json)
    if estimate is None or estimate["total_sources"] != len(sources):
        return empty
    prepared = estimate.pop("sources")
    source_points = {identity: {field: item[field] for field in
                     ("remaining_seconds", "total_seconds", "preliminary")}
                     for identity, item in prepared.items()
                     if available.get(int(identity)) == item["generation"]}
    if len(source_points) != len(prepared):
        # Keep the aggregate fenced. Independently matched sources can
        # still display their persisted estimates during a rediscovery.
        return dict(empty, sources=source_points)
    estimate["sources"] = source_points
    estimate["computed_at"] = _utc(row.computed_at).isoformat()
    estimate["stale"] = (executive.get("read_model", {}).get("availability") == "STALE"
                         or datetime.now(timezone.utc) - _utc(row.checked_at) >= timedelta(minutes=5))
    return estimate


def read_published_sources(connection, project_id, executive):
    """Reuse the tenant of the executive point read in this transaction."""
    from app import console_read_models as rm
    cached = connection.info.get("console_generation_control")
    if cached is None or cached[:2] != (connection.get_transaction(), rm.generation_context.slot()):
        return {}
    return read(connection, cached[2]["tenant_id"], project_id, executive)["sources"]
