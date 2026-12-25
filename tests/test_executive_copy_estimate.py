import json
import os
from uuid import uuid4
from datetime import datetime, timezone

import pytest
from sqlalchemy import create_engine, select, text
from sqlalchemy.engine import make_url

from app import console_inventory_generations as inv, executive_copy_estimate as estimate


def profile(sizes, confirmed=()):
    result = {}
    for i, size in enumerate(sizes):
        payload = dict(b=size, t="TRANSFERRED" if i in confirmed else "DISCOVERED")
        estimate.add_band(result, estimate.band(size), inv._copy_profile_delta(payload, 1))
    return result, {field: sum(row[field] for row in result.values()) for field in estimate.FIELDS}


def test_calibration_respects_file_count_byte_floor_and_known_missing_data():
    size = 100 * 1024**2
    samples = [(100, 2.)] * 20 + [(size, 5.)] * 20 + [(size, float("nan"))]
    reference = estimate.calibrate(samples, [(800, 5)] * 20)
    assert reference["rates"] == {"0": 2., "2": size / 5.}
    values, totals = profile([100] * 100 + [size] * 10, confirmed=range(50))
    point = estimate.source_estimate(totals, values, reference)
    assert point == dict(remaining_seconds=31, total_seconds=51, preliminary=False)
    assert estimate.source_estimate(totals, {}, reference) is None
    assert estimate.source_estimate(totals, values, {}) is None
    assert estimate.source_estimate(dict(objects=0), None, {})["total_seconds"] == 0
    values, totals = profile([0, 0, 0])
    assert estimate.source_estimate(totals, values, reference)["total_seconds"] > 0


def test_read_keeps_only_source_estimates_that_match_the_published_inventory():
    engine = create_engine("sqlite://")
    estimate.metadata.create_all(engine)
    now = datetime.now(timezone.utc)
    empty = dict(remaining_seconds=0, total_seconds=0, preliminary=False)
    other = dict(remaining_seconds=30, total_seconds=90, preliminary=True)
    payload = dict(total_sources=2, covered_sources=2, **other, sources={
        "17": dict(generation="current", **empty), "18": dict(generation="old", **other)})
    with engine.begin() as c:
        c.execute(estimate.points.insert().values(project_id=7, tenant_id="t", checked_at=now,
                  computed_at=now, payload_json=json.dumps(payload)))
        result = estimate.read(c, "t", 7, dict(sources=[
            dict(source_id=17, inventory_generation="current"),
            dict(source_id=18, inventory_generation="new")]))
    assert result["sources"] == {"17": empty}
    assert result["remaining_seconds"] is None and result["total_seconds"] is None


def test_upgrade_backfill_compensates_updates_before_and_after_cursor():
    engine = create_engine("sqlite://")
    inv.metadata.create_all(engine)
    estimate.metadata.create_all(engine)
    legacy = dict(totals=dict.fromkeys(estimate.FIELDS, 0), storage_classes={})
    with engine.begin() as c:
        row = dict(tenant_id="t", generation="g", source_id=17, token="token",
                   discovery_generation=1, completed_at="2026-12-08", state="ACTIVE",
                   cursor_id=20, summary_json=inv._json(legacy))
        c.execute(inv.generations.insert().values(**row))
        c.execute(inv.heads.insert().values(tenant_id="t", source_id=17, active_generation="g",
                  active_token="token", requested_token="token", complete=True))
        items = {i: dict(s=17, b=i * 1024**2, k="STANDARD", t="DISCOVERED", i=str(i))
                 for i in (1, 2, 20)}
        inv._replace_members(c, "t", {"g": row}, {("g", i): value for i, value in items.items()})
        assert inv.backfill_copy_profile(c, "t", 1)
        inv.sync_objects(c, "t", {i: dict(items[i], c=True, t="VERIFIED") for i in (1, 20)})
        assert inv.backfill_copy_profile(c, "t", 5)
        assert not inv.backfill_copy_profile(c, "t", 5)
        summary = json.loads(c.scalar(select(inv.generations.c.summary_json)))
        expected, totals = profile([1024**2, 2 * 1024**2, 20 * 1024**2], confirmed=(0, 2))
        assert summary["copy_profile"] == expected
        assert summary["totals"] == totals
        assert "copy_profile" not in inv.published(c, "t", 17)


def test_postgres_inventory_page_keeps_size_bands_with_exact_compensation():
    url = os.getenv("RAIJIN_TEST_POSTGRES_URL")
    if not url:
        pytest.skip("Requires an isolated PostgreSQL test database")
    url = make_url(url)
    assert url.host in {"127.0.0.1", "localhost"} and url.database == "maintenance_test"
    schema = "executive_copy_test_" + uuid4().hex
    engine = create_engine(url)
    with engine.begin() as c:
        c.execute(text(f"CREATE SCHEMA {schema}"))
    try:
        with engine.begin() as c:
            c.exec_driver_sql(f"SET LOCAL search_path TO {schema}")
            inv.metadata.create_all(c)
            initial = dict(totals=dict.fromkeys(estimate.FIELDS, 0), storage_classes={}, copy_profile={})
            row = dict(tenant_id="t", generation="g", source_id=17, token="token",
                       discovery_generation=1, completed_at="2026-12-08", state="BUILDING",
                       cursor_id=0, summary_json=inv._json(initial))
            c.execute(inv.generations.insert().values(**row))
            p = dict(s=17, b=500, k="STANDARD", t="DISCOVERED", i="revision")
            inv._replace_members(c, "t", {"g": row}, {("g", 1): p})
            sizes = [2 * 1024**2, 200 * 1024**2]
            c.execute(inv.live.insert(), [
                dict(tenant_id="t", object_id=i, source_id=17,
                     payload_json=inv._json(dict(p, b=size, t="VERIFIED" if i == 2 else "DISCOVERED")))
                for i, size in enumerate(sizes, 1)])
            row = c.execute(select(inv.generations)).mappings().one()
            assert inv._copy_page_postgres(c, "t", 17, "g", row, 10) == 2
            summary = json.loads(c.scalar(select(inv.generations.c.summary_json)))
            values, totals = profile(sizes, confirmed=(1,))
            assert summary["copy_profile"] == values and summary["totals"] == totals
    finally:
        with engine.begin() as c:
            c.execute(text(f"DROP SCHEMA {schema} CASCADE"))
        engine.dispose()
