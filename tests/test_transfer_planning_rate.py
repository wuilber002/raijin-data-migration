from datetime import datetime, timedelta, timezone

from fastapi import Response
import pytest
from sqlalchemy import create_engine, event, inspect, text
from sqlalchemy.orm import Session

from app import main, transfer_planning_rate as planning
from app.production_migrations import PRODUCTION_SCHEMA_VERSION, migrate


NOW = datetime(2026, 12, 24, 16, tzinfo=timezone.utc)


def test_rate_is_time_weighted_in_decimal_tb_and_excludes_unknown_intervals():
    rows = [(NOW - timedelta(seconds=age), mbps) for age, mbps in (
        (3600, 1600), (160, 800), (140, 800), (120, 800), (100, 800),
        (80, 800), (60, 800), (20, 1600), (-20, 9999),
    )]
    result = planning.estimate(rows, NOW)
    assert result["status"] == "AVAILABLE"
    assert result["sample_count"] == 6 and result["coverage_seconds"] == 140
    assert result["seconds_per_tb"] == 7778
    assert result["tb_per_hour"] == pytest.approx(((100 * 800 + 40 * 1600) / 140) * 3600 / 8_000_000)


def test_window_clips_earliest_interval_and_requires_observed_coverage():
    cutoff = NOW - timedelta(hours=6)
    rows = [(cutoff + timedelta(seconds=offset), 1000) for offset in (-20, 10, 30, 50, 70, 90, 110)]
    assert planning.estimate(rows, NOW)["status"] == "INSUFFICIENT"
    result = planning.estimate([*rows, (cutoff + timedelta(seconds=130), 1000)], NOW)
    assert result["coverage_seconds"] == 130
    assert result["seconds_per_tb"] == 8000


def test_request_reads_global_planning_singleton_and_latest_lane_sample(monkeypatch):
    engine = create_engine("sqlite://")
    samples = main.RuntimeLaneMeasurement.__table__
    samples.create(engine)
    main.raiju_throughput.points.create(engine)
    planning.summary.create(engine)
    monkeypatch.setattr(main, "utcnow", lambda: NOW)
    payload = {"activity": {"transfer_live_mbps": 700}}
    monkeypatch.setattr(main, "operations_overview", lambda *args: dict(payload))
    with Session(engine) as session:
        assert planning.read(session, NOW) == {"status": "INSUFFICIENT"}
    with engine.begin() as connection:
        connection.execute(samples.insert(), [
            {"observed_at": NOW - timedelta(seconds=age), "aggregate_mbps": 800, "active_workers": 2}
            for age in range(140, 0, -20)
        ])
    planning.refresh(engine, NOW)
    planning.refresh(engine, NOW)
    queries = []
    event.listen(engine, "before_cursor_execute", lambda *args: queries.append(args[2]))
    with Session(engine) as session:
        response = main.operations_route(None, session)
        assert response["activity"]["transfer_live_mbps"] == 800
        assert response["activity"]["transfer_live_window_seconds"] is None
        rate = response["activity"]["transfer_planning_rate"]
        assert rate["status"] == "AVAILABLE" and rate["seconds_per_tb"] == 10_000
        assert rate["valid_until"] == NOW + timedelta(seconds=280)
        assert len(queries) == 3 and "runtime_transfer_planning_rate" in queries[0]
        assert "raiju_display_samples" in queries[1] and "LIMIT" in queries[1]
        assert "runtime_lane_measurements" in queries[2] and "LIMIT" in queries[2]
        assert main.operations_route(None, session, project_id=3) == payload
        assert len(queries) == 3
        assert planning.read(session, rate["valid_until"])["status"] == "STALE"
        waiting = Response(status_code=202)
        monkeypatch.setattr(main, "operations_overview", lambda *args: waiting)
        assert main.operations_route(None, session) is waiting
        assert len(queries) == 4


def test_additive_migration_upgrades_existing_schema():
    engine = create_engine("sqlite://")
    migrate(engine, main.Base.metadata)
    planning.summary.drop(engine)
    with engine.begin() as connection:
        connection.execute(text("DELETE FROM raijin_schema_revisions WHERE version >= 163"))
    assert migrate(engine, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    assert inspect(engine).has_table(planning.summary.name)
    assert migrate(engine, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION


def test_express_request_trace_migration_preserves_legacy_reservation():
    from app.express_window_reservation import part_requests, reservation
    engine = create_engine("sqlite://")
    migrate(engine, main.Base.metadata)
    part_requests.drop(engine)
    previous_hold = dict(id=1, token="a" * 32, item_id=7, lease_token="old",
                         part_count=1, reserved_bytes=4, valid_until=NOW)
    with engine.begin() as connection:
        connection.execute(text("DELETE FROM raijin_schema_revisions WHERE version >= 165"))
        connection.execute(reservation.insert().values(**previous_hold))
    assert migrate(engine, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    assert inspect(engine).has_table(part_requests.name)
    with engine.connect() as connection:
        assert connection.execute(reservation.select()).one().token == previous_hold["token"]
        assert connection.execute(part_requests.select()).first() is None
