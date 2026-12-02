"""Derived queue seeks compensate edits and advance clocks without dispatch."""

from datetime import datetime, timedelta, timezone

from sqlalchemy import create_engine, event, select

from app import console_queue_index as queue


def payload(identity, state="READY", **values):
    return {"queue_version": 1, "s": 1, "w": 2, "object_id": identity,
            "t": state, "b": 100, "priority_score": 10, **values}


def test_candidate_order_boundaries_compensation_and_timed_eligibility():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    queue.metadata.create_all(engine)
    now = datetime.now(timezone.utc)
    future = now+timedelta(minutes=1)
    old = now-timedelta(hours=1)
    def sync(connection, changes):
        queue.sync(connection, "tenant", {("transfer_queue_items", identity): row for identity, row in changes.items()}, now)
    with engine.begin() as connection:
        sync(connection, {
            1: payload(1, available_at=old.isoformat()),
            2: payload(2, available_at=now.isoformat(), fact_expires_at=future.isoformat()),
            3: payload(3, "RETRY_WAIT", retry_at=future.isoformat(), priority_score=100),
            4: payload(4, "FAILED", retry_at=future.isoformat(), priority_score=200),
        })
        assert queue.candidate(connection, "tenant", 2)["entity_id"] == 2
        assert queue.candidate(connection, "foreign", 2) is None
        assert queue.boundary(connection, "tenant", "source", 1, "available_at", queue.WAITING) == old
        assert queue.advance_due(connection, "tenant", now, 20) == []
        assert len(queue.advance_due(connection, "tenant", future, 1)) == 1
        assert queue.candidate(connection, "tenant", 2)["entity_id"] == 3
        assert queue.advance_due(connection, "tenant", future, 20) == []  # FAILED is never eligible
        sync(connection, {3: payload(3, "LEASED"), 2: payload(2, "SUCCEEDED")})
        assert queue.candidate(connection, "tenant", 2)["entity_id"] == 1
        assert len(list(connection.execute(select(queue.positions)))) == 3
        sync(connection, {1: None})
        assert queue.candidate(connection, "tenant", 2) is None
    engine.dispose()


def test_numeric_contract_does_not_persist_keys_tokens_errors_and_version_gates_cells():
    at = datetime.now(timezone.utc)
    encoded = queue.encode({"object_id": 3, "project_id": 7,
        "preemption_successor_item_id": 4, "lease_token": "secret", "decision_reason": "provider error",
        "object_key": "private-key", "available_at": at})
    assert set(encoded) == {"queue_version", "object_id", "project_id", "handoff", "available_at"}
    assert queue.extra_contributions({"s": 1, "w": 2, "t": "READY", "b": 5}) == {}
    contributions = queue.extra_contributions({**encoded, "s": 1, "w": 2, "t": "LEASED", "b": 5})
    assert contributions[("queue-project", 7, "queue:LEASED")] == {"objects": 1, "bytes": 5, "handoff": 1}
    assert contributions[("source", 1, "priority:NORMAL")] == {"objects": 1}


def test_lookups_are_limited_and_sqlite_uses_candidate_index_without_sort():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    queue.metadata.create_all(engine)
    statements = []
    def capture(_c, _cur, sql, *_args):
        statements.append(sql.lower())
    event.listen(engine, "before_cursor_execute", capture)
    with engine.connect() as connection:
        queue.candidate(connection, "t", 1)
        queue.boundary(connection, "t", "wave", 1, "available_at", {"READY", "AVAILABLE"})
        plan = list(connection.exec_driver_sql("EXPLAIN QUERY PLAN SELECT entity_id FROM console_queue_positions "
            "WHERE tenant_id='t' AND wave_id=1 AND eligible=1 ORDER BY priority_score DESC,expires_unknown,expires_at,available_at,entity_id LIMIT 1"))
    assert "ix_console_queue_candidate" in str(plan)
    assert "TEMP B-TREE" not in str(plan)
    assert all("limit" in sql for sql in statements if sql.startswith("select"))
    assert not any("count(" in sql or "sum(" in sql for sql in statements)
    engine.dispose()
