"""Check production wave page inputs without requesting any cloud operations."""
from datetime import datetime, timedelta, timezone

from sqlalchemy import event, select, text
import pytest

from app import main as m, source_wave_statistics as stats
from test_restored_transfer_priority import session, queued


def test_small_wave_ignores_large_terminal_queue_history(session):
    source, wave, obj, _ = queued(session, 'terminal-queue-history')
    # Old queue receipts may remain after their objects moved out of the wave.
    # They must not consume the bounded active-queue envelope or force a sort.
    session.execute(m.ObjectRecord.__table__.insert(), [
        dict(id=1000+i, source_id=source.id, object_key=f'history-{i}', size_bytes=1,
             state='TRANSFERRED', storage_class='STANDARD')
        for i in range(stats.SMALL_WAVE_LIMIT+1)])
    session.execute(m.TransferQueueItem.__table__.insert(), [
        dict(source_id=source.id, project_id=source.migration_project_id, wave_id=wave.id,
             object_id=1000+i, size_bytes=1, state='TRANSFERRED')
        for i in range(stats.SMALL_WAVE_LIMIT+1)])
    session.commit()
    statements = []
    def capture(_c, _cursor, sql, *_args):
        statements.append(sql.lower())
    event.listen(session.bind, 'before_cursor_execute', capture)
    try:
        with session.bind.connect() as connection:
            point = stats.measure(connection, wave)
    finally:
        event.remove(session.bind, 'before_cursor_execute', capture)
    assert point['objects'] == 1 and point['available'] == 1
    query = next(sql for sql in statements if 'from transfer_queue_items' in sql)
    assert 'transfer_queue_items.state in' in query
    assert 'order by transfer_queue_items.state, transfer_queue_items.id' in query
    assert 'limit' in query and 'count(' not in query and 'sum(' not in query


def test_background_point_and_pending_expiry(session):
    source, wave, obj, item = queued(session, "operational", restored=True)
    now = m.utcnow()
    obj.restore_expires_at = now + timedelta(hours=8)
    obj.transfer_elapsed_seconds = 7
    item.state = "RETRY_WAIT"
    session.add(m.ObjectRecord(source_id=source.id, wave_id=wave.id, object_key="done", size_bytes=9,
        state="VERIFIED", restore_requested_at=now-timedelta(days=1), restored_at=now,
        restore_expires_at=now, transfer_elapsed_seconds=8))
    session.commit()
    stats.advance(session.get_bind(), now=now)
    metric = session.scalar(select(stats.points.c.metrics))
    assert (metric["objects"], metric["bytes"], metric["transferred_bytes"]) == (2, 10, 9)
    assert metric["work_seconds"] == 15 and metric["retry"] == 1 and metric["available"] == 0
    expiry = datetime.fromisoformat(metric["expires_at"])
    if expiry.tzinfo is None:  # SQLite returns naive UTC for this aggregate.
        expiry = expiry.replace(tzinfo=timezone.utc)
    assert expiry == now + timedelta(hours=8)
    assert metric["completed_at"]
    obj.restored_at = None
    obj.state = "FAILED"
    wave.status = "FAILED"
    session.commit()
    stats.advance(session.get_bind(), now=now+timedelta(seconds=1))
    metric = session.scalar(select(stats.points.c.metrics))
    assert metric["completed_at"] is None and metric["failed_objects"] == 1


def test_page_reads_only_owned_metadata_and_points(session):
    source, wave, obj, item = queued(session, "bounded")
    item.state = "LEASED"
    config = m.WaveCreationConfiguration(source_id=source.id, mode="manual",
        parameters_json='{"description":"old","current_description":"new"}')
    session.add(config)
    session.flush()
    wave.creation_configuration_id = config.id
    session.commit()
    page = lambda: m.list_wave_heads(source.id, session, limit=10, page=1)[0]
    pending = page()
    assert pending["statistics"] == "PENDING" and "bytes" not in pending
    session.commit()
    stats.advance(session.get_bind())
    statements = []
    event.listen(session.get_bind(), "before_cursor_execute",
        lambda conn, cursor, statement, *args: statements.append(statement.lower()))
    point = page()
    assert point["statistics"] == "CURRENT" and point["is_transferring"]
    assert point["configuration_description"] == "new" and point["transferred_bytes"] == 0
    assert len(statements) <= 3
    assert not any("from objects" in sql or "transfer_queue_items" in sql for sql in statements)
    wave.status = "PAUSED"
    session.commit()
    stale = page()
    assert stale["statistics"] == "STALE" and not stale["is_transferring"]
    assert stale["observed_at"] == point["observed_at"] and stale["status"] == "PAUSED"
    session.execute(stats.points.update().values(source_id=source.id+1))
    assert page()["statistics"] == "PENDING"


@pytest.mark.parametrize("changed", [False, True])
def test_deferred_measurement_retains_current_pending_backoff(session, monkeypatch, changed):
    _, wave, _, _ = queued(session, "pending")
    now = m.utcnow()
    engine = session.get_bind()
    assert stats.advance(engine, now=now) == "UPDATED"
    if changed:
        wave.status = "PAUSED"
        session.commit()

    def pending(_connection, _wave):
        raise stats.StatisticsPending("Bounded evidence unavailable")

    monkeypatch.setattr(stats, "measure", pending)
    assert stats.advance(engine, now=now+timedelta(seconds=31)) == "DEFERRED"
    row = session.execute(select(stats.points)).mappings().one()
    due = row["next_check"]
    if due.tzinfo is None:
        due = due.replace(tzinfo=timezone.utc)
    assert due == now+timedelta(seconds=91) and row["failures"] == 1
    assert (row["metrics"] is None) is changed
    assert (row["observed_at"] is None) is changed
    assert stats.advance(engine, now=now+timedelta(seconds=32)) is None


def test_postgres_timeout_keeps_previous_point_and_defers_retry(session, monkeypatch):
    if session.get_bind().dialect.name != "postgresql":
        pytest.skip("PostgreSQL statement timeout")
    source, wave, _, _ = queued(session, "timeout")
    now = m.utcnow()
    engine = session.get_bind()
    assert stats.advance(engine, now=now) == "UPDATED"

    def timeout(connection, selected):
        assert selected.id == wave.id
        connection.execute(text("SET LOCAL statement_timeout='20ms'"))
        connection.execute(text("SELECT pg_sleep(0.1)"))

    monkeypatch.setattr(stats, "measure", timeout)
    assert stats.advance(engine, now=now+timedelta(seconds=31)) == "DEFERRED"
    assert stats.advance(engine, now=now+timedelta(seconds=32)) is None
    row = m.list_wave_heads(source.id, session, limit=10, page=1)[0]
    assert row["statistics"] == "STALE" and row["observed_at"] == now
    assert row["objects"] == 1 and row["available"] == 1
    assert session.scalar(select(stats.points.c.failures)) == 1
