"""Check production wave page inputs without requesting any cloud operations."""
from datetime import timedelta

from sqlalchemy import event, select

from app import main as m, source_wave_statistics as stats
from test_restored_transfer_priority import session, queued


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
    assert metric["expires_at"].startswith((now + timedelta(hours=8)).isoformat()[:19])
    assert metric["completed_at"]
    obj.restored_at = None
    obj.state = "FAILED"
    wave.status = "FAILED"
    session.commit()
    stats.advance(session.get_bind(), now=now+timedelta(seconds=1))
    metric = session.scalar(select(stats.points.c.metrics))
    assert metric["completed_at"] is None and metric["failed_objects"] == 1
