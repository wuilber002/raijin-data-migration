from datetime import timedelta
import json
from concurrent.futures import ThreadPoolExecutor
import time
import pytest
from sqlalchemy import text

from app import main as m, diagnostic_evidence
from test_restored_transfer_priority import session


def test_bundle_separates_slot_evidence_and_rejects_unknown_keys(session):
    from app.raiju_multipart import snapshot
    now = m.utcnow()
    lane = snapshot()
    for n, data in enumerate([lane, dict(lane, private="not-exported")]):
        m.raiju_throughput.persist(session, dict(observed_at=now - timedelta(seconds=n),
            mbps=8, rates=json.dumps({"1:1": 8, "_multipart": data, "_window": 30})))
    frame = m.current_lane_rate(session, now)
    assert frame["transfer_worker_rates"] == {"1:1": 8}
    assert frame["transfer_live_window_seconds"] == 30
    rows = diagnostic_evidence.display_frames(session, now)["rows"]
    assert rows[0]["valid"] and rows[0]["multipart"] == lane
    assert not rows[1]["valid"] and "not-exported" not in str(rows)


def test_stall_is_per_attempt_and_expires(session):
    clock = [0]
    sampler = m.raiju_throughput.Sampler(lambda: clock[0])
    sampler.begin("1:1")
    sampler.begin("2:1")
    clock[0] = 119
    sampler.accepted("2:1", 1000000)
    assert "_health" not in json.loads(sampler.sample()["rates"])
    clock[0] = 120
    row = sampler.sample()
    m.raiju_throughput.persist(session, row)
    now = row["observed_at"]
    frame = m.current_lane_rate(session, now)
    assert frame["transfer_health"]["stalled"] == 1
    assert len(frame["transfer_worker_rates"]) == 2
    assert frame["transfer_live_mbps"] > 0
    assert diagnostic_evidence.display_frames(session, now)["rows"][0]["valid"]
    assert not m.current_lane_rate(session, now + timedelta(seconds=16))["transfer_health"]
    sampler.accepted("1:1", 1)
    assert "_health" not in json.loads(sampler.sample()["rates"])
    sampler.finish("1:1")
    sampler.finish("2:1")
    clock[0] += 130
    sampler.begin("1:2")
    assert "_health" not in json.loads(sampler.sample()["rates"])


def test_real_blocking_alert_clears(session, monkeypatch):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip("PostgreSQL lock evidence")
    lane = m.raiju_throughput
    monkeypatch.setattr(lane, "BLOCK_SECONDS", 0)
    engine = session.bind
    with engine.begin() as db:
        db.execute(text('CREATE TABLE guard_lock (n int)'))
        db.execute(text('INSERT INTO guard_lock VALUES (1)'))

    def wait():
        with engine.begin() as db:
            db.execute(text("SET LOCAL application_name='raiju'"))
            db.execute(text("SET LOCAL lock_timeout='8s'"))
            db.execute(text('UPDATE guard_lock SET n=2'))

    def sample():
        lane.persist(session, dict(observed_at=m.utcnow(), mbps=0, rates='{}'))
        return m.current_lane_rate(session, m.utcnow())['transfer_health']

    with ThreadPoolExecutor(1) as pool, engine.connect() as blocker:
        blocker.execute(text('SELECT * FROM guard_lock FOR UPDATE'))
        future = pool.submit(wait)
        for _ in range(25):
            if sample().get('blocked'):
                break
            time.sleep(.05)
        else:
            pytest.fail("missing lock alert")
        blocker.rollback()
        future.result()
        assert not sample().get('blocked')
