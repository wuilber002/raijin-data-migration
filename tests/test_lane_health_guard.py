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


def test_multipart_meter_tracks_partial_tail_and_failure(session):
    from app.raiju_multipart import snapshot
    clock = [0]
    sampler = m.raiju_throughput.Sampler(lambda: clock[0])
    sampler.begin("1:2")
    sampler.begin("2:3")
    sampler.multipart("1:2", 64)
    clock[0] = 30
    with sampler.copying_part("1:2", 64):
        with pytest.raises(RuntimeError):
            with sampler.copying_part("1:2", 7):
                row = sampler.sample()
                raise RuntimeError("upload failed")
        assert json.loads(sampler.sample()["rates"])["_parts"]["1:2"]["active"] == 1
    assert json.loads(sampler.sample()["rates"])["_parts"]["1:2"]["inflight_bytes"] == 0
    sampler.finish("1:2")
    assert "_parts" not in json.loads(sampler.sample()["rates"])
    row["rates"] = json.dumps(dict(json.loads(row["rates"]), _multipart=snapshot()))
    m.raiju_throughput.persist(session, row)
    now = row["observed_at"]
    frame = m.current_lane_rate(session, now)
    gauge = dict(active=2, part_bytes=64, inflight_bytes=71)
    assert frame["transfer_multipart"]["workers"] == {"1:2": gauge}
    assert set(frame["transfer_worker_rates"]) == {"1:2", "2:3"}
    assert not m.current_lane_rate(session, now + timedelta(seconds=16))["transfer_multipart"]
    assert diagnostic_evidence.display_frames(session, now)["rows"][0]["valid"]


def test_bundle_attempt_evidence_stays_out_of_live_rates(session):
    clock = [0]
    sampler = m.raiju_throughput.Sampler(lambda: clock[0])
    sampler.begin('123456:987654', wave_id=153, source_id=71, size_bytes=100)
    clock[0] = 20
    sampler.accepted('123456:987654', 64, multipart=True)
    clock[0] = 32
    row = sampler.sample()
    m.raiju_throughput.persist(session, row)
    frame = m.current_lane_rate(session, row['observed_at'])
    assert list(frame['transfer_worker_rates']) == ['123456:987654']
    worker = diagnostic_evidence.display_frames(session, row['observed_at'])['rows'][0]['workers'][0]
    assert worker == dict(attempt=1, wave_id=153, source_id=71, size_bytes=100,
                          accepted_bytes=64, window_bytes=64, idle_ms=12000, mbps=0.0)
    sampler.finish('123456:987654')
    assert '_context' not in json.loads(sampler.sample()['rates'])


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
