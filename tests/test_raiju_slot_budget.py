from types import SimpleNamespace

from app import raiju_multipart as mp


def host(_size=0):
    return SimpleNamespace(memory_available_bytes=12 << 30, memory_total_bytes=16 << 30,
                           effective_cap=16, factor=1)


def test_express_history_survives_settled_runs_and_respects_ceiling():
    from contextlib import nullcontext
    policy = mp.Parallelism(ceiling=4)
    for _ in range(2):
        mp.run(range(8), 64 << 20, host, lambda: None,
               lambda n: (b'x', {}, {}), lambda *_: None, None, lambda *_: None,
               admit_batch=lambda batch: nullcontext(len(batch)), policy=policy)
    assert len(policy.speeds) == 4 and policy.width == 4
    assert not mp.Parallelism().speeds
    for stamp in range(5):
        policy.observe(4, 0, stamp)
    assert policy.width == 2
    assert not mp._reserved and not mp._slots


def test_express_coalescing_is_bounded_and_never_delays_a_queued_peer(monkeypatch):
    import time
    from unittest.mock import Mock
    from threading import Condition
    change = Condition(mp._lock)
    change.wait = Mock()
    monkeypatch.setattr(mp, '_changed', change)
    monkeypatch.setattr(mp, '_active', 7)
    monkeypatch.setattr(mp, '_budget', mp.Budget())
    monkeypatch.setattr(mp, '_slots', 15)
    with mp.turn() as ticket:
        now = time.monotonic()
        assert mp._collect_peer_slot(ticket, 4, now)
        assert 0 < change.wait.call_args.args[0] <= .150
        assert not mp._collect_peer_slot(ticket, 4, now - .2)
        assert not mp._collect_peer_slot(ticket, 1, now)
        with mp.turn():
            assert not mp._collect_peer_slot(ticket, 4, now)
        monkeypatch.setattr(mp, '_slots', 14)
        assert not mp._collect_peer_slot(ticket, 4, now)
        cap = host()
        cap.load_ratio = .2
        with mp.window(4, 64 << 20, cap, ticket, recycle=True) as (count, _):
            assert count == 2
    assert change.wait.call_count == 1


def test_refresh_veto_does_not_cut_host_network_budget():
    import pytest
    from app.express_window_reservation import WindowUnavailable
    def fail(error):
        def copy(_):
            raise error
        with pytest.raises(type(error)):
            mp.run([1], 64 << 20, host, lambda: None, copy, None, None, None)
    start = mp.snapshot()
    fail(WindowUnavailable('NEW_INPUT'))
    fail(ConnectionError('network'))
    end = mp.snapshot()
    assert end['errors'] == start.get('errors', 0) + 1
    assert end['renewal_vetoes'] == start.get('renewal_vetoes', 0) + 1
    assert not end['occupied']


def test_receipts_and_occupancy():
    start = mp.snapshot()
    def save(*_):
        assert mp.snapshot()["occupied"] >= 1
    mp.run([1, 2], 64 << 20, host, lambda: None,
           lambda n: (b"abc", {}, {"download": .1}), save, None, lambda *_: None)
    end = mp.snapshot()
    assert end["bytes"] - start.get("bytes", 0) == 6
    assert end["download_ms"] - start.get("download_ms", 0) == 200
    assert end["occupied"] == end["waiting"] == end["reserved_bytes"] == 0


def test_fifo_divides_budget_among_contenders():
    with mp.participant(), mp.participant(), mp.participant(), mp.participant():
        with mp.turn() as first, mp.turn() as second:
            with mp.window(8, 64 << 20, host(), first) as count:
                assert count == 2
                with mp.window(8, 64 << 20, host(), second) as borrowed:
                    assert borrowed == 4
    assert mp.snapshot()["participants"] == 0


def test_peer_can_start_before_slow_part_finishes():
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from hashlib import sha256
    go = Event()
    digest = sha256()
    def copy(n):
        if n == 1:
            assert go.wait(5)
        return bytes([n]), {}, {"checksum": 0}
    def limited(size):
        cap = host()
        cap.effective_cap = 2
        return cap
    def transfer(numbers, save, checksum):
        mp.run(numbers, 64 << 20, limited, lambda: None, copy, save, checksum, lambda *_: None)
    ready = Event()
    with ThreadPoolExecutor(2) as pool:
        slow = pool.submit(transfer, [1, 2], lambda *_: ready.set(), digest)
        assert ready.wait(3)
        def peer(*_):
            assert mp.snapshot()["reserved_bytes"] == 3 * (160 << 20)
            go.set()
        transfer([3], peer, None)
        slow.result(timeout=5)
    assert digest.digest() == sha256(bytes([1, 2])).digest()
    assert mp._reserved == mp._slots == 0


def test_probes_require_stable_competition_and_measurable_gain():
    b = mp.Budget()
    def observe(sec, n, amount):
        b.observe(sec, n, b.limit, dict(bytes=amount * 10**9, errors=0))
    observe(0, 5, 0)
    observe(59, 6, 5)
    observe(60, 6, 6)
    assert b.limit == 16
    observe(119, 6, 11)
    assert b.limit == 20
    observe(179, 6, 17)
    assert b.limit == 16 and b.reason == "probe_reverted"
    observe(239, 6, 23)
    observe(299, 6, 31)
    observe(359, 6, 41)
    assert b.limit == 24


def test_retry_pressure_latency_and_pacing_prevent_growth():
    for signal, reason in [({"retries": 1}, "retry"), ({"paced_reads": 1}, "paced"),
                           ({"download_ms": 3000}, "latency"), ({}, "pressure")]:
        b = mp.Budget()
        b.observe(0, 8, 16, dict(bytes=0, errors=0))
        b.observe(60, 8, 16, dict(bytes=1000, errors=0, download_ms=500))
        b.observe(120, 8, 20, dict(bytes=2200, errors=0, **signal), pressure=not signal)
        assert b.reason == reason and b.limit <= 16


def test_multipart_smoothing_preserves_total_and_expires():
    import json
    from app.raiju_throughput import Sampler
    clock = [0]
    s = Sampler(lambda: clock[0])
    s.begin("1:1")
    clock[0] = 10
    s.accepted("1:1", 30_000_000, multipart=True)
    clock[0] = 30
    frame = s.sample()
    assert frame["mbps"] == json.loads(frame["rates"])["1:1"] == 8
    s.finish("1:1")
    s.begin("1:2")
    assert json.loads(s.sample()["rates"])["1:2"] == 0
    clock[0] = 40
    assert s.sample()["mbps"] == 0


def test_six_files_share_network_budget_without_exceeding_memory(monkeypatch):
    from contextlib import ExitStack
    b = mp.Budget()
    monkeypatch.setattr(mp, "_budget", b)
    cap = host()
    cap.load_ratio = .2
    with ExitStack() as stack:
        for _ in range(6):
            stack.enter_context(mp.participant())
        tickets = [stack.enter_context(mp.turn()) for _ in range(6)]
        widths = [stack.enter_context(mp.window(8, 64 << 20, cap, ticket, recycle=True))[0]
                  for ticket in tickets]
        assert widths == [3, 3, 3, 3, 2, 2]
        assert mp.snapshot()["occupied"] == 16
        cap.factor = .5
        with mp.window(8, 64 << 20, cap, recycle=True) as (count, _):
            assert not count
    assert not mp._reserved and not mp._slots


def test_budget_never_exceeds_32_or_drops_below_8():
    b = mp.Budget()
    for n in range(12):
        b.observe(n * 60, 16, b.limit, dict(bytes=n**2 * 100000000, errors=0))
    assert b.limit == 32
    for n in range(12, 20):
        b.observe(n * 60, 16, b.limit, dict(bytes=n**2 * 100000000, errors=n))
    assert b.limit == 8
