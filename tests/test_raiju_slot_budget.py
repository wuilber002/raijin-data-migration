from types import SimpleNamespace

from app import raiju_multipart as mp


def host(_size=0):
    return SimpleNamespace(memory_available_bytes=12 << 30, memory_total_bytes=16 << 30,
                           effective_cap=16, factor=1)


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
    assert b.limit == 24
