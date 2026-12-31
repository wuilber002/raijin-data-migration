"""Exercise the actual scheduler with tiny in-memory provider stand-ins."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
from threading import Barrier, Event, Lock
from time import monotonic
from types import SimpleNamespace

import pytest

from app import raiju_multipart as mp


def capacity(size):
    return SimpleNamespace(memory_available_bytes=12 << 30, memory_total_bytes=16 << 30,
                           effective_cap=16, factor=1, load_ratio=.2)


@pytest.mark.parametrize("workers", [5, 6, 8, 16])
def test_concurrent_files_progress_and_checkpoint_exactly_once(monkeypatch, workers):
    monkeypatch.setattr(mp, "_budget", mp.Budget())
    monkeypatch.setattr(mp, "_metrics", Counter())
    start, full, guard = Barrier(workers), Event(), Lock()
    calls, receipts = Counter(), Counter()
    parts = list(range(1, 25))
    deadline = monotonic() + 20

    def transfer(worker):
        digest = sha256()
        first = True

        def check():
            nonlocal first
            if first:
                first = False
                start.wait(timeout=10)
            if monotonic() > deadline:
                raise TimeoutError("multipart scheduler stopped making progress")

        def copy(number):
            with guard:
                calls[worker, number] += 1
                if sum(calls.values()) == 16:
                    full.set()
            assert full.wait(10), "initial network slots did not fill"
            return bytes([worker, number]), number, {"checksum": 0.0}

        def save(number, receipt):
            assert number == receipt
            with guard:
                receipts[worker, number] += 1

        mp.run(parts, 64 * mp.MIB, capacity, check, copy, save, digest, lambda *_: None)
        assert digest.digest() == sha256(b"".join(bytes([worker, n]) for n in parts)).digest()

    with ThreadPoolExecutor(workers) as pool:
        list(pool.map(transfer, range(workers)))
    assert calls == receipts == Counter((w, n) for w in range(workers) for n in parts)
    stats = mp.snapshot()
    assert stats["peak_slots"] == 16
    assert stats["parts"] == workers * len(parts)
    assert not any(stats[k] for k in ("occupied", "waiting", "participants", "reserved_bytes"))


def test_pressure_cooldown_recovery_and_idle_reset():
    policy = mp.Budget()
    counters = Counter()
    def tick(now, amount, pressure=False):
        counters["bytes"] += amount * mp.MIB
        policy.observe(now, 8, policy.limit, counters, pressure=pressure)
        return policy.limit, policy.reason

    assert tick(0, 0) == (16, "bootstrap")
    assert tick(60, 100) == (20, "probe")
    assert tick(120, 110) == (24, "probe")
    assert tick(180, 120, True) == (16, "pressure")
    assert tick(240, 130) == (16, "hold")
    assert tick(299, 120) == (16, "hold")
    assert tick(300, 10) == (20, "probe")
    assert tick(360, 131) == (16, "probe_reverted")
    assert tick(420, 130) == (16, "hold")
    assert tick(480, 130) == (20, "probe")
    assert tick(540, 150) == (24, "probe")
    assert tick(631, 0) == (16, "bootstrap")
    assert policy.baseline is None and policy.rate == 0


def test_no_growth_on_idle_or_continuously_paced_link():
    policy = mp.Budget()
    for n in range(30):
        policy.observe(n * 60, 16, 16, Counter(bytes=max(0, n - 5) * mp.MIB,
                                             paced_reads=max(0, n - 5)))
        assert policy.limit == 16
    assert policy.reason == "paced"
