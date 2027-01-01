"""Exercise the actual scheduler with tiny in-memory provider stand-ins."""
from collections import Counter
from contextlib import nullcontext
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


@pytest.mark.parametrize("workers", [5, 6, 7, 8, 16])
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

        options = {}
        if workers == 7 and worker == 0:
            options = dict(policy=mp.Parallelism(4), admit_batch=lambda batch: nullcontext(len(batch)))
        mp.run(parts, 64 * mp.MIB, capacity, check, copy, save, digest, lambda *_: None, **options)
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


@pytest.mark.parametrize("size_mib", [16, 64, 256])
def test_recycled_network_slots_keep_digest_memory_until_window_exit(monkeypatch, size_mib):
    monkeypatch.setattr(mp, "_budget", mp.Budget())
    size = size_mib * mp.MIB
    cost = 2 * size + 32 * mp.MIB
    cap = capacity(size)
    cap.memory_available_bytes = 1024 * mp.MIB + 3 * cost
    with mp.window(8, size, cap, recycle=True) as (count, release):
        assert count == 3
        release(count)
        assert mp.snapshot()["occupied"] == 0
        assert mp.snapshot()["reserved_bytes"] == 3 * cost
        cap.memory_available_bytes = 0
        with mp.window(8, size, cap, recycle=True) as (next_count, _):
            assert next_count == 0
        cap.memory_available_bytes = 1024 * mp.MIB + 4 * cost
        with mp.window(8, size, cap, recycle=True) as (next_count, _):
            assert next_count == 1
    assert mp.snapshot()["reserved_bytes"] == 0


def test_container_half_limit_and_failed_checkpoint_release(monkeypatch):
    monkeypatch.setattr(mp, "_budget", mp.Budget())
    size = 64 * mp.MIB
    cap = capacity(size)
    cap.memory_total_bytes = cap.memory_available_bytes = 3000 * mp.MIB
    with mp.window(16, size, cap, recycle=True) as (count, _):
        assert count == 9
        assert mp.snapshot()["reserved_bytes"] <= cap.memory_total_bytes // 2
    def fail(*_):
        raise RuntimeError("checkpoint interrupted")
    with pytest.raises(RuntimeError, match="checkpoint interrupted"):
        mp.run([1, 2, 3], size, lambda _: cap, lambda: None,
               lambda n: (b"x", n, {}), fail, None, lambda *_: None)
    assert mp._reserved == mp._slots == 0
    assert not mp._waiting and not mp.snapshot()["participants"]
