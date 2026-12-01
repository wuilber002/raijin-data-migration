from concurrent.futures import ThreadPoolExecutor
from threading import Event

import pytest

from app.read_pressure import BoundedReadCache, ReadSaturated


def test_same_read_shares_one_calculation_and_different_source_is_bounded():
    cache = BoundedReadCache[int](ttl_seconds=5, max_concurrent=1)
    started, release = Event(), Event()
    calls = []

    def compute():
        calls.append(1)
        started.set()
        assert release.wait(5)
        return 42

    with ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(cache.get, 1, compute)
        assert started.wait(5)
        second = pool.submit(cache.get, 1, compute)
        with pytest.raises(ReadSaturated):
            cache.get(2, lambda: 99)
        release.set()
        assert first.result(timeout=5) == 42
        assert second.result(timeout=5) == 42
    assert cache.get(1, lambda: 99) == 42
    assert calls == [1]


def test_failed_read_does_not_poison_the_budget_or_cache():
    cache = BoundedReadCache[int](ttl_seconds=5, max_concurrent=1)
    def fail():
        raise ValueError("failed")
    with pytest.raises(ValueError):
        cache.get(1, fail)
    assert cache.get(1, lambda: 7) == 7
