"""Bound expensive read-only reports without affecting durable worker jobs."""

from concurrent.futures import Future, TimeoutError as FutureTimeout
from threading import Lock
from time import monotonic
from typing import Callable, Generic, TypeVar


T = TypeVar("T")


class ReadSaturated(Exception):
    """The read budget is occupied; the caller can retry later."""


class BoundedReadCache(Generic[T]):
    def __init__(self, *, ttl_seconds: float, max_concurrent: int = 1,
                 max_followers: int = 8, wait_seconds: float = 25):
        self.ttl_seconds = ttl_seconds
        self.max_concurrent = max_concurrent
        self.max_followers = max_followers
        self.wait_seconds = wait_seconds
        self._lock = Lock()
        self._cache: dict[int, tuple[float, T]] = {}
        self._running: dict[int, Future[T]] = {}
        self._followers: dict[int, int] = {}

    def get(self, key: int, compute: Callable[[], T]) -> T:
        owner = False
        with self._lock:
            cached = self._cache.get(key)
            if cached and cached[0] > monotonic():
                return cached[1]
            running = self._running.get(key)
            if running is None:
                if len(self._running) >= self.max_concurrent:
                    raise ReadSaturated("Another expensive read is in progress")
                running = Future()
                self._running[key] = running
                owner = True
            else:
                followers = self._followers.get(key, 0)
                if followers >= self.max_followers:
                    raise ReadSaturated("Too many readers await the same report")
                self._followers[key] = followers + 1
        if not owner:
            try:
                return running.result(timeout=self.wait_seconds)
            except FutureTimeout as exc:
                raise ReadSaturated("The report is still being calculated") from exc
            finally:
                with self._lock:
                    self._followers[key] -= 1
                    if not self._followers[key]:
                        del self._followers[key]
        try:
            result = compute()
        except Exception as exc:
            with self._lock:
                del self._running[key]
                running.set_exception(exc)
            raise
        with self._lock:
            self._cache[key] = (monotonic() + self.ttl_seconds, result)
            # Keep the cache bounded even after many source selections.
            if len(self._cache) > 128:
                oldest = min(self._cache, key=lambda item: self._cache[item][0])
                del self._cache[oldest]
            del self._running[key]
            running.set_result(result)
        return result
