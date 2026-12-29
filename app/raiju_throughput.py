"""Display telemetry for the single Raiju process, independent of control samples."""
from collections import Counter, deque
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import json
from threading import Event, Lock, Thread
import time

from sqlalchemy import Column, DateTime, Float, MetaData, Table, Text, delete


WINDOW = 15
STEP = 5
points = Table("raiju_display_samples", MetaData(),
               Column("observed_at", DateTime(timezone=True), primary_key=True),
               Column("mbps", Float, nullable=False),
               Column("rates", Text, nullable=False))


def identity(object_id, started):
    return f"{object_id}:{int(started.timestamp() * 1000000)}"


class Sampler:
    def __init__(self, clock=time.monotonic):
        self.clock = clock
        self.started = clock()
        self.lock = Lock()
        self.active = set()
        self.events = deque()
        self.dirty = False

    def begin(self, key):
        with self.lock:
            self.active.add(key)

    def finish(self, key):
        with self.lock:
            self.active.discard(key)

    def _expire(self, now):
        while self.events and self.events[0][0] <= now - WINDOW:
            self.events.popleft()

    def accepted(self, key, size):
        if size > 0:
            with self.lock:
                now = self.clock()
                self._expire(now)
                self.events.append((now, key, size))
                self.dirty = True

    def sample(self):
        with self.lock:
            now = self.clock()
            self._expire(now)
            if now - self.started < WINDOW or not (self.active or self.dirty):
                return None
            # Retain finished work in the total until it leaves the window.
            # Do not attribute it to the next file occupying the same slot.
            sizes = Counter()
            total = 0
            for _, key, size in self.events:
                total += size
                if key in self.active:
                    sizes[key] += size
            self.dirty = bool(self.events)
            return dict(observed_at=datetime.now(timezone.utc),
                        mbps=round(total * 8 / WINDOW / 1e6, 2),
                        rates=json.dumps({k: round(sizes[k] * 8 / WINDOW / 1e6, 2)
                                          for k in self.active}))


sampler = Sampler()


def persist(session, row):
    session.execute(points.insert().values(**row))
    session.execute(delete(points).where(points.c.observed_at < row["observed_at"] - timedelta(hours=7)))
    session.commit()


@contextmanager
def publishing(sessions):
    stop = Event()

    def run():
        deadline = time.monotonic()
        while not stop.is_set():
            deadline += STEP
            if stop.wait(max(0, deadline - time.monotonic())):
                break
            try:
                row = sampler.sample()
                if row:
                    with sessions() as session:
                        persist(session, row)
            except Exception as exc:
                print(f"Raiju sample skipped: {type(exc).__name__}", flush=True)
            if deadline < time.monotonic() - STEP:
                deadline = time.monotonic()

    thread = Thread(target=run, name="raiju-display", daemon=True)
    thread.start()
    try:
        yield
    finally:
        stop.set()
        thread.join(timeout=STEP)
