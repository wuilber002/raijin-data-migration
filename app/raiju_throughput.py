"""Display telemetry for the single Raiju process, independent of control samples."""
from collections import Counter, deque
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
import json
from threading import Event, Lock, Thread
import time

from sqlalchemy import Column, DateTime, Float, MetaData, Table, Text, delete, text


WINDOW = 15
MULTIPART_WINDOW = 30
STEP = 5
BLOCK_SECONDS = 15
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
        self.context = {}
        self.parts = {}
        self.progress = {}
        self.events = deque()
        self.multipart_until = 0
        self.dirty = False

    def begin(self, key, *, wave_id=None, source_id=None, size_bytes=None):
        with self.lock:
            self.active.add(key)
            self.progress[key] = self.clock()
            if wave_id and source_id:
                self.context[key] = dict(wave_id=wave_id, source_id=source_id,
                                         size_bytes=size_bytes, accepted_bytes=0)

    def finish(self, key):
        with self.lock:
            self.active.discard(key)
            self.context.pop(key, None)
            self.progress.pop(key, None)
            self.parts.pop(key, None)

    def multipart(self, key, part_size):
        with self.lock:
            self.parts[key] = dict(part_bytes=part_size, active=0, inflight_bytes=0)

    @contextmanager
    def copying_part(self, key, size):
        # Count an internal retry once, and never retain failed requests.
        with self.lock:
            gauge = self.parts[key]
            gauge['active'] += 1
            gauge['inflight_bytes'] += size
        try:
            yield
        finally:
            with self.lock:
                gauge['active'] -= 1
                gauge['inflight_bytes'] -= size

    def _expire(self, now):
        while self.events and self.events[0][0] <= now - MULTIPART_WINDOW:
            self.events.popleft()

    def accepted(self, key, size, *, multipart=False):
        if size > 0:
            with self.lock:
                now = self.clock()
                if multipart:
                    self.multipart_until = now + MULTIPART_WINDOW
                if key in self.active:
                    self.progress[key] = now
                    if key in self.context:
                        self.context[key]['accepted_bytes'] += size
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
            window = min(MULTIPART_WINDOW, int(now - self.started)) if now < self.multipart_until else WINDOW
            for at, key, size in self.events:
                if at <= now - window:
                    continue
                total += size
                if key in self.active:
                    sizes[key] += size
            self.dirty = bool(self.events)
            rates = {k: round(sizes[k] * 8 / window / 1e6, 2) for k in self.active}
            if self.context:
                rates['_context'] = {k: dict(v, window_bytes=sizes[k],
                    idle_ms=round((now-self.progress[k])*1000)) for k,v in self.context.items()}
            if self.parts:
                rates['_parts'] = {k: dict(v) for k, v in self.parts.items() if k in self.active}
            if window != WINDOW:
                rates["_window"] = window
            stalled = sum(now - at >= 120 for at in self.progress.values())
            if stalled:
                rates["_health"] = {"stalled": stalled}
            return dict(observed_at=datetime.now(timezone.utc),
                        mbps=round(total * 8 / window / 1e6, 2),
                        rates=json.dumps(rates))


sampler = Sampler()


def check_ownership(session, row):
    """One indexed probe per physical frame, never per browser or card."""
    from sqlalchemy import select
    from app.main import ObjectRecord as Object, TransferQueueItem as Item
    rates = json.loads(row['rates'])
    context = rates.get('_context')
    if not context:
        return row
    ids = [int(key.split(':')[0]) for key in context]
    with session.begin_nested():
        if session.get_bind().dialect.name == 'postgresql':
            session.execute(text("SET LOCAL statement_timeout='300ms'"))
        rows = session.execute(select(Object.id, Object.transfer_started_at, Item.wave_id)
            .join(Item, Item.object_id == Object.id)
            .where(Object.id.in_(ids), Object.wave_id == Item.wave_id,
                   Object.state == 'TRANSFERRING', Item.state == 'LEASED',
                   Item.lease_token.is_not(None), Item.lease_owner.is_not(None),
                   Item.lease_expires_at > row['observed_at'])).all()
        if session.get_bind().dialect.name == 'postgresql':
            session.execute(text("SET LOCAL statement_timeout=DEFAULT"))
    valid = {identity(oid, at if at.tzinfo else at.replace(tzinfo=timezone.utc)): wave
             for oid, at, wave in rows if at}
    missing = [k for k, info in context.items() if valid.get(k) != info['wave_id']]
    if missing:
        rates.setdefault('_health', {}).update(ownership=len(missing), ownership_keys=missing)
    return dict(row, rates=json.dumps(rates))


def persist(session, row):
    if session.get_bind().dialect.name == 'postgresql':
        # Independent sampler, not a query on the dashboard path. A failed
        # probe must never suppress a valid throughput frame.
        try:
            with session.begin_nested():
                session.execute(text("SET LOCAL statement_timeout='300ms'"))
                blocked = session.scalar(text("""
                    SELECT count(*) FROM pg_stat_activity
                    WHERE datname=current_database() AND wait_event_type='Lock'
                      AND split_part(application_name, ':', 1) IN
                          ('raiju','worker-all','raikou-shin','raikou-sei','raikou-ko',
                           'raikou-kai','raikou-kei','web-api')
                      AND query_start <= clock_timestamp()-:threshold * interval '1 second'
                      AND cardinality(pg_blocking_pids(pid)) > 0
                """), {"threshold": BLOCK_SECONDS})
                session.execute(text("SET LOCAL statement_timeout=DEFAULT"))
            if blocked:
                rates = json.loads(row["rates"])
                rates.setdefault("_health", {})["blocked"] = blocked
                row = dict(row, rates=json.dumps(rates))
        except Exception as exc:
            print(f"Lock probe skipped: {type(exc).__name__}", flush=True)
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
                    from app.raiju_multipart import snapshot
                    lane = snapshot()
                    rates = json.loads(row["rates"])
                    if lane.get("windows") or lane["participants"] or "_parts" in rates:
                        rates["_multipart"] = lane
                        row["rates"] = json.dumps(rates)
                    with sessions() as session:
                        try:
                            row = check_ownership(session, row)
                        except Exception as exc:
                            session.rollback()
                            print('RAIJU_OWNERSHIP_PROBE_FAILED', type(exc).__name__, flush=True)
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
