"""Bounded multipart I/O. Only the calling Raiju touches ORM state."""
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import contextmanager, nullcontext
import threading
import time
from collections import Counter, deque
from app.raiju_slot_policy import Budget

MIB = 1024**2
DIRECT_SHA_LIMIT = 16 * MIB
MAX_MULTIPART_PARTS = 10_000
MAX_PARTS_IN_FLIGHT = 8
_lock = threading.Lock()
_reserved = 0
_slots = 0
_waiting = deque()
_metrics = Counter()
_active = 0
_budget = Budget()
COUNTERS = frozenset("""
    occupied reserved_bytes waiting participants budget measured_mbps effective_limit pressure
    peak_slots windows wait_ms max_wait_ms parts bytes download_ms upload_ms checkpoint_ms
    errors retries renewal_vetoes paced_reads load_pct available_mib cooldown_ms probe_baseline_mbps
    busy observation_ms host_cap host_factor pressure_cpu pressure_memory pressure_factor
""".split())
DECISIONS = frozenset("bootstrap pressure retry latency paced probe_reverted low_demand probe hold".split())
_changed = threading.Condition(_lock)


def record_retry():
    with _lock:
        _metrics["retries"] += 1


@contextmanager
def participant():
    global _active
    with _lock:
        _active += 1
    try:
        yield
    finally:
        with _changed:
            _active -= 1
            _changed.notify_all()


def snapshot():
    """Process counters since boot, plus instantaneous admission gauges."""
    with _lock:
        now = time.monotonic()
        return dict(_metrics, occupied=_slots, reserved_bytes=_reserved, waiting=len(_waiting),
                    cooldown_ms=max(0, round((_budget.cooldown-now)*1000)), busy=int(_budget.busy),
                    observation_ms=max(0, round((now-_budget.start[0])*1000)) if _budget.start else 0,
                    probe_baseline_mbps=_budget.baseline or 0,
                    participants=_active, budget=_budget.limit, decision=_budget.reason,
                    measured_mbps=_budget.rate)


def effective_multipart_part_size(total_size: int, configured_size: int) -> int:
    """Honor the configured size while keeping OCI's 10,000-part limit."""
    required_for_limit = (total_size + MAX_MULTIPART_PARTS - 1) // MAX_MULTIPART_PARTS
    return max(configured_size, required_for_limit, DIRECT_SHA_LIMIT)


class Parallelism:
    """Compare only full windows at the requested width, never unlike batches."""
    def __init__(self, ceiling=MAX_PARTS_IN_FLIGHT):
        self.ceiling = ceiling
        self.width = min(4, ceiling)
        self.speeds = deque(maxlen=5)
        self.low = 0
        self.healthy = 0
        self.last_cut = float("-inf")

    def observe(self, count, speed, now):
        if count != self.width:
            # Host pressure, other transfers or a short tail break the streak.
            self.low = self.healthy = 0
            return
        if self.width == 4 and self.width < self.ceiling and self.last_cut == float("-inf"):
            self.width = self.ceiling
            return
        if len(self.speeds) < self.speeds.maxlen:
            self.speeds.append(speed)
            return

        reference = sum(self.speeds) / len(self.speeds)
        if speed <= reference * .70:
            # Freeze the pre-drop average so the drop cannot mask itself.
            self.low += 1
            self.healthy = 0
            if self.low < 3 or now - self.last_cut < 60:
                return
            if self.width > 2:
                self.width //= 2
                self.last_cut = now
            self.speeds.clear()
        else:
            self.speeds.append(speed)
            self.healthy += 1
            # Probe again after a stable period, even on a flat link.
            if (self.width < self.ceiling and now - self.last_cut >= 60
                    and (speed > reference * 1.1 or self.healthy >= 3)):
                self.width = min(self.ceiling, self.width * 2)
                self.speeds.clear()
                self.healthy = 0
        self.low = 0


class RecentRate:
    """Mbps accepted in the trailing 15 seconds, sampled at each checkpoint."""
    def __init__(self):
        self.samples = deque()
        self.total = 0

    def record(self, size, now):
        while self.samples and self.samples[0][0] <= now - 15:
            self.total -= self.samples.popleft()[1]
        if size:
            self.samples.append((now, size))
            self.total += size
        return round(self.total * 8 / 15_000_000, 2)


@contextmanager
def window(requested, size, capacity, ticket=None, *, recycle=False, evidence=None):
    """Budget both read chunks and joined payloads across all objects in this process."""
    global _reserved, _slots
    cost = 2 * size + 32 * MIB
    with _lock:
        available = max(0, capacity.memory_available_bytes - 1024 * MIB)
        limit = min(MAX_PARTS_IN_FLIGHT, capacity.effective_cap)
        if recycle and hasattr(capacity, "load_ratio"):
            pressure = (capacity.factor < 1 or capacity.load_ratio >= .75 or
                        available < 2 * cost or capacity.memory_total_bytes <= 0)
            _budget.observe(time.monotonic(), _active, _slots, _metrics, pressure=pressure)
            if not pressure:
                limit = _budget.limit
            _metrics["effective_limit"] = limit
            _metrics["pressure"] = int(pressure)
            _metrics['host_cap'] = capacity.effective_cap
            _metrics['host_factor'] = capacity.factor
            _metrics['pressure_cpu'] = int(capacity.load_ratio >= .75)
            _metrics['pressure_memory'] = int(available < 2 * cost or capacity.memory_total_bytes <= 0)
            _metrics['pressure_factor'] = int(capacity.factor < 1)
            _metrics["load_pct"] = round(capacity.load_ratio * 100)
            _metrics["available_mib"] = capacity.memory_available_bytes // MIB
        demand = requested
        if ticket is not None and _active > 1:
            # Share the lane, but lend idle slots if no other file is waiting.
            # Divide the remainder across the queue instead of giving all
            # surplus to the last file. No preemption of admitted requests.
            share = max(1, limit // _active)
            if len(_waiting) > 1:
                share = max(share, min((limit + _active - 1) // _active,
                                       limit - _slots - share * (len(_waiting) - 1)))
            if len(_waiting) == 1:
                share = max(share, min(4, limit - _slots))
            requested = min(requested, share)
        budget = min(available, capacity.memory_total_bytes // 2)
        # In-flight windows may exceed a new sample. A negative count is
        # truthy in Python and must not consume the waiting object's turn.
        count = max(0, min(requested, limit - _slots, (budget - _reserved) // cost))
        if capacity.factor < 1:
            count = min(count, 1)
        # With no probe, retain the original single-stream behavior.
        if requested > 0 and not count and not _reserved:
            count = 1
        head = _waiting[0] if _waiting else None
        if head is not ticket:
            count = 0
        elif count > 0 and ticket is not None:
            _waiting.popleft()
            _changed.notify_all()
        if count and evidence is not None:
            limits = []
            if requested < demand:
                limits.append('FAIR_SHARE')
            if limit - _slots < requested:
                limits.append('SLOTS')
            if (budget - _reserved) // cost < requested:
                limits.append('MEMORY')
            if capacity.factor < 1:
                limits.append('HOST_PRESSURE')
            evidence.update(requested=demand, fair_cap=requested, host_grant=count,
                            global_limit=limit, occupied_before=_slots, participants=_active,
                            limits=limits, budget_reason=_budget.reason)
        _reserved += count * cost
        _slots += count
        if recycle:
            _budget.busy |= _slots >= _budget.limit * Budget.BUSY_RATIO
        if count:
            _metrics["peak_slots"] = max(_metrics["peak_slots"], _slots)
            _metrics["windows"] += 1
    remaining = count

    def release(n=1):
        nonlocal remaining
        global _slots
        with _changed:
            if not 0 <= n <= remaining:
                raise RuntimeError("Invalid multipart slot release")
            remaining -= n
            _slots -= n
            _changed.notify_all()

    try:
        yield (count, release) if recycle else count
    finally:
        with _lock:
            # Completed futures still hold payloads for the ordered digest.
            _slots -= remaining
            _reserved -= count * cost
            if count:
                _changed.notify_all()


class ReadBudget:
    """Serialize byte reservations, not network reads. Recheck a changing cap."""
    def __init__(self, rate, check, sleep):
        self.rate, self.check, self.sleep = rate, check, sleep
        self.lock = threading.Lock()
        self.last = time.monotonic()

    def charge(self, size):
        with self.lock:
            while size >= 0.5:
                self.check()
                rate = self.rate()
                now = time.monotonic()
                if rate <= 0:
                    self.last = now
                    return
                size -= (now - self.last) * rate
                self.last = now
                if size > 0:
                    with _lock:
                        _metrics["paced_reads"] += 1
                    self.sleep(min(size / rate, .25))


@contextmanager
def turn():
    # A very long file cannot reacquire all slots ahead of waiting objects.
    ticket = object()
    with _lock:
        _waiting.append(ticket)
        _changed.notify_all()
    try:
        yield ticket
    finally:
        with _lock:
            if ticket in _waiting:
                _waiting.remove(ticket)
                _changed.notify_all()


def part_pool():
    return ThreadPoolExecutor(max_workers=MAX_PARTS_IN_FLIGHT, thread_name_prefix="raiju-part")


def _collect_peer_slot(ticket, requested, queued):
    """Briefly coalesce recycled slots for a lone Express waiter. Called under _changed."""
    remaining = .150 - (time.monotonic() - queued)
    if (remaining > 0 and requested >= 2 and len(_waiting) == 1 and _waiting[0] is ticket
            and _active > 1 and _budget.limit >= 2 * _active and _slots == _budget.limit - 1):
        _changed.wait(remaining)
        return True
    return False


def run(numbers, part_size, capacity, check, copy, save, digest, report, *, admit_batch=None,
        report_incomplete=None, executor=None, policy=None, evidence=None):
    """Bound out-of-order payloads to one window; checkpoint successes even on peer failure."""
    express = policy is not None and admit_batch is not None
    policy = policy or Parallelism()
    offset = 0
    with participant(), (part_pool() if executor is None else nullcontext(executor)) as pool:
        while offset < len(numbers):
            check()
            with turn() as ticket:
                queued = time.monotonic()
                requested = min(policy.width, len(numbers) - offset)
                while True:
                    check()
                    with _lock:
                        if not _waiting:
                            raise RuntimeError("Multipart admission lost waiting ticket")
                        first = _waiting[0] is ticket and _slots < _budget.limit
                        if first and express and _collect_peer_slot(ticket, requested, queued):
                            continue
                    if first:
                        admission = window(requested, part_size,
                                           capacity(part_size), ticket, recycle=True, evidence=evidence)
                        with admission as (count, release):
                            if count:
                                with _lock:
                                    delay = round((time.monotonic() - queued) * 1000)
                                    _metrics["wait_ms"] += delay
                                    _metrics["max_wait_ms"] = max(_metrics["max_wait_ms"], delay)
                                batch = numbers[offset:offset + count]
                                if evidence is not None:
                                    evidence.update(width=policy.width, ceiling=policy.ceiling,
                                                    remaining=len(numbers)-offset, wait_ms=delay)
                                    if policy.width < policy.ceiling:
                                        evidence['limits'].append('ADAPTIVE_WIDTH')
                                    if requested < policy.width:
                                        evidence['limits'].append('FILE_TAIL')
                                if admit_batch is None:
                                    speed = process_window(pool, batch, copy, save, digest, report, report_incomplete, release)
                                else:
                                    with admit_batch(batch) as admitted:
                                        if type(admitted) is not int or not 1 <= admitted <= count:
                                            raise ValueError("Invalid multipart batch admission")
                                        release(count - admitted)
                                        if evidence is not None and admitted < count:
                                            evidence['limits'].append('EXPRESS_WINDOW')
                                        count = admitted
                                        speed = process_window(pool, batch[:count], copy, save, digest, report, report_incomplete, release)
                                break
                    with _changed:
                        _changed.wait(.25)
            offset += count
            policy.observe(count, speed, time.monotonic())


def process_window(pool, batch, copy, save, digest, report, report_incomplete=None, release=None):
    started = time.monotonic()
    pending = {pool.submit(copy, number): number for number in batch}
    stats = {}
    error = None
    total = 0
    checkpoint_failed = False
    for future in as_completed(pending):
        reading_result = True
        try:
            payload, evidence, times = future.result()
            reading_result = False
            if checkpoint_failed:
                continue
            before = time.monotonic()
            try:
                save(pending[future], evidence)
            except Exception:
                checkpoint_failed = True
                raise
            times["checkpoint"] = time.monotonic() - before
            with _lock:
                _metrics["parts"] += 1
                _metrics["bytes"] += len(payload)
                for phase in ("download", "upload", "checkpoint"):
                    _metrics[phase + "_ms"] += round(times.get(phase, 0) * 1000)
            total += len(payload)
            for key, value in times.items():
                stats[key] = stats.get(key, 0) + value
        except Exception as exc:
            # A pre-OCI freshness veto is not a transport failure. Still drain
            # siblings and propagate it for full revalidation at settlement.
            from app.express_window_reservation import WindowUnavailable
            refresh = reading_result and isinstance(exc, WindowUnavailable) and str(exc) in (
                'NEW_INPUT', 'STALE_BUDGET', 'MEASUREMENT_WINDOW_SHORT')
            with _lock:
                _metrics["renewal_vetoes" if refresh else "errors"] += 1
            if error is None:
                error = exc
        finally:
            if release:
                release()
    if error is not None:
        if report_incomplete is not None:
            # Every submitted future was drained locally. A transport error
            # still cannot prove that the provider has finished the request.
            try:
                report_incomplete(len(batch), total, time.monotonic() - started, stats)
            except Exception:
                pass
        raise error
    # dict insertion order is source order, not completion order.
    if digest is not None:
        before = time.monotonic()
        for entry in pending:
            digest.update(entry.result()[0])
        stats["checksum"] += time.monotonic() - before
    elapsed = max(.000001, time.monotonic() - started)
    report(len(batch), total, elapsed, stats)
    return total / elapsed
