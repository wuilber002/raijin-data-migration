"""Bounded, best-effort timings for the continuous transfer dispatcher.

No queue state is changed and no database reads or writes are made here.
Measurements use a monotonic clock; they are not a durable audit trail.
"""
import json
import math
import queue
import threading
import time
from collections import OrderedDict
from contextvars import ContextVar
from functools import wraps

BUCKETS_MS = (10, 50, 100, 250, 500, 1000, 2000, 5000, 10000, 30000)
PHASES = frozenset(('executor_wait', 'completion_observation', 'slot_reuse',
    'async_finalize', 'finalizer_wait',
    'settle', 'settle_commit', 'priority_refresh', 'bandwidth_refresh',
    'wave_reconcile', 'lease_renewal', 'ready_count', 'capacity', 'capacity_policy',
    'yield_check', 'critical_handoff', 'claim', 'submit', 'refill_commit',
    'guest_setup', 'source_switch'))
SIZE_BUCKETS = (1024, 1024**2, 10 * 1024**2, 100 * 1024**2, 1024**3)
_outbox = None
_output_lock = threading.Lock()
_last_output = OrderedDict()
_output_thread = None
_cycle_lock = threading.Lock()
_last_cycle_end = OrderedDict()
_lane_turn = threading.local()
NO_CLAIM_REASONS = frozenset(('no_ready', 'no_capacity', 'source_yield', 'region_hold',
    'auth_hold', 'pending_completions', 'claim_empty', 'submit_rejected', 'drain', 'shutdown',
    'guest_sql_timeout', 'idle_dispatch_recheck'))


_claim = ContextVar('dispatch_claim', default=None)


def clear_handoff():
    _lane_turn.previous = None


def _remember_output(source, last, suppressed):
    _last_output[source] = (last, suppressed)
    while len(_last_output) > 128:
        _last_output.popitem(last=False)


def _drain_output():
    while True:
        line = _outbox.get()
        try:
            print(line, flush=True)
        except Exception:
            pass
        finally:
            _outbox.task_done()


def _emit_console(payload, *, label='RAIJU_TRANSFER_TIMING', key=None):
    """Never block the transfer on logging; samples may be dropped."""
    global _output_thread, _outbox
    now = time.monotonic()
    source = payload['source_id'] if key is None else key
    with _output_lock:
        if _outbox is None:
            _outbox = queue.Queue(maxsize=64)
        last, suppressed = _last_output.pop(source, (float('-inf'), 0))
        if now - last < 60:
            _remember_output(source, last, suppressed + 1)
            return
        payload['suppressed_windows'] = suppressed
        try:
            _outbox.put_nowait(label + ' ' + json.dumps(payload, separators=(',', ':')))
        except queue.Full:
            _remember_output(source, last, suppressed + 1)
            return
        _remember_output(source, now, 0)
        if _output_thread is None or not _output_thread.is_alive():
            _output_thread = threading.Thread(target=_drain_output, name='raiju-timing-log', daemon=True)
            _output_thread.start()


def _best_effort(function):
    @wraps(function)
    def guarded(*args, **kwargs):
        try:
            return function(*args, **kwargs)
        except Exception:
            return None
    return guarded


@_best_effort
def claim_stage(name, connection=None):
    trace = _claim.get()
    if trace is not None:
        if connection is not None:
            trace.attach(connection)
            return
        trace.advance(name)


class _ClaimTrace:
    """Measure one synchronous claim, including SQL, without retaining statements."""
    def __init__(self, timing, start):
        self.clock = timing.clock
        self.source = timing.source_id
        self.start = self.since = start
        self.stage = 'admission'
        self.times = {}
        self.calls = 0
        self.sql_start = None
        self.sql_total = self.longest = 0
        self.slowest_stage = None
        self.listeners = []
        self.token = _claim.set(self)

    @_best_effort
    def attach(self, conn):
        from sqlalchemy import event
        for name, callback in (('before_cursor_execute', self.before), ('after_cursor_execute', self.after)):
            event.listen(conn, name, callback)
            self.listeners.append((conn, name, callback))

    @_best_effort
    def before(self, *args):
        self.calls += 1
        self.sql_start = self.clock()

    @_best_effort
    def after(self, *args):
        if self.sql_start is not None:
            elapsed = self.clock() - self.sql_start
            self.sql_start = None
            self.sql_total += elapsed
            if elapsed > self.longest:
                self.longest, self.slowest_stage = elapsed, self.stage

    def advance(self, name):
        now = self.clock()
        self.times[self.stage] = round((now - self.since) * 1000, 2)
        self.since, self.stage = now, name

    @_best_effort
    def finish(self, failed):
        _claim.reset(self.token)
        for conn, name, callback in self.listeners:
            from sqlalchemy import event
            event.remove(conn, name, callback)
        if self.clock() - self.start < 5:
            return
        self.after()
        self.advance('done')
        point = dict(stage_ms=self.times, sql_calls=self.calls, failed=failed,
                     sql_ms=round(self.sql_total * 1000, 2), max_sql_ms=round(self.longest * 1000, 2),
                     max_sql_stage=self.slowest_stage, elapsed_ms=round((self.since-self.start)*1000, 2))
        _emit_console(dict(protocol=1, source_id=self.source, slow_claim=point),
                      key=('slow-claim', self.source))


class ExpressTiming:
    """Cumulative per-dispatch evidence without provider keys or exception text."""
    def __init__(self, object_id, item_id, run_id):
        self.start = self.last = time.monotonic()
        self.point = dict(object_id=object_id, queue_item_id=item_id, run_id=run_id,
                          checkpoint_bytes=0, parts=0, wait_ms=0, interruptions={})

    @_best_effort
    def admission(self, sizes, grant, *, budget=None, extra=None):
        from app.restore_slack import timestamp
        from datetime import datetime, timezone
        now = datetime.now(timezone.utc)
        row = dict(at=now.isoformat(), requested_parts=len(sizes), requested_bytes=sum(sizes),
                   granted_parts=grant.part_count, granted_bytes=grant.reserved_bytes,
                   covered_bytes=grant.covered_bytes, competing_bytes=extra)
        if grant.issue_before:
            row['issue_remaining_ms'] = round((timestamp(grant.issue_before)-now).total_seconds()*1000)
        if budget:
            for key in ('minimum_slack_seconds', 'conservative_mbps', 'healthy_samples', 'free_mbps'):
                if type(budget.get(key)) in (int, float):
                    row[key] = budget[key]
            row['measurement_remaining_ms'] = round((timestamp(budget['valid_until'])-now).total_seconds()*1000)
        self.point['last_admission'] = row
        self.point['admissions'] = self.point.get('admissions', 0) + 1
        if 0 < grant.part_count < len(sizes):
            self.point['reduced_batches'] = self.point.get('reduced_batches', 0) + 1

    def interrupted(self, reason):
        from app.transfer_retry_report import EXPRESS_HOLDS
        code = reason if reason in EXPRESS_HOLDS or reason in {
            'EXPRESS_OUTCOME_UNCONFIRMED', 'WINDOW_ALREADY_RESERVED', 'MAINTENANCE_ACTIVE',
            'ROUTE_UNAVAILABLE', 'DRAINING', 'SCOPE_CHANGED', 'BANDWIDTH_LIMIT_CHANGED'
        } else 'OTHER'
        counts = self.point['interruptions']
        counts[code] = counts.get(code, 0) + 1
        history = self.point.setdefault('recent_holds', [])
        history.append(dict(reason=code, elapsed_ms=round((time.monotonic()-self.start)*1000),
                            publication=self.point.get('publication'),
                            last_admission=self.point.get('last_admission')))
        del history[:-6]

    def waited(self, seconds):
        # Only backoff actually slept; vetoes with no retry cost no wait.
        elapsed = round(seconds * 1000)
        self.point['wait_ms'] += elapsed
        holds = self.point.get('recent_holds')
        reason = holds[-1]['reason'] if holds else 'OTHER'
        breakdown = self.point.setdefault('wait_ms_by_reason', {})
        breakdown[reason] = breakdown.get(reason, 0) + elapsed
        if holds:
            holds[-1]['wait_ms'] = elapsed
        self._publish(False)

    @_best_effort
    def finalization(self, stage, *, reused_bytes=None):
        """Record only fixed stage names and counters, never provider data."""
        elapsed = round((time.monotonic() - self.start) * 1000)
        self.point.setdefault('finalization_ms', {})[stage] = elapsed
        if reused_bytes is not None:
            self.point['reused_bytes'] = reused_bytes
        self.point['last_stage'] = stage

    def checkpoint(self, size):
        self.point['parts'] += 1
        self.point['checkpoint_bytes'] += size
        self._publish(False)

    def finish(self):
        self._publish(True)

    @_best_effort
    def _publish(self, final):
        now = time.monotonic()
        if not final and now - self.last < 60:
            return
        self.last = now
        point = dict(self.point, final=final, elapsed_ms=round((now-self.start)*1000),
                     interruptions=dict(self.point['interruptions']),
                     wait_ms_by_reason=dict(self.point.get('wait_ms_by_reason', {})),
                     recent_holds=[dict(row) for row in self.point.get('recent_holds', [])])
        _emit_console(dict(protocol=1, express_transfer=point), key=('express', self.start, final))


@_best_effort
def emit_multipart_timing(source_id, count, size, elapsed, stats, *, outcome='success', express=False,
                          object_id=None, concurrency=None):
    _emit_console(dict(protocol=1, source_id=source_id, multipart={
        "express": express,
        "object_id": object_id, "concurrency": dict(concurrency or {}),
        "parallel_parts": count, "bytes": size, "window_ms": round(elapsed * 1000, 2), "outcome": outcome,
        "phase_total_ms": {k: round(v * 1000, 2) for k, v in stats.items()},
    }), key=("multipart", outcome, express, source_id, object_id))


@_best_effort
def emit_multipart_reservation_timing(source_id, parts, admission_seconds, settlement_seconds, elapsed_seconds):
    """Sample the local cost around a successfully settled Express part batch."""
    point = {'parts': parts, 'admission_ms': round(admission_seconds * 1000, 2),
             'settlement_ms': round(settlement_seconds * 1000, 2),
             'elapsed_ms': round(elapsed_seconds * 1000, 2)}
    _emit_console(dict(protocol=1, source_id=source_id, multipart_reservation=point),
                  key=('multipart-reservation', source_id))


@_best_effort
def emit_multipart_commit_timing(source_id, elapsed, outcome, *, provider_seconds, before_call_seconds, express):
    point = {'elapsed_ms': round(elapsed * 1000, 2), 'outcome': outcome,
             'before_call_ms': round(before_call_seconds * 1000, 2), 'express': express}
    if provider_seconds is not None:
        point['provider_ms'] = round(provider_seconds * 1000, 2)
    _emit_console(dict(protocol=1, source_id=source_id, multipart_commit=point),
                  key=('multipart-commit', outcome, express, provider_seconds is not None, source_id))


@_best_effort
def emit_replan_timing(payload):
    """Log a bounded post-commit sample without blocking the controller."""
    _emit_console(payload, label='RAIJIN_REPLAN_TIMING', key=('replan', payload['source_id']))


class TransferTiming:
    def __init__(self, source_id, *, clock=time.monotonic, emit=None, interval=60.0, enabled=True):
        self.source_id, self.clock = source_id, clock
        self.emit = emit or _emit_console
        self.interval = interval
        self.lock = threading.Lock()
        self.enabled = enabled
        self.started = self.clock() if enabled else None
        self.values = {}
        self.idle = {}
        self.missing_completions = 0
        self.completions = {'returned': 0, 'raised_or_cancelled': 0, 'requested_bytes_by_size': [0] * (len(SIZE_BUCKETS) + 1),
                            'objects_by_size': [0] * (len(SIZE_BUCKETS) + 1)}
        self.occupancy = {'samples': 0, 'active_sum': 0, 'target_sum': 0, 'active_max': 0}
        self.no_claim = {}
        self.shared_slot_starts = 0
        self.shared_slot_refill_checks = 0
        self.dispatch_session = {'samples': 0, 'segments_max': 0, 'identity_map_max': 0}
        self.ready_samples = {'samples': 0, 'sum': 0, 'max': 0}
        self.cycle_gap_ms = None
        self.switch_started = None

    @_best_effort
    def mark_handoff(self):
        """Only the main dispatcher can request an immediate next turn."""
        if self.enabled:
            _lane_turn.previous = (self.source_id, self.clock())

    @_best_effort
    def start_cycle(self):
        """Same-process gap since this source's previous instrumented cycle."""
        handoff = getattr(_lane_turn, 'previous', None)
        clear_handoff()
        if not self.enabled:
            return
        if handoff is not None and handoff[0] != self.source_id:
            self.switch_started = handoff[1]
        now = self.clock()
        with _cycle_lock:
            previous = _last_cycle_end.pop(self.source_id, None)
        if previous is not None and 0 <= now - previous <= 86400:
            self.cycle_gap_ms = round((now - previous) * 1000, 3)

    @_best_effort
    def decision(self, reason, ready=None):
        if not self.enabled:
            return
        if reason is not None:
            if reason not in NO_CLAIM_REASONS:
                return
            self.no_claim[reason] = self.no_claim.get(reason, 0) + 1
        if type(ready) is int and ready >= 0:
            self.ready_samples['samples'] += 1
            self.ready_samples['sum'] += ready
            self.ready_samples['max'] = max(self.ready_samples['max'], ready)

    def observe(self, name, seconds):
        if not self.enabled:
            return
        if name not in PHASES or not math.isfinite(seconds) or seconds < 0:
            return
        ms = seconds * 1000
        with self.lock:
            item = self.values.setdefault(name, {'count': 0, 'sum_ms': 0.0, 'max_ms': 0.0,
                'buckets': [0] * (len(BUCKETS_MS) + 1)})
            item['count'] += 1
            item['sum_ms'] += ms
            item['max_ms'] = max(item['max_ms'], ms)
            index = next((i for i, bound in enumerate(BUCKETS_MS) if ms <= bound), len(BUCKETS_MS))
            item['buckets'][index] += 1

    def call(self, name, fn, *args, **kwargs):
        if not self.enabled:
            return fn(*args, **kwargs)
        try:
            started = self.clock()
        except Exception:
            return fn(*args, **kwargs)
        trace = _ClaimTrace(self, started) if name == 'claim' and args else None
        failed = True
        try:
            result = fn(*args, **kwargs)
            failed = False
            return result
        finally:
            if trace:
                trace.finish(failed)
            try:
                self.observe(name, max(0.0, self.clock() - started))
            except Exception:
                pass

    def execute(self, submitted, fn, *args, **kwargs):
        if not self.enabled:
            return fn(*args, **kwargs)
        try:
            self.observe('executor_wait', max(0.0, self.clock() - submitted))
        except Exception:
            pass
        return fn(*args, **kwargs)

    @_best_effort
    def attach(self, future):
        if not self.enabled:
            return
        def completed(done):
            # Assign only a monotonic scalar on the Future; no SQL, I/O or
            # scheduling from the transfer thread.
            if self.enabled:
                done._raijin_completed_monotonic = self.clock()
        future.add_done_callback(completed)

    @_best_effort
    def completed(self, future, slot):
        if not self.enabled:
            return
        now = self.clock()
        finished = getattr(future, '_raijin_completed_monotonic', None)
        if finished is None:
            self.missing_completions += 1
            self.idle.pop(slot, None)
        else:
            self.observe('completion_observation', max(0.0, now - finished))
            self.idle[slot] = finished
        outcome = 'raised_or_cancelled' if future.cancelled() or future.exception() is not None else 'returned'
        self.completions[outcome] += 1
        size = getattr(future, '_raijin_size_bytes', None)
        if type(size) is int and size >= 0:
            index = next((i for i, bound in enumerate(SIZE_BUCKETS) if size <= bound), len(SIZE_BUCKETS))
            self.completions['objects_by_size'][index] += 1
            self.completions['requested_bytes_by_size'][index] += size

    @_best_effort
    def sample_occupancy(self, active, target):
        if not self.enabled:
            return
        self.occupancy['samples'] += 1
        self.occupancy['active_sum'] += active
        self.occupancy['target_sum'] += target
        self.occupancy['active_max'] = max(self.occupancy['active_max'], active)

    @_best_effort
    def sample_dispatch_session(self, retained, session):
        if not self.enabled:
            return
        stats = self.dispatch_session
        stats['samples'] += 1
        stats['segments_max'] = max(stats['segments_max'], retained)
        stats['identity_map_max'] = max(stats['identity_map_max'], len(session.identity_map))

    @_best_effort
    def submitted(self, slot):
        if not self.enabled:
            return
        if self.switch_started is not None:
            started, self.switch_started = self.switch_started, None
            self.observe('source_switch', self.clock() - started)
        previous = self.idle.pop(slot, None)
        if previous is not None:
            self.observe('slot_reuse', max(0.0, self.clock() - previous))

    @_best_effort
    def started_in_shared_slot(self):
        if self.enabled:
            self.shared_slot_starts += 1

    @_best_effort
    def checked_shared_slot_refill(self):
        if self.enabled:
            self.shared_slot_refill_checks += 1

    @_best_effort
    def flush(self, *, final=False):
        if not self.enabled:
            return
        now = self.clock()
        if not final and now - self.started < self.interval:
            return
        with self.lock:
            values, self.values = self.values, {}
        duration = max(0.0, now - self.started)
        self.started = now
        if not (values or self.missing_completions or self.occupancy['samples']
                or self.no_claim or self.ready_samples['samples'] or self.shared_slot_starts
                or self.shared_slot_refill_checks):
            return
        payload = {'protocol': 1, 'source_id': self.source_id, 'window_seconds': round(duration, 3),
                   'bucket_upper_ms': BUCKETS_MS, 'phases': values,
                   'unobserved_completions': self.missing_completions, 'open_slots': len(self.idle),
                   'size_bucket_upper_bytes': SIZE_BUCKETS, 'worker_calls': self.completions,
                   'occupancy_samples': self.occupancy,
                   'dispatch_session': self.dispatch_session,
                   'ready_samples': self.ready_samples, 'no_claim_reasons': self.no_claim,
                   'shared_slot_starts': self.shared_slot_starts,
                   'shared_slot_refill_checks': self.shared_slot_refill_checks,
                   'previous_cycle_gap_ms': self.cycle_gap_ms,
                   'final': final}
        self.missing_completions = 0
        self.completions = {'returned': 0, 'raised_or_cancelled': 0, 'requested_bytes_by_size': [0] * (len(SIZE_BUCKETS) + 1),
                            'objects_by_size': [0] * (len(SIZE_BUCKETS) + 1)}
        self.occupancy = {'samples': 0, 'active_sum': 0, 'target_sum': 0, 'active_max': 0}
        self.ready_samples = {'samples': 0, 'sum': 0, 'max': 0}
        self.no_claim = {}
        self.shared_slot_starts = 0
        self.shared_slot_refill_checks = 0
        self.dispatch_session = {'samples': 0, 'segments_max': 0, 'identity_map_max': 0}
        self.cycle_gap_ms = None
        try:
            self.emit(payload)
        except Exception:
            # Diagnostics must never fail a transfer or its recovery path.
            pass

    def __enter__(self):
        self.start_cycle()
        return self

    def set_enabled(self, enabled):
        enabled = bool(enabled)
        if enabled == self.enabled:
            return
        if self.enabled:
            self.flush(final=True)
        self.enabled = enabled
        self.idle.clear()
        self.switch_started = None
        if enabled:
            self.started = self.clock()

    def __exit__(self, *_):
        self.flush(final=True)
        if self.enabled:
            try:
                with _cycle_lock:
                    _last_cycle_end[self.source_id] = self.clock()
                    _last_cycle_end.move_to_end(self.source_id)
                    while len(_last_cycle_end) > 128:
                        _last_cycle_end.popitem(last=False)
            except Exception:
                pass
