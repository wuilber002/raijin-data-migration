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
from functools import wraps

BUCKETS_MS = (10, 50, 100, 250, 500, 1000, 2000, 5000, 10000, 30000)
PHASES = frozenset(('executor_wait', 'completion_observation', 'slot_reuse',
    'settle', 'settle_commit', 'priority_refresh', 'bandwidth_refresh',
    'wave_reconcile', 'lease_renewal', 'ready_count', 'capacity', 'capacity_policy',
    'yield_check', 'critical_handoff', 'claim', 'submit', 'refill_commit'))
SIZE_BUCKETS = (1024, 1024**2, 10 * 1024**2, 100 * 1024**2, 1024**3)
_outbox = None
_output_lock = threading.Lock()
_last_output = OrderedDict()
_output_thread = None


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


def _emit_console(payload):
    """Never block the transfer on logging; samples may be dropped."""
    global _output_thread, _outbox
    now = time.monotonic()
    source = payload['source_id']
    with _output_lock:
        if _outbox is None:
            _outbox = queue.Queue(maxsize=64)
        last, suppressed = _last_output.pop(source, (float('-inf'), 0))
        if now - last < 60:
            _remember_output(source, last, suppressed + 1)
            return
        payload['suppressed_windows'] = suppressed
        try:
            _outbox.put_nowait('RAIJU_TRANSFER_TIMING ' + json.dumps(payload, separators=(',', ':')))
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
        try:
            return fn(*args, **kwargs)
        finally:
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
    def submitted(self, slot):
        if not self.enabled:
            return
        previous = self.idle.pop(slot, None)
        if previous is not None:
            self.observe('slot_reuse', max(0.0, self.clock() - previous))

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
        if not values and not self.missing_completions and not self.occupancy['samples']:
            return
        payload = {'protocol': 1, 'source_id': self.source_id, 'window_seconds': round(duration, 3),
                   'bucket_upper_ms': BUCKETS_MS, 'phases': values,
                   'unobserved_completions': self.missing_completions, 'open_slots': len(self.idle),
                   'size_bucket_upper_bytes': SIZE_BUCKETS, 'worker_calls': self.completions,
                   'occupancy_samples': self.occupancy,
                   'final': final}
        self.missing_completions = 0
        self.completions = {'returned': 0, 'raised_or_cancelled': 0, 'requested_bytes_by_size': [0] * (len(SIZE_BUCKETS) + 1),
                            'objects_by_size': [0] * (len(SIZE_BUCKETS) + 1)}
        self.occupancy = {'samples': 0, 'active_sum': 0, 'target_sum': 0, 'active_max': 0}
        try:
            self.emit(payload)
        except Exception:
            # Diagnostics must never fail a transfer or its recovery path.
            pass

    def __enter__(self):
        return self

    def set_enabled(self, enabled):
        enabled = bool(enabled)
        if enabled == self.enabled:
            return
        if self.enabled:
            self.flush(final=True)
        self.enabled = enabled
        self.idle.clear()
        if enabled:
            self.started = self.clock()

    def __exit__(self, *_):
        self.flush(final=True)
