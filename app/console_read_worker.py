"""One bounded consolidator lane hosted by the existing controller process."""

from dataclasses import dataclass
import json
import math
import os
import time
from threading import Event, Thread

from app import console_read_models, executive_exports
from app import executive_summary_automation as automation
from app import executive_automation as scheduled
from app import executive_report_worker as reports
from app import host_resources


@dataclass(frozen=True)
class Budget:
    batch_size: int = 200
    budget_seconds: float = 2.0
    idle_seconds: float = 5.0
    max_batch_size: int = 1000

    def __post_init__(self):
        if (isinstance(self.batch_size, bool) or not isinstance(self.batch_size, int)
                or not 1 <= self.batch_size <= 1000
                or type(self.max_batch_size) is not int or not self.batch_size <= self.max_batch_size <= 1000
                or not math.isfinite(self.budget_seconds) or not .01 <= self.budget_seconds <= 30
                or not math.isfinite(self.idle_seconds) or not .25 <= self.idle_seconds <= 60):
            raise ValueError("Invalid console read-model resource budget")

    @classmethod
    def from_environment(cls, environment=None):
        values = os.environ if environment is None else environment
        try:
            return cls(batch_size=int(values.get("RAIJIN_CONSOLE_READ_BATCH_SIZE", "200")),
                       budget_seconds=float(values.get("RAIJIN_CONSOLE_READ_BUDGET_SECONDS", "2")),
                       idle_seconds=float(values.get("RAIJIN_CONSOLE_READ_IDLE_SECONDS", "5")),
                       max_batch_size=int(values.get("RAIJIN_CONSOLE_READ_MAX_BATCH_SIZE", "1000")))
        except (ValueError, TypeError, OverflowError):
            raise ValueError("Invalid console read-model resource budget") from None


class AdaptiveBatch:
    """Resource/latency feedback inside the hard cap, never a second writer.

    Increase only after two cheap, occupied units with resource headroom.
    Slow SQL/rollback backs off toward the base; resource pressure can go lower.
    The memory allowance includes Root's multiple transient packet copies.
    """
    def __init__(self, budget):
        self.budget, self.size, self.fast = budget, budget.batch_size, 0

    def reduce(self, *, resource=False):
        # Fixed metadata/commit latency must not collapse a healthy inventory
        # to one object/turn. Only measured resource pressure lowers the floor.
        floor = 1 if resource else min(self.size,self.budget.batch_size)
        self.size, self.fast = max(floor, self.size // 2), 0

    def choose(self, sample):
        if sample is None:
            self.size, self.fast = min(self.size, self.budget.batch_size), 0
            return self.size
        cap = max(1, min(self.budget.max_batch_size, sample.memory_headroom_bytes // (256 * 1024)))
        if (sample.load_ratio >= .65 or sample.io_wait_ratio is not None and sample.io_wait_ratio >= .15
                or sample.memory_headroom_bytes < 256 * host_resources.MIB):
            self.reduce(resource=True)
        self.size = min(self.size, cap)
        return self.size

    def observe(self, result, elapsed, sample):
        if result.get('state') in {'BUSY','PAUSED'}:
            self.reduce()
            return
        if result.get('preparation_lane') in {'SHARED','PUBLICATION'}:
            # Catalog/bulk-copy latency must not undo growth earned by
            # productive source turns. Resource pressure is still checked on
            # EVERY loop by Admission/choose; rollback still reduces the size.
            return
        if result.get('preparation_lane') == 'SOURCE_INPUT':
            elapsed = result['processing_seconds']
        if elapsed >= self.budget.budget_seconds * .9:
            self.reduce()
            return
        paid = int(result.get('processed', 0)) + int(result.get('inventory_processed', 0))
        healthy = (sample is not None and sample.load_ratio < .65
            and (sample.io_wait_ratio is None or sample.io_wait_ratio < .15)
            and sample.memory_headroom_bytes >= 256 * host_resources.MIB)
        if healthy and not result.get('scan_only') and paid >= self.size // 2 and paid > 0 and elapsed < self.budget.budget_seconds * .6:
            self.fast += 1
            if self.fast >= 2:
                self.size = min(self.budget.max_batch_size, max(self.size + 1, self.size * 3 // 2))
                self.fast = 0
        else:
            self.fast = 0


class Telemetry:
    """One bounded, allowlisted log window, included in diagnostic bundles.

    No per-object logs/SQL/bucket names or credentials. Wall time includes
    admission and acknowledgements; phase sums are subsets, not additive totals.
    Windows survive container recreation in the host's existing service log.
    """
    def __init__(self):
        self.started = time.monotonic()
        self.counters, self.seconds = {}, {}

    def record(self, result, elapsed, *, consumer=False):
        lane = 'CONSUMER' if consumer else result.get('preparation_lane')
        if lane not in {'CONSUMER','SOURCE_INPUT','SHARED','PUBLICATION'}:
            lane = result.get('state') if result.get('state') in {'PAUSED','BUSY','RESOURCE_PAUSED','ERROR'} else 'GENERAL'
        self.counters[lane] = self.counters.get(lane,0)+1
        for key,value in [('unit_seconds',elapsed)]+[(key,result.get(key,0)) for key in (
                'maintenance_admission_seconds','maintenance_finish_seconds','processing_seconds',
                'input_seconds','publication_seconds')]:
            if type(value) in (int,float) and math.isfinite(value) and value>=0:
                self.seconds[key] = self.seconds.get(key,0.)+value
        for key in ('processed','inventory_processed','publication_pages','publication_copied_objects'):
            if key.startswith('publication_') and key not in result:
                continue  # Do not add meaningless zero fields to other lanes.
            value=result.get(key,0)
            if type(value) is int and value>=0:
                self.counters[key]=self.counters.get(key,0)+value

    def waited(self, elapsed):
        self.seconds['poll_wait_seconds']=self.seconds.get('poll_wait_seconds',0.)+max(0.,elapsed)

    def emit(self, *, force=False):
        elapsed = time.monotonic()-self.started
        if (force or elapsed>=60) and self.counters:
            try:
                print('console preparation telemetry: '+json.dumps(dict(protocol=1,window_seconds=round(elapsed,6),
                    counters=self.counters,seconds={k:round(v,6) for k,v in self.seconds.items()}),sort_keys=True),flush=True)
            except (OSError,ValueError):
                pass  # Optional diagnostics must never stop the only writer.
            self.started=time.monotonic()
            self.counters, self.seconds = {}, {}


def start(engine, *, budget=None):
    budget = Budget.from_environment() if budget is None else budget
    if not isinstance(budget, Budget):
        raise ValueError("Invalid console read-model resource budget")
    stop = Event()
    admission = automation.Admission()
    adaptive = AdaptiveBatch(budget)

    def loop():
        telemetry = Telemetry()
        delay = 1.0
        executive_turn = False
        consumer_turn = 0
        next_preparation = 0.0
        while not stop.is_set():
            unit_started = time.monotonic()
            try:
                if not admission.allowed():
                    adaptive.reduce(resource=True)
                    telemetry.record({'state':'RESOURCE_PAUSED'},time.monotonic()-unit_started)
                    waiting=time.monotonic()
                    stop.wait(budget.idle_seconds)
                    telemetry.waited(time.monotonic()-waiting)
                    telemetry.emit()
                    continue
                if time.monotonic() >= next_preparation:
                    next_preparation = time.monotonic()+60
                    automation.prepare(engine)
                # Alternate paid consumer opportunities with producer turns.
                # One CSV cannot start another consolidator or starve the Root.
                consumers=(executive_exports.advance,scheduled.advance,scheduled.publish,reports.advance,reports.publish)
                consumed=False
                if executive_turn:
                    consumed=consumers[consumer_turn % len(consumers)](engine)
                    consumer_turn+=1
                if consumed:
                    result = {'processed':1}
                else:
                    sample = admission.sample
                    size = adaptive.choose(sample)
                    started = time.monotonic()
                    result = console_read_models.consume_if_enabled(
                        engine, batch_size=size, budget_seconds=budget.budget_seconds)
                    adaptive.observe(result, time.monotonic()-started, sample)
                executive_turn = not executive_turn
                delay = _poll_delay(result,budget)
                telemetry.record(result,time.monotonic()-unit_started,consumer=consumed)
            except Exception as error:
                adaptive.reduce()
                telemetry.record({'state':'ERROR'},time.monotonic()-unit_started)
                # SQL/URL/credentials must not appear in controller logs.
                print(f"console consolidator transaction failed: {console_read_models.safe_error_code(error)}", flush=True)
                delay = min(60.0, max(5.0, delay * 2))
            waiting=time.monotonic()
            stop.wait(delay)
            telemetry.waited(time.monotonic()-waiting)
            telemetry.emit()
        telemetry.emit(force=True)

    thread = Thread(target=loop, name="console-consolidator", daemon=False)
    thread.start()

    def close():
        stop.set()
        # Never acknowledge controller shutdown while a writer still exists.
        # Production SQL/lock timeouts bound statements; the unit is atomic.
        thread.join()

    return close


def _poll_delay(result,budget):
    # Directory/cursor probes consume the unit's budget, but must not turn an
    # otherwise idle controller into continuous .25-second polling/writes.
    active=result.get('processed') or result.get('inventory_processed')
    return .25 if active and not result.get('scan_only') else budget.idle_seconds
