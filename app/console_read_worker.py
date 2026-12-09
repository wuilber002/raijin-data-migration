"""One bounded consolidator lane hosted by the existing controller process."""

from dataclasses import dataclass
import math
import os
import time
from threading import Event, Thread

from app import console_read_models, executive_exports
from app import executive_summary_automation as automation
from app import executive_automation as scheduled
from app import executive_report_worker as reports


@dataclass(frozen=True)
class Budget:
    batch_size: int = 200
    budget_seconds: float = 2.0
    idle_seconds: float = 5.0

    def __post_init__(self):
        if (isinstance(self.batch_size, bool) or not isinstance(self.batch_size, int)
                or not 1 <= self.batch_size <= 1000
                or not math.isfinite(self.budget_seconds) or not .01 <= self.budget_seconds <= 30
                or not math.isfinite(self.idle_seconds) or not .25 <= self.idle_seconds <= 60):
            raise ValueError("Invalid console read-model resource budget")

    @classmethod
    def from_environment(cls, environment=None):
        values = os.environ if environment is None else environment
        try:
            return cls(batch_size=int(values.get("RAIJIN_CONSOLE_READ_BATCH_SIZE", "200")),
                       budget_seconds=float(values.get("RAIJIN_CONSOLE_READ_BUDGET_SECONDS", "2")),
                       idle_seconds=float(values.get("RAIJIN_CONSOLE_READ_IDLE_SECONDS", "5")))
        except (ValueError, TypeError, OverflowError):
            raise ValueError("Invalid console read-model resource budget") from None


def start(engine, *, budget=None):
    budget = Budget.from_environment() if budget is None else budget
    if not isinstance(budget, Budget):
        raise ValueError("Invalid console read-model resource budget")
    stop = Event()
    admission = automation.Admission()

    def loop():
        delay = 1.0
        executive_turn = False
        consumer_turn = 0
        next_preparation = 0.0
        while not stop.is_set():
            try:
                if not admission.allowed():
                    stop.wait(budget.idle_seconds)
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
                    result = console_read_models.consume_if_enabled(
                        engine, batch_size=budget.batch_size, budget_seconds=budget.budget_seconds)
                executive_turn = not executive_turn
                delay = _poll_delay(result,budget)
            except Exception as error:
                # SQL/URL/credentials must not appear in controller logs.
                print(f"console consolidator transaction failed: {console_read_models.safe_error_code(error)}", flush=True)
                delay = min(60.0, max(5.0, delay * 2))
            stop.wait(delay)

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
