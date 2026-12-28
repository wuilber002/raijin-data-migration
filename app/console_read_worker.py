"""Bounded statistics producer and independent executive export consumer lane."""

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
from app import host_resources, maintenance
from app import transfer_planning_rate
from app import executive_copy_estimate
from app import source_wave_statistics
from app import console_preparation_timing as preparation_timing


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
    def __init__(self, budget, *, clock=time.monotonic):
        self.budget, self.size, self.fast = budget, budget.batch_size, 0
        self.clock = clock
        self.io_since = self.io_reduced_at = None
        self.decision = 'NORMAL'

    def reduce(self, *, resource=False, sustained_io=False):
        # Fixed metadata/commit latency must not collapse a healthy inventory
        # to one object/turn. Only measured resource pressure lowers the floor.
        floor = 1 if resource else min(self.size,self.budget.batch_size)
        self.size, self.fast = max(floor, self.size // 2), 0
        if not sustained_io:
            self.io_since = None

    def choose(self, sample):
        self.decision = 'NORMAL'
        if sample is None:
            self.size, self.fast = min(self.size, self.budget.batch_size), 0
            self.io_since = None
            self.decision = 'TELEMETRY_UNAVAILABLE'
            return self.size
        cap = max(1, min(self.budget.max_batch_size, sample.memory_headroom_bytes // (256 * 1024)))
        # Hard pressure remains immediate. Moderate I/O is sampled at every
        # unit, often ~50 ms apart: do not exponentially punish a short spike.
        hard = (sample.load_ratio >= .65 or sample.memory_headroom_bytes < 256 * host_resources.MIB
            or sample.io_wait_ratio is not None and sample.io_wait_ratio >= .35)
        if hard:
            self.io_since = None
            self.reduce(resource=True)
            self.decision = 'HARD_RESOURCE_BACKOFF'
        elif sample.io_wait_ratio is not None and sample.io_wait_ratio >= .15:
            instant = self.clock()
            if self.io_since is None:
                self.io_since = instant
            self.fast = 0  # Moderate pressure never earns growth credit.
            self.decision = 'IO_OBSERVING'
            if instant-self.io_since >= 3:
                self.decision = 'IO_COOLDOWN'
                if self.io_reduced_at is None or instant-self.io_reduced_at >= 5:
                    self.reduce(resource=True,sustained_io=True)
                    self.io_reduced_at = instant
                    self.decision = 'IO_BACKOFF'
        else:
            self.io_since = None
        self.size = min(self.size, cap)
        return self.size

    def observe(self, result, elapsed, sample):
        if result.get('state') in {'BUSY','PAUSED'}:
            self.reduce()
            return
        publication = result.get('preparation_lane') == 'PUBLICATION'
        if result.get('preparation_lane') == 'SHARED' or (publication and self.size >= self.budget.batch_size):
            # Catalog/bulk-copy latency must not undo input growth or earn
            # growth above the base. Publication MAY restore a pressure-reduced
            # packet to the base: otherwise a source with no remaining inputs
            # stays at one copied row/page forever after a transient pause.
            return
        if publication and not (result.get('publication_copied_objects',0)>0
                and result.get('publication_pages',0)>0):
            self.fast = 0
            return
        if result.get('preparation_lane') == 'SOURCE_INPUT':
            elapsed = result['processing_seconds']
        if elapsed >= self.budget.budget_seconds * .9:
            if publication:
                self.fast = 0
            else:
                self.reduce()
            return
        paid = (int(result['publication_copied_objects']) if publication else
            int(result.get('processed', 0)) + int(result.get('inventory_processed', 0)))
        healthy = (sample is not None and sample.load_ratio < .65
            and (sample.io_wait_ratio is None or sample.io_wait_ratio < .15)
            and sample.memory_headroom_bytes >= 256 * host_resources.MIB)
        if healthy and not result.get('scan_only') and paid >= self.size // 2 and paid > 0 and elapsed < self.budget.budget_seconds * .6:
            self.fast += 1
            if self.fast >= 2:
                ceiling = self.budget.batch_size if publication else self.budget.max_batch_size
                self.size = min(ceiling, max(self.size + 1, self.size * 3 // 2))
                self.fast = 0
        else:
            self.fast = 0


class Telemetry:
    """One bounded, allowlisted log window, included in diagnostic bundles.

    No per-object logs/SQL/bucket names or credentials. Wall time includes
    admission and acknowledgements; phase sums are subsets, not additive totals.
    Windows survive container recreation in the host's existing service log.
    """
    def __init__(self, mode='combined'):
        self.started = time.monotonic()
        self.mode = mode
        self.counters, self.seconds = {}, {}
        self.adaptive_batch = {}
        self.publication_scopes = set()
        self.phase_timings = {}

    def record(self, result, elapsed, *, consumer=False, batch_size=None,next_batch_size=None,sample=None,
            batch_decision=None):
        lane = 'CONSUMER' if consumer else result.get('preparation_lane')
        if lane not in {'CONSUMER','SOURCE_INPUT','SHARED','PUBLICATION'}:
            lane = result.get('state') if result.get('state') in {'PAUSED','BUSY','RESOURCE_PAUSED','ERROR'} else 'GENERAL'
        self.counters[lane] = self.counters.get(lane,0)+1
        # Fixed keys only: never log a generation, scope or raw phase.
        if self.mode == 'producer':
            unit = result.get('flight_scope')
            if isinstance(unit, dict):
                for phase in ('ROOT_PENDING', 'PANEL_PENDING', 'COVERAGE_REQUESTED', 'READMITTED'):
                    if unit.get('phase') == phase:
                        key = 'flight_' + phase.lower()
                        self.counters[key] = self.counters.get(key, 0) + 1
                        break
            if result.get('flight_coverage_pending') or result.get('flight_coverage_advanced'):
                key = 'flight_coverage_wait' if result.get('flight_coverage_pending') else 'flight_coverage_advanced'
                self.counters[key] = self.counters.get(key, 0) + 1
        if not consumer and self.mode!='consumers':
            phases=self.phase_timings.setdefault(lane,dict(measured_units=0,unmeasured_units=0,
                failed_units=0,seconds={},sql_calls={}))
            timing=result.get('preparation_timing')
            if preparation_timing.valid(timing):
                phases['measured_units']+=1
                phases['failed_units']+=int(timing.get('outcome')=='FAILED')
                if 'capture_lock_upper_bound_seconds' in timing:
                    bound=timing['capture_lock_upper_bound_seconds']
                    locks=phases.setdefault('capture_lock_upper_bound',dict(units=0,total_seconds=0.,max_seconds=0.))
                    locks['units']+=1
                    locks['total_seconds']+=bound
                    locks['max_seconds']=max(locks['max_seconds'],bound)
                for field in ('seconds','sql_calls'):
                    for name,value in timing[field].items():
                        phases[field][name]=phases[field].get(name,0)+value
                if 'details' in timing:
                    details=phases.setdefault('details',dict(measured_units=0,seconds={},sql_calls={}))
                    details['measured_units']+=1
                    for field in ('seconds','sql_calls'):
                        for name,value in timing['details'][field].items():
                            details[field][name]=details[field].get(name,0)+value
            else:
                phases['unmeasured_units']+=1
        if 'publication_copied_objects' in result:
            self.publication_scopes.add('ALL_EXECUTIVE_PATHS_V1' if result.get('publication_metrics_scope')
                == 'ALL_EXECUTIVE_PATHS_V1' else 'LEGACY_DEDICATED_ONLY')
        for key,value in [('unit_seconds',elapsed)]+[(key,result.get(key,0)) for key in (
                'maintenance_admission_seconds','maintenance_finish_seconds','processing_seconds',
                'input_seconds','publication_seconds','participant_admission_seconds','participant_finish_seconds')]:
            if type(value) in (int,float) and math.isfinite(value) and value>=0:
                self.seconds[key] = self.seconds.get(key,0.)+value
        for key in ('processed','inventory_processed','publication_pages','publication_copied_objects'):
            if key.startswith('publication_') and key not in result:
                continue  # Do not add meaningless zero fields to other lanes.
            value=result.get(key,0)
            if type(value) is int and value>=0:
                self.counters[key]=self.counters.get(key,0)+value
        batch = self.adaptive_batch
        if batch_decision in {'NORMAL','TELEMETRY_UNAVAILABLE','HARD_RESOURCE_BACKOFF','SQL_TIMEOUT_BACKOFF',
                'IO_OBSERVING','IO_COOLDOWN','IO_BACKOFF'}:
            decisions=batch.setdefault('decisions',{})
            decisions[batch_decision]=decisions.get(batch_decision,0)+1
        if type(batch_size) is int and 1<=batch_size<=1000:
            batch['requested_min']=min(batch.get('requested_min',batch_size),batch_size)
            batch['requested_max']=max(batch.get('requested_max',batch_size),batch_size)
            batch['requested_last']=batch_size
            if type(next_batch_size) is int and batch_size<next_batch_size<=1000:
                batch['growth_turns']=batch.get('growth_turns',0)+1
        if type(next_batch_size) is int and 1<=next_batch_size<=1000:
            batch['next_limit']=next_batch_size
        if isinstance(sample,host_resources.Snapshot):
            batch['load_ratio_max']=max(batch.get('load_ratio_max',0),sample.load_ratio)
            if sample.io_wait_ratio is not None:
                batch['io_wait_ratio_max']=max(batch.get('io_wait_ratio_max',0),sample.io_wait_ratio)
            batch['memory_headroom_min_bytes']=min(batch.get('memory_headroom_min_bytes',
                sample.memory_headroom_bytes),sample.memory_headroom_bytes)

    def waited(self, elapsed):
        self.seconds['poll_wait_seconds']=self.seconds.get('poll_wait_seconds',0.)+max(0.,elapsed)

    def emit(self, *, force=False):
        elapsed = time.monotonic()-self.started
        if (force or elapsed>=60) and self.counters:
            try:
                value=dict(protocol=1,worker_mode=self.mode,window_seconds=round(elapsed,6),
                    counters=self.counters,seconds={k:round(v,6) for k,v in self.seconds.items()})
                if self.adaptive_batch:
                    value['adaptive_batch']=self.adaptive_batch
                if self.publication_scopes:
                    value['publication_metrics_scope']=(next(iter(self.publication_scopes))
                        if len(self.publication_scopes)==1 else 'MIXED')
                if any(item['measured_units'] for item in self.phase_timings.values()):
                    value['preparation_timing']=dict(protocol=1,lanes={name:{**item,
                        'seconds':{k:round(v,6) for k,v in item['seconds'].items()}}
                        for name,item in self.phase_timings.items()})
                print('console preparation telemetry: '+json.dumps(value,sort_keys=True),flush=True)
            except (OSError,ValueError):
                pass  # Optional diagnostics must never stop the only writer.
            self.started=time.monotonic()
            self.counters, self.seconds = {}, {}
            self.adaptive_batch = {}
            self.publication_scopes = set()
            self.phase_timings = {}


class FlightWindow:
    """One explicitly enrolled scope, with at most one replacement point."""
    def __init__(self, generation, budget):
        if (type(generation) is not str or len(generation) != 32
                or any(c not in '0123456789abcdef' for c in generation)):
            raise ValueError('Invalid private timeline generation')
        self.generation = generation
        self.seconds = budget.budget_seconds
        self.deadline = None
        self.remaining = 128
        self.handoff = False
        self.windows = 32
        self.reserve = 0.
        self.resume_available = True
        self.checkpointed = False
        self.refresh_available = True
        self.draining = 0
        self.refresh_credit = 0
        self.refresh = False
        self.coverage_requested = False
        self.handoff_retry = True

    def retry_shared_timeout(self):
        """Charge the failed shared turn; allow only one fresh admission."""
        if not self.handoff_retry or not self.handoff or not self.remaining:
            return False
        self.handoff_retry = False
        if self.draining:
            self.draining -= 1
            return self.draining > 0
        self.windows -= 1
        return self.windows > 0

    def _yield_window(self):
        # A checkpointed generation gets one more admission only after a
        # compatible shared turn. Never replenish the private unit budget.
        if self.windows == 1 and not (self.resume_available and self.checkpointed):
            self.remaining = 0
            return False
        self.handoff = True
        return True

    def options(self, size):
        now = time.monotonic()
        if self.deadline is None:
            self.deadline = now + self.seconds
        left = self.deadline - now
        if self.remaining <= 0 or size < 3:
            self.remaining = 0
            return None
        if left < max(.01, self.reserve):
            self._yield_window()
            return None
        self.remaining -= 1
        return dict(_flight_scope=self.generation, budget_seconds=left,
                    **({'_flight_refresh': True} if self.refresh else {}),
                    **({'_flight_renew': True} if self.refresh and not self.coverage_requested else {}),
                    batch_size=size, defer_pending_diagnostics=True)

    def _wait_for_shared(self):
        # Charge ordinary producer turns at their normal cadence; do not
        # add private work or renew the caller's budget on a material write.
        self.refresh_available = False
        self.draining = 128
        self.refresh_credit = 0
        self.handoff = True
        self.checkpointed = False
        self.reserve = 0.
        return True

    def advance(self, result):
        unit = result.get('flight_scope')
        if self.draining:
            self.draining -= 1
            if (result.get('state') == 'SHADOW' and result.get('scan_only')
                    and not result.get('processed') and not result.get('flight_coverage_pending')):
                self.refresh_credit = self.draining
                self.draining = 0
                self.handoff = False
                self.refresh = True
                self.deadline = None
                return True
            if result.get('state') != 'SHADOW' or not self.draining:
                self.remaining = 0
                self.handoff = False
                return False
            return True
        if self.handoff:
            self.handoff = False
            self.windows -= 1
            self.deadline = None
            self.reserve = 0.
            unchanged = (result.get('scan_only') and not result.get('processed')
                or 0 < result.get('flight_unchanged_queue', 0) == result.get('processed'))
            advanced = result.get('flight_progress_owner') == self.generation
            if (result.get('state') == 'SHADOW' and not (unchanged or advanced)
                    and self.refresh_available and self.windows and self.remaining
                    and type(result.get('version')) is int and result['version'] > 0):
                return self._wait_for_shared()
            if result.get('state') != 'SHADOW' or not (unchanged or advanced):
                self.remaining = 0
            elif not self.windows:
                if not (self.resume_available and self.checkpointed):
                    self.remaining = 0
                else:
                    self.resume_available = False
                    self.windows = 32
                    self.checkpointed = False
            # Compatible handoffs preserve the generation's last checkpoint.
            # A panel wait is not progress, but it cannot erase earlier work.
            # A material change resets this credit in _wait_for_shared.
            return bool(self.remaining)
        if unit and unit['phase'] == 'STALE' and self.refresh_available and self.windows > 1 and self.remaining:
            self.windows -= 1
            return self._wait_for_shared()
        if self.refresh:
            self.refresh = False
            # A transfer may commit between the last idle shared transaction
            # and the replacement check. Resume that same drain, never a new
            # allowance. No private point was built by ROOT_PENDING.
            if unit and unit['phase'] == 'ROOT_PENDING':
                if not self.refresh_credit or not self.remaining:
                    self.remaining = 0
                    return False
                self.draining, self.refresh_credit = self.refresh_credit, 0
                self.handoff = True
                return True
            self.refresh_credit = 0
            if unit and unit['phase'] == 'COVERAGE_REQUESTED':
                if self.coverage_requested or not self.remaining or self.windows <= 1:
                    self.remaining = 0
                    return False
                self.coverage_requested = True
                self.windows -= 1
                return self._wait_for_shared()
            if unit and unit['phase'] == 'READMITTED':
                new = unit.get('generation')
                if (type(new) is not str or len(new) != 32 or new == self.generation
                        or any(c not in '0123456789abcdef' for c in new)):
                    self.remaining = 0
                    return False
                self.generation = new
        if unit and unit['phase'] in ('ROOT_PENDING', 'PANEL_PENDING'):
            return bool(self.remaining) and self._yield_window()
        if (not unit or unit['done'] or not unit['used']
                or unit['phase'] in {'CLOSURE_CHANGED', 'PROJECTION_PENDING',
                    'PROJECTION_UNAVAILABLE', 'UNAVAILABLE',
                    'REPLAY_PENDING', 'IDLE_GEOMETRY_PREPARING',
                    'IDLE_LINKS_PREPARING', 'IDLE_COMPANION_BUSY', 'DEFERRED'}
                or not self.remaining):
            self.remaining = 0
        else:
            self.checkpointed = True
            self.reserve = min(self.seconds * .75, max(self.reserve,
                result.get('processing_seconds', 0.) * 1.5, self.seconds * .35))
            if time.monotonic() + self.reserve >= self.deadline:
                return self._yield_window()
        return bool(self.remaining)


class WaveSamplingCadence:
    """Limit aggregate pressure across distinct waves, never sleep the producer."""

    def __init__(self):
        self.due = 0.
        self.delay = 2.

    def refresh(self, engine, telemetry):
        now = time.monotonic()
        if now < self.due:
            return
        self.due = now + 2.
        outcome = source_wave_statistics.advance(engine)
        if outcome not in ('UPDATED', 'DEFERRED'):
            return
        counter = 'wave_samples_updated' if outcome == 'UPDATED' else 'wave_samples_deferred'
        telemetry.counters[counter] = telemetry.counters.get(counter, 0) + 1
        if outcome == 'UPDATED':
            self.delay = 2.
        else:
            # A timed-out turn can consume 1.5 s of the 2 s period. Leave
            # time for shared publications even if the next wave also times out.
            self.due = time.monotonic() + self.delay
            self.delay = min(8., self.delay * 2)


def start(engine, *, budget=None, mode='combined', stop=None, boundary=None, blocking=False,
          _flight_scope=None):
    """Run one lane. Production selects producer (Kei) or consumers (Shin).

    Combined mode is retained for embedded/test callers, never the production
    controller. The database advisory lock remains the final single-writer fence.
    A producer acknowledgement is emitted only after its durable unit finishes.
    """
    if mode not in {'combined', 'producer', 'consumers'}:
        raise ValueError('Invalid console worker mode')
    budget = Budget.from_environment() if budget is None else budget
    if not isinstance(budget, Budget):
        raise ValueError("Invalid console read-model resource budget")
    if _flight_scope is not None and mode != 'producer':
        raise ValueError('Timeline preparation requires the producer')
    flight = FlightWindow(_flight_scope, budget) if _flight_scope is not None else None
    stop = Event() if stop is None else stop
    admission = automation.Admission()
    adaptive = AdaptiveBatch(budget)

    def loop():
        telemetry = Telemetry(mode)
        cadence = ProducerCadence(budget)
        delay = 1.0
        executive_turn = False
        consumer_turn = 0
        next_preparation = 0.0
        next_copy_estimate = 0.0
        wave_sampling = WaveSamplingCadence()
        while not stop.is_set():
            unit_started = time.monotonic()
            token = None
            healthy = True
            consumed = False
            result = {'processed':0}
            participant_admission = participant_finish = 0.
            chosen_size = None
            private = None
            shared_attempt = False
            batch_decision = None
            try:
                if mode == 'producer':
                    admission_started = time.monotonic()
                    token = maintenance.admit(engine, 'raikou-kei', worker=True)
                    participant_admission = time.monotonic()-admission_started
                if mode == 'producer' and token is None:
                    result = {'state':'PAUSED','processed':0}
                elif not admission.allowed():
                    adaptive.reduce(resource=True)
                    result = {'state':'RESOURCE_PAUSED','processed':0}
                else:
                    if mode != 'consumers':
                        try:
                            wave_sampling.refresh(engine, telemetry)
                        except Exception as error:
                            code = console_read_models.safe_error_code(error)
                            print(f"source wave statistics refresh failed: {code}", flush=True)
                    if mode != 'consumers' and time.monotonic() >= next_copy_estimate:
                        next_copy_estimate = time.monotonic()+5
                        try:
                            executive_copy_estimate.advance(engine)
                        except Exception as error:
                            code = console_read_models.safe_error_code(error)
                            print(f"executive copy estimate refresh failed: {code}", flush=True)
                    if mode != 'consumers' and time.monotonic() >= next_preparation:
                        next_preparation = time.monotonic()+60
                        automation.prepare(engine)
                        try:
                            transfer_planning_rate.refresh(engine)
                        except Exception as error:
                            code = console_read_models.safe_error_code(error)
                            print(f"transfer planning rate refresh failed: {code}", flush=True)
                    # Combined is embedded compatibility only. Production has
                    # independent producer and consumer process opportunities.
                    consumers=(executive_exports.advance,scheduled.advance,scheduled.publish,reports.advance,reports.publish)
                    if mode == 'consumers' or mode == 'combined' and executive_turn:
                        consumer=consumers[consumer_turn % len(consumers)]
                        consumer_turn+=1
                        consumed=consumer(engine)
                    if consumed:
                        result = {'processed':1}
                    elif mode != 'consumers':
                        sample = admission.sample
                        size = adaptive.choose(sample)
                        chosen_size = size
                        batch_decision = adaptive.decision
                        started = time.monotonic()
                        options = dict(batch_size=size, budget_seconds=budget.budget_seconds)
                        if mode == 'producer':
                            options['defer_pending_diagnostics'] = True
                        private = flight.options(size) if flight and flight.remaining and not flight.handoff else None
                        if private:
                            result = console_read_models.consume(engine, **private)
                        elif flight and flight.remaining and flight.handoff:
                            shared_attempt = True
                            result = console_read_models.consume(engine, _flight_handoff=flight.generation, **options)
                            shared_attempt = False
                            adaptive.observe(result, time.monotonic()-started, sample)
                        else:
                            result = console_read_models.consume_if_enabled(engine, **options)
                            adaptive.observe(result, time.monotonic()-started, sample)
                    executive_turn = not executive_turn
                delay = _poll_delay(result,budget)
                if mode == 'producer':
                    delay = cadence.delay(result)
                    if flight and (private or flight.remaining):
                        draining = flight.draining
                        readmitting = flight.handoff and flight.windows == 1
                        more = flight.advance(result)
                        if draining or flight.draining:
                            # Yield a stale private point promptly. Subsequent
                            # shared work keeps its ordinary pressure cadence.
                            delay = .05 if private else max(.05, delay)
                            if result.get('flight_coverage_pending'):
                                delay = min(delay, .25)
                        elif readmitting and more:
                            # Give the ordinary producer its normal cadence
                            # before requesting maintenance/resource admission.
                            delay = max(delay, .25)
                        elif 'flight_scope' in result or more:
                            # Re-enter maintenance and resource admission between
                            # pages. Return to shared work promptly on handoff.
                            delay = .01 if more and not flight.handoff else .05
            except Exception as error:
                healthy = False
                error_code = console_read_models.safe_error_code(error)
                if flight and not (shared_attempt and error_code in {
                                       'RAW_EPOCH_TIME_BUDGET', 'STATEMENT_CANCELED'}
                                   and flight.retry_shared_timeout()):
                    flight.remaining = 0
                if chosen_size is not None and error_code == 'STATEMENT_CANCELED':
                    # A repeated SQL timeout at the configured base packet
                    # otherwise retries the same failing unit indefinitely.
                    # Only an actual cancellation may cross that floor; fixed
                    # successful overhead still keeps the normal base floor.
                    adaptive.reduce(resource=True)
                    batch_decision = 'SQL_TIMEOUT_BACKOFF'
                else:
                    adaptive.reduce()
                cadence.empty_credit = 0
                result = {'state':'ERROR','processed':0}
                timing=getattr(error,'console_preparation_timing',None)
                if preparation_timing.valid(timing):result['preparation_timing']=timing
                # SQL/URL/credentials must not appear in controller logs.
                label = 'console export consumer' if mode == 'consumers' else 'console consolidator'
                print(f"{label} transaction failed: {error_code}", flush=True)
                delay = min(60.0, max(5.0, delay * 2))
            finally:
                if token is not None:
                    # Failure here is deliberately fatal: never issue READY or
                    # accept another unit with an unacknowledged operation.
                    finishing_started = time.monotonic()
                    maintenance.finish(engine, token, 'raikou-kei', worker=True)
                    participant_finish = time.monotonic()-finishing_started
                if boundary:
                    boundary('READY' if healthy else 'RETRYING')
            if chosen_size is None:
                # Maintenance/consumer-only gaps are not observations of
                # sustained I/O and cannot retain a growth credit either.
                adaptive.io_since, adaptive.fast = None, 0
            if mode == 'producer':
                result.update(participant_admission_seconds=participant_admission,
                    participant_finish_seconds=participant_finish)
            telemetry.record(result,time.monotonic()-unit_started,consumer=consumed,
                batch_size=chosen_size,next_batch_size=adaptive.size if mode!='consumers' else None,
                sample=admission.sample if mode!='consumers' else None,batch_decision=batch_decision)
            waiting=time.monotonic()
            stop.wait(delay)
            telemetry.waited(time.monotonic()-waiting)
            telemetry.emit()
        telemetry.emit(force=True)

    if blocking:
        loop()
        return
    thread = Thread(target=loop, name="console-"+mode, daemon=False)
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


class ProducerCadence:
    """Work-conserving phase handoff, without hot polling an idle/locked source.

    A productive unit buys at most two immediate metadata-only follow-ups. This
    lets the shared/publication phase hand over to the next source quantum,
    instead of charging five seconds to every phase. No progress means the
    credits run out; maintenance and pressure remain gates on every attempt.
    """
    def __init__(self, budget):
        self.budget, self.empty_credit = budget, 0

    def delay(self, result):
        if result.get('state') in {'BUSY', 'PAUSED', 'RESOURCE_PAUSED', 'SUSPENDED', 'OFF', 'ERROR'}:
            self.empty_credit = 0
            return self.budget.idle_seconds
        if _poll_delay(result, self.budget) == .25:
            self.empty_credit = 2
            return .05
        if (self.empty_credit and result.get('state') == 'BUILDING'
                and result.get('preparation_lane') in {'SHARED', 'PUBLICATION', 'SOURCE_INPUT'}):
            self.empty_credit -= 1
            return .05
        self.empty_credit = 0
        return self.budget.idle_seconds
