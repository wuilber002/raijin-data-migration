"""Express shadow estimate. Never a dispatch or AWS authorization."""
from collections import defaultdict
from contextlib import contextmanager
from datetime import timedelta
import json
import logging
from math import ceil, isfinite

from sqlalchemy import JSON, cast, func, or_, select
from sqlalchemy.exc import DBAPIError

from app.aws_restore_semantics import s3_restore_expiry
from app.console_read_facts import timestamp
from app.express_sample_contract import (
    TTL, SAMPLES, MAX_SAMPLE_GAP, CRITICAL_WAVE_LIMIT, RATE_SAFETY_FACTOR, critical_wave_breakdown,
    limiting_rate_inputs, protected_load,
)

SCOPE = 'express/restore-slack'
FAILURE_SCOPE = 'express/restore-slack-failure'
MARGIN = 3600  # same warning horizon as console_observability
PENDING = ('RESTORE_REQUESTED', 'RESTORE_REQUEST_ACCEPTED', 'RESTORING')
PENDING_TIMED_TIERS = ('GLACIER', 'DEEP_ARCHIVE')
MAX_GROUPS = 512
MAX_ACTIVE = 128
MAX_INTERRUPTED = 16


@contextmanager
def isolated(connection, phase):
    """Keep a failed optional observation out of the public panel transaction."""
    from app.console_read_models import ProjectionUnavailable
    try:
        with connection.begin_nested():
            yield
    except (ProjectionUnavailable, DBAPIError, ValueError, TypeError, KeyError, OverflowError) as exc:
        if connection.invalidated or not connection.in_transaction():
            raise
        logging.getLogger(__name__).warning('Express observation failed: %s (%s)',
                                            phase, type(exc).__name__)


def not_superseded(point):
    """A failed observation invalidates earlier grants without erasing evidence."""
    from app import console_read_models as models
    failure = models.snapshots.alias('budget_failure').c
    return ~select(failure.version).where(
        failure.tenant_id == point.tenant_id, failure.generation == point.generation,
        failure.scope_type == FAILURE_SCOPE, failure.scope_id == 0,
        failure.version >= point.version).exists()


def settled_standard(obj, lease, active, durable):
    """A delivered STANDARD object can precede release of its queue lease."""
    return (durable is not None and lease.object_id not in active
            and obj.get('t') in ('TRANSFERRED', 'VERIFIED') and obj.get('d') == 'OCI_ACCEPTED'
            and obj.get('k') == 'STANDARD' and not obj.get('forecast_expires_at')
            and obj.get('p') == lease.size_bytes and obj.get('x') is not None
            and (durable.id, durable.source_id, durable.wave_id, durable.size_bytes)
                == (lease.object_id, lease.source_id, lease.wave_id, lease.size_bytes)
            and durable.is_current_revision is True and durable.storage_class == 'STANDARD'
            and durable.state in ('TRANSFERRED', 'VERIFIED') and durable.restore_expires_at is None
            and durable.transfer_progress_bytes == lease.size_bytes and durable.transferred_at is not None
            and durable.delivery_integrity_status == 'OCI_ACCEPTED'
            and durable.delivery_integrity_verified_at is not None)


def occupancy(view, forecast):
    """Read bounded derived rows, never the durable queue or inventory."""
    from app import console_read_models as models, console_read_facts as facts
    from app.console_queue_index import positions
    if models.scopes.configuration(view.connection)['source_ids'] is not None:
        return None, 'SCOPED_CAPTURE'
    p = positions.c
    rows = view.connection.execute(select(p.object_id, p.source_id, p.wave_id, p.size_bytes, p.entity_id)
        .where(p.tenant_id == view.tenant, p.state == 'LEASED')
        .order_by(p.entity_id).limit(MAX_ACTIVE + 1)).all()
    leases = {row.object_id: row for row in rows}
    if len(rows) > MAX_ACTIVE:
        return None, 'LEASE_LIMIT'
    if len(leases) != len(rows):
        return None, 'DUPLICATE_LEASE_OBJECT'
    active = facts.live_transfer_ids(view, 'transferring_objects')
    if not active.issubset(leases):
        return None, 'ACTIVE_WITHOUT_LEASE'
    extra = multipart = 0
    batches = {}
    standard_charges = {}
    accounted = {wave['wave_id']: wave['remaining_bytes'] for wave in forecast['waves']}
    if leases:
        c = models.ledger.c
        for queue_id, raw in view.connection.execute(select(c.entity_id, func.substr(c.payload_json, 1, 8193))
                .where(c.tenant_id == view.tenant, c.entity_type == 'transfer_queue_items',
                       c.entity_id.in_([row.entity_id for row in rows]))):
            if not raw or len(raw) > 8192:
                return None, 'INVALID_QUEUE_EVIDENCE'
            batches[str(queue_id)] = json.loads(raw).get('dispatch_batch_id')
        if len(batches) != len(rows):
            return None, 'MISSING_QUEUE_EVIDENCE'
        values = view.connection.execute(select(c.entity_id, func.substr(c.payload_json, 1, 8193))
            .where(c.tenant_id == view.tenant, c.entity_type == 'objects', c.entity_id.in_(leases)))
        for identity, raw in values:
            if not raw or len(raw) > 8192:
                return None, 'INVALID_OBJECT_EVIDENCE'
            obj = json.loads(raw)
            lease = leases.pop(identity)
            progress = obj.get('p') or 0
            if ((obj.get('s'), obj.get('w'), obj.get('b')) !=
                    (lease.source_id, lease.wave_id, lease.size_bytes)
                    or not 0 <= progress <= lease.size_bytes):
                return None, 'OBJECT_LEASE_MISMATCH'
            if obj.get('t') in ('TRANSFERRED', 'VERIFIED'):
                # Retain the batch and worker charge until queue settlement.
                # Never subtract archive volume or trust partial receipts.
                durable = view.restore_checkpoint_details([identity]).get(identity)
                if settled_standard(obj, lease, active, durable):
                    continue
            if (obj.get('t') not in ('RESTORED', 'TRANSFERRING')
                    or (obj['t'] == 'TRANSFERRING') != (identity in active)):
                return None, 'OBJECT_LEASE_MISMATCH'
            remaining = lease.size_bytes - progress
            multipart += int(bool(obj.get('activity_values', {}).get('multipart_objects')))
            if obj.get('forecast_expires_at'):
                accounted[lease.wave_id] = accounted.get(lease.wave_id, 0) - remaining
                if accounted[lease.wave_id] < 0:
                    return None, 'FORECAST_VOLUME_MISMATCH'
            elif obj.get('k') in ('GLACIER', 'DEEP_ARCHIVE', None):
                return None, 'ARCHIVE_EXPIRY_UNCONFIRMED'
            else:
                extra += remaining
                key = str(lease.entity_id)
                batch = batches[key]
                if obj.get('k') == 'STANDARD' and type(batch) is int and batch > 0 and remaining:
                    standard_charges[key] = dict(batch_id=batch, object_id=identity,
                        source_id=lease.source_id, wave_id=lease.wave_id,
                        size_bytes=lease.size_bytes, remaining_bytes=remaining)
        if leases:
            return None, 'MISSING_OBJECT_EVIDENCE'
    busy = dict(leased_objects=len(rows), multipart_objects=multipart, additional_bytes=extra,
                batches=batches)
    if standard_charges:
        busy['standard_charges'] = standard_charges
    return busy, None


def pending_windows(view, now, *, estimates=None):
    """Bound work by state/class aggregates, with indexed probes per wave.

    A request timestamp plus retention is a conservative lower bound, not
    an authoritative AWS expiration. Never infer one for Intelligent-Tiering.
    With any issue, complete waves can prove risk but never capacity.
    """
    from app import main, console_read_models as models, console_read_facts as facts
    c = models.cells.c
    wave = main.Wave
    source = main.Source
    rows = view.connection.execute(select(c.scope_id, c.dimension, c.metrics_json)
        .join(wave, wave.id == c.scope_id).join(source, source.id == wave.source_id)
        .where(c.tenant_id == view.tenant, models.RESTORE_CELL_FILTER, source.archived_at.is_(None),
               # Reapproval can leave objects in RESTORE_REQUESTED with the
               # previous request timestamp. It does not imply another AWS
               # request. Preserve observed expiry evidence separately.
               wave.restore_reapproval_required.is_(False),
               wave.status != 'RESTORE_REAPPROVAL_REQUIRED',
               or_(*(c.dimension.startswith('all:' + state + ':', autoescape=True) for state in PENDING)))
        .limit(MAX_GROUPS + 1)).all()
    if len(rows) > MAX_GROUPS:
        return [], 'GROUP_LIMIT'
    volumes = defaultdict(int)
    mixed = set()
    issues = set()
    incomplete = set()
    for identity, dimension, raw in rows:
        tier = dimension.split(':', 2)[2]
        if tier in ('STANDARD', 'INTELLIGENT_TIERING', 'INTELLIGENT_TIERING_ARCHIVE_ACCESS',
                    'INTELLIGENT_TIERING_DEEP_ARCHIVE_ACCESS'):
            mixed.add(identity)
            continue
        if tier not in PENDING_TIMED_TIERS:
            issues.add('UNKNOWN_CLASS')
            incomplete.add(identity)
            continue
        counts = json.loads(raw)
        if counts.get('bytes', 0) < 0:
            issues.add('INVALID_VOLUME')
            incomplete.add(identity)
        elif counts.get('objects', 0) != counts.get('restore_requested_objects', 0):
            issues.add('MISSING_REQUEST_TIME')
            incomplete.add(identity)
        elif counts.get('objects', 0):
            volumes[identity] += counts.get('bytes', 0)
    # The earliest timestamp and the overlap probe are wave-wide. Do not
    # use an incomplete wave's other groups to reconstruct its deadline.
    for identity in incomplete:
        volumes.pop(identity, None)
    if not volumes:
        return [], min(issues, default=None)
    f = facts.facts.c
    ledger = models.ledger.c
    tier = (func.json_extract(ledger.payload_json, '$.k') if view.connection.dialect.name == 'sqlite'
            else cast(ledger.payload_json, JSON)['k'].as_string())
    # The time index has state but not storage class. Use the existing
    # per-object read-model ledger, not a join to the S3 inventory.
    untimed = select(ledger.entity_id).where(
        ledger.tenant_id == f.tenant_id, ledger.entity_type == 'objects',
        ledger.entity_id == f.entity_id, tier.not_in(PENDING_TIMED_TIERS)
    ).correlate(facts.facts).exists()
    possibly_timed = or_(f.wave_id.not_in(mixed), ~untimed)
    first = select(f.requested_at).where(f.tenant_id == view.tenant,
        f.entity_type == 'objects', f.wave_id == wave.id, f.state.in_(PENDING),
        f.requested_at.is_not(None), possibly_timed
    ).order_by(f.requested_at).limit(1).correlate(wave).scalar_subquery()
    overlap = select(f.entity_id).where(f.tenant_id == view.tenant,
        f.entity_type == 'restore_risk_objects', f.wave_id == wave.id,
        f.state.in_(PENDING), possibly_timed).correlate(wave).exists()
    windows = []
    for identity, days, start, duplicate, lead, tier_name in view.connection.execute(
            select(wave.id, wave.restore_days, first, overlap, wave.predicted_restore_first_seconds,
                   wave.restore_tier).where(wave.id.in_(volumes))):
        if duplicate:
            issues.add('OVERLAPPING_EXPIRY')
        elif not start:
            issues.add('MISSING_REQUEST_TIME')
        elif timestamp(start) > now:
            issues.add('FUTURE_REQUEST_TIME')
        elif days is None or not 1 <= days <= 30:
            issues.add('INVALID_RETENTION')
        else:
            guard = timestamp(start) + timedelta(days=days)
            windows.append((guard, volumes[identity], identity))
            if estimates is not None:
                lead = max(0, lead or main.restore_forecast_seconds(tier_name)[0])
                expected = s3_restore_expiry(timestamp(start) + timedelta(seconds=lead), days)
                estimates[guard] = min(estimates.get(guard, expected), expected)
    if not issues and len(windows) != len(volumes):
        issues.add('MISSING_WAVE')
    return windows, min(issues, default=None)


def observe(forecast, samples, now, *, limit_mbps=0, pending=(), occupied_bytes=0):
    """Use one physical lane, never sum source rates or parallel durations."""
    now = timestamp(now)
    result = dict(mode='OBSERVE', schema=3, observed_at=now, valid_until=now + TTL,
                  margin_seconds=MARGIN, windows=[], minimum_slack_seconds=None,
                  conservative_mbps=None, protected_mbps=None, free_mbps=0)
    deadlines = defaultdict(int)
    for wave in forecast['waves']:
        expiry = timestamp(wave['expires_at'])
        if expiry is None or wave['remaining_bytes'] < 0:
            return dict(result, reason='INVALID_DEADLINE_INPUT')
        deadlines[expiry] += wave['remaining_bytes']
    if sum(deadlines.values()) != forecast['total_remaining_bytes']:
        return dict(result, reason='INCOMPLETE_VOLUME')
    if pending is None:
        return dict(result, reason='PENDING_RESTORE_UNCERTAIN')
    requested = defaultdict(int)
    for expiry, size, *_ in pending:
        requested[expiry] += size
        deadlines[expiry] += size
    result['pending_restore_bytes'] = sum(requested.values())
    # Keep the independent forecast total so truncating the last deadline
    # cannot preserve a plausible earlier minimum while omitting its load.
    result['restored_bytes'] = forecast['total_remaining_bytes']
    cumulative = 0
    for expiry, size in sorted(deadlines.items()):
        cumulative += size
        result['windows'].append(dict(expires_at=expiry, remaining_bytes=size,
                                      pending_restore_bytes=requested[expiry],
                                      cumulative_bytes=cumulative))
    if occupied_bytes is None or occupied_bytes < 0:
        return dict(result, reason='OCCUPANCY_UNCERTAIN')
    result['occupancy'] = dict(additional_bytes=occupied_bytes)
    if len(samples) != SAMPLES:
        return dict(result, reason='MISSING_SAMPLES')
    times = [timestamp(row.observed_at) for row in samples]
    result['sample_at'] = times[0]
    result['valid_until'] = min(now + TTL, times[0] + TTL)
    if (not times[0] <= now < result['valid_until'] or
            any(not 0 < (a-b).total_seconds() <= MAX_SAMPLE_GAP for a, b in zip(times, times[1:]))):
        return dict(result, reason='STALE_SAMPLES')
    lane_rates = [row.aggregate_mbps for row in samples]
    cap = limit_mbps if limit_mbps > 0 else None
    active = forecast['basis'] == 'ACTIVE_AGGREGATE_SNAPSHOT'
    forecast_rate = forecast['rate_mbps'] if active else None
    rates = lane_rates + ([cap] if cap is not None else []) + ([forecast_rate] if active else [])
    if any(not isfinite(rate) or rate <= 0 for rate in rates):
        return dict(result, reason='NO_MEASURED_CAPACITY')
    # Provisional retry allowance for calibration, not a fixed worker quota.
    rate = min(rates) * RATE_SAFETY_FACTOR
    result['conservative_mbps'] = rate
    result['rate_inputs'] = dict(lane_samples_mbps=lane_rates, bandwidth_cap_mbps=cap,
                                 active_forecast_mbps=forecast_rate)
    reserve = 0
    minimum = None
    for window in result['windows']:
        seconds = (window['expires_at'] - now).total_seconds() - MARGIN
        megabits = (window['cumulative_bytes'] + occupied_bytes) * 8 / 1_000_000
        slack = seconds - ceil(megabits / rate)
        window['slack_seconds'] = slack
        minimum = slack if minimum is None else min(minimum, slack)
        reserve = max(reserve, megabits / seconds if seconds > 0 else rate)
    risk = minimum is not None and minimum <= 0
    return dict(result, minimum_slack_seconds=minimum, protected_mbps=rate if risk else reserve,
                free_mbps=0 if risk else rate-reserve, reason='AT_RISK' if risk else 'OBSERVED')


def attribute_critical_window(result, forecast, pending):
    """Attribute the exact snapshot's pressure, with no additional DB reads.

    Excludes occupancy and safety margin from the byte breakdown; these
    influence slack but are not part of the cumulative deadline volume.
    """
    if result['reason'] not in ('AT_RISK', 'OBSERVED') or not result['windows']:
        return None
    window = min(result['windows'], key=lambda entry: entry['slack_seconds'])
    deadline = window['expires_at']
    totals = defaultdict(lambda: [0, 0])
    for wave in forecast['waves']:
        if timestamp(wave['expires_at']) <= deadline and wave['remaining_bytes'] > 0:
            identity = wave.get('wave_id')
            if type(identity) is not int or identity <= 0:
                return None
            totals[identity][0] += wave['remaining_bytes']
    for record in pending:
        if len(record) != 3:
            return None
        expires, size, identity = record
        if expires <= deadline and size > 0:
            if type(identity) is not int or identity <= 0:
                return None
            totals[identity][1] += size
    ranked = sorted(totals.items(), key=lambda row: (-sum(row[1]), row[0]))
    breakdown = dict(wave_count=len(ranked),
                     other_bytes=sum(sum(counts) for _, counts in ranked[CRITICAL_WAVE_LIMIT:]),
                     waves=[dict(wave_id=identity, restored_bytes=restored, pending_bytes=requested)
                            for identity, (restored, requested) in ranked[:CRITICAL_WAVE_LIMIT]])
    return critical_wave_breakdown(breakdown, window['cumulative_bytes'])


def _usable_history(previous, published_at):
    """A rejected publication cannot contribute to the next confirmation."""
    if (not isinstance(previous, dict) or previous.get('reason') != 'OBSERVED'
            or previous.get('mode') != 'OBSERVE' or previous.get('sample_at') is None
            or type(previous.get('healthy_samples')) is not int or previous['healthy_samples'] not in (1, 2)
            or not valid_observation_lifetime(previous, published_at=published_at)
            or not observed_window_valid(previous)):
        return False
    minimum = previous['minimum_slack_seconds']
    if minimum is not None and minimum <= 0:
        return False
    basis = previous.get('sample_basis')
    if basis is None:
        return published_at is None  # Offline simulations have no durable row IDs.
    return (isinstance(basis, list) and len(basis) == SAMPLES
            and all(isinstance(row, list) and len(row) == 3 for row in basis))


def compatible_sample_basis(old_basis, new_basis, *, advanced):
    """Keep the newest prior measurement and reject corrections in the overlap."""
    if old_basis is None and new_basis is None:
        return True  # In-memory policy simulations have no durable sample IDs.
    return bool(old_basis and new_basis and old_basis[0] in new_basis
                and (advanced or old_basis == new_basis)
                and all(old == new for old in old_basis for new in new_basis
                        if old[0] == new[0] or old[1] == new[1]))


def stabilize(result, previous, *, failed_at=None, previous_published_at=None):
    """Risk vetoes immediately. Recovery needs two distinct fresh observations."""
    streak = 0
    if result['reason'] == 'OBSERVED':
        # A queue change can rebuild the budget before the next physical
        # measurement. Do not count pre-failure traffic as recovery.
        if failed_at is not None and result['sample_at'] <= failed_at:
            return dict(result, healthy_samples=0)
        streak = 1
        if (_usable_history(previous, previous_published_at)
                and previous.get('schema') == result['schema']
                and (failed_at is None or timestamp(previous['sample_at']) > failed_at)
                and previous.get('bandwidth_limit_mbps') == result.get('bandwidth_limit_mbps')
                and timestamp(previous['observed_at']) <= result['observed_at'] < timestamp(previous['valid_until'])
                and timestamp(previous['sample_at']) <= result['sample_at']):
            advanced = timestamp(previous['sample_at']) < result['sample_at']
            old_basis, new_basis = previous.get('sample_basis'), result.get('sample_basis')
            if compatible_sample_basis(old_basis, new_basis, advanced=advanced):
                streak = min(2, previous['healthy_samples'] + int(advanced))
    return dict(result, healthy_samples=streak)


def observed_rate_valid(budget):
    """Do not spend a faster rate than the physical samples and cap support."""
    rate = budget.get('conservative_mbps')
    if type(rate) not in (int, float) or not 0 < rate <= 1_000_000:
        return False
    basis = budget.get('sample_basis')
    limit = budget.get('bandwidth_limit_mbps')
    if limit is not None and (type(limit) is not int or not 0 <= limit < 2**31 or
                              (limit and rate > limit * RATE_SAFETY_FACTOR)):
        return False
    if basis is not None:
        if (not isinstance(basis, list) or len(basis) != SAMPLES
                or any(not isinstance(row, list) or len(row) != 3
                       or type(row[2]) not in (int, float) or not 0 < row[2] <= 1_000_000
                       or rate > row[2] * RATE_SAFETY_FACTOR for row in basis)):
            return False
    # Older points lack the optional active forecast. Never infer a higher
    # rate from their samples; only enforce the upper bounds available.
    if 'rate_inputs' not in budget:
        return True
    inputs = limiting_rate_inputs(budget['rate_inputs'], rate)
    return (inputs is not None
            and (basis is None or inputs['lane_samples_mbps'] == [row[2] for row in basis])
            and ('bandwidth_limit_mbps' not in budget or inputs['bandwidth_cap_mbps'] == (limit or None)))


def no_protected_volume(budget):
    """An empty list alone cannot prove that no restore bytes are protected."""
    return all(type(budget.get(key)) is int and budget[key] == 0
               for key in ('restored_bytes', 'pending_restore_bytes'))


def observed_window_valid(budget):
    """Reconcile every deadline, not just the row containing the minimum."""
    return _windows_reconcile(budget, risk=False)


def risk_window_valid(budget):
    """A measured deficit is diagnostic only, never valid for admission."""
    return (budget.get('reason') == 'AT_RISK' and 'pending_uncertainty' not in budget
            and _windows_reconcile(budget, risk=True))


def _windows_reconcile(budget, *, risk):
    windows = budget.get('windows')
    slack = budget.get('minimum_slack_seconds')
    if not observed_rate_valid(budget):
        return False
    if not isinstance(windows, list) or len(windows) > 2 * MAX_GROUPS:
        return False
    busy = budget.get('occupancy')
    if (not isinstance(busy, dict) or type(busy.get('additional_bytes')) is not int
            or busy['additional_bytes'] < 0):
        return False
    if not windows:
        return (not risk and no_protected_volume(budget) and 'minimum_slack_seconds' in budget and slack is None
                and budget.get('protected_mbps', 0) == 0)
    pending = budget.get('pending_restore_bytes')
    restored = budget.get('restored_bytes')
    if type(pending) is not int or pending < 0 or type(restored) is not int or restored < 0:
        return False
    if (type(slack) not in (int, float) or not (slack <= 0 if risk else slack > 0)
            or budget.get('margin_seconds') != MARGIN):
        return False
    previous = minimum = None
    cumulative = requested = 0
    try:
        observed = timestamp(budget['observed_at'])
        costs = dict(additional_occupied_bytes=busy['additional_bytes'],
                     margin_seconds=budget['margin_seconds'])
        for window in windows:
            deadline = timestamp(window['expires_at'])
            size, waiting = window['remaining_bytes'], window['pending_restore_bytes']
            value = window['slack_seconds']
            if (previous is not None and deadline <= previous
                    or type(size) is not int or type(waiting) is not int or not 0 <= waiting <= size
                    or type(window['cumulative_bytes']) is not int or type(value) not in (int, float)):
                return False
            cumulative += size
            requested += waiting
            if (window['cumulative_bytes'] != cumulative
                    or protected_load(costs, cumulative, budget['conservative_mbps'],
                                      (deadline - observed).total_seconds(), value) is None):
                return False
            previous = deadline
            minimum = value if minimum is None else min(minimum, value)
    except (ArithmeticError, KeyError, OSError, TypeError, ValueError):
        return False
    return minimum == slack and requested == pending and cumulative == restored + pending


def remaining_file_slack(budget, size_bytes, now):
    """Margin after whole-object cost and elapsed time; None means no deadline."""
    slack = budget['minimum_slack_seconds']
    if slack is None:
        return None
    cost = ceil(size_bytes * 8 / 1_000_000 / budget['conservative_mbps'])
    age = (timestamp(now) - timestamp(budget['observed_at'])).total_seconds()
    return slack - (cost + age)


def checkpoint_deadline(budget, charged_bytes, until, guard_seconds, *, covered_bytes=0, competing_bytes=0):
    """Occupancy reduces incremental restore cost, never physical transfer time."""
    if (type(covered_bytes) is not int or type(competing_bytes) is not int
            or min(covered_bytes, competing_bytes) < 0 or covered_bytes + competing_bytes > charged_bytes):
        return None
    observed = timestamp(budget['observed_at'])
    slack = budget['minimum_slack_seconds']
    rate = budget['conservative_mbps']
    # Peer files consume restore slack, not the time to issue this batch.
    available = (until - observed).total_seconds() - ceil((charged_bytes - competing_bytes) * 8 / 1_000_000 / rate)
    if slack is not None:
        if not isfinite(slack):
            return None
        incremental = ceil((charged_bytes - covered_bytes) * 8 / 1_000_000 / rate)
        available = min(available, slack - incremental)
    if available <= guard_seconds:
        return None
    return observed + timedelta(seconds=available - guard_seconds)


def checkpoint_fits(budget, charged_bytes, now, until, guard_seconds, *, covered_bytes=0, competing_bytes=0):
    """Use the same strict cutoff for shadow and dispatch."""
    deadline = checkpoint_deadline(budget, charged_bytes, until, guard_seconds, covered_bytes=covered_bytes,
                                   competing_bytes=competing_bytes)
    return deadline is not None and timestamp(now) < deadline


def bandwidth_limit_changed(budget, limit_mbps):
    """Require the cap used by the estimate; older points have only their rate."""
    if 'bandwidth_limit_mbps' in budget:
        return budget['bandwidth_limit_mbps'] != limit_mbps
    rate = budget.get('conservative_mbps')
    return (type(rate) in (int, float) and isfinite(rate) and limit_mbps is not None
            and limit_mbps > 0 and rate > limit_mbps * RATE_SAFETY_FACTOR)


def valid_observation_lifetime(budget, *, published_at=None):
    """Publication can shorten, but never renew, the newest physical sample."""
    try:
        observed = timestamp(budget['observed_at'])
        expiry = timestamp(budget['valid_until'])
        if published_at is not None and observed != timestamp(published_at):
            return False
        if not observed < expiry <= observed + TTL:
            return False
        sample = timestamp(budget.get('sample_at'))
        basis = budget.get('sample_basis')
        if basis is not None:
            latest = timestamp(basis[0][1])
            if latest is None or (sample is not None and sample != latest):
                return False
            sample = latest
        return sample is None or (sample <= observed and expiry <= sample + TTL)
    except (ArithmeticError, IndexError, KeyError, OSError, TypeError, ValueError):
        return False


def simulate(budget, size_bytes, now):
    """Whole-object shadow cost on the shared lane; never grants a lease."""
    now = timestamp(now)
    if not budget or budget.get('schema') != 3 or budget.get('mode') != 'OBSERVE':
        return 'UNKNOWN_BUDGET'
    if budget.get('reason') in ('WOULD_FIT', 'INSUFFICIENT_SLACK'):
        # Simulation outcomes are never valid observation reasons.
        return 'UNKNOWN_BUDGET'
    if budget.get('reason') == 'OBSERVED' and not valid_observation_lifetime(budget):
        return 'UNKNOWN_BUDGET'
    if not timestamp(budget['observed_at']) <= now < timestamp(budget['valid_until']):
        return 'STALE_BUDGET'
    if budget['reason'] != 'OBSERVED':
        return budget['reason']
    if type(size_bytes) is not int or size_bytes < 0:
        return 'UNKNOWN_SIZE'
    if not observed_window_valid(budget):
        return 'UNKNOWN_BUDGET'
    try:
        margin = remaining_file_slack(budget, size_bytes, now)
    except (ArithmeticError, KeyError, TypeError, ValueError):
        return 'UNKNOWN_BUDGET'
    if margin is not None and margin <= 0:
        return 'INSUFFICIENT_SLACK'
    return 'WOULD_FIT' if budget.get('healthy_samples') == 2 else 'RECOVERING'


ACTIVE_RESTORES = ('RESTORE_REQUESTED', 'RESTORE_REQUEST_ACCEPTED', 'RESTORING', 'RESTORE_DRAINING')
POST_POLL_RESTORES = ('RESTORED', 'TRANSFER_DRAINING', 'TRANSFERRING',
                      'RESTORE_REQUEST_FAILED', 'PAUSED', 'FAILED')


def requires_submission_capture(wave):
    """Polling can advance an issued restore before its objects reach the budget."""
    # Legacy STANDARD-only submissions also succeed and enter RESTORED,
    # but have no AWS job. Use the same predicate at publication and issue.
    return or_(wave.status.in_(ACTIVE_RESTORES),
               wave.batch_job_id.is_not(None) & wave.status.in_(POST_POLL_RESTORES))


def interrupted_submissions(view=None):
    """Inspect only small Sei receipts, never manifests or object membership."""
    from app import main, restore_submission_state as store

    wave, receipt = main.Wave, store.preparations.c
    if view is None:
        task = main.Task.__table__.c
        identity = task.id
    else:
        from app import console_read_facts
        task = console_read_facts.facts.c
        identity = task.entity_id
    query = (select(task.wave_id, receipt.wave_id.label('receipt_wave'), receipt.protocol,
                   func.substr(receipt.progress_json, 1, store.MAX_JSON + 1).label('progress'))
            .select_from(identity.table).join(wave, wave.id == task.wave_id)
            .join(store.preparations, receipt.task_id == identity)
            .where(task.kind == 'SUBMIT_BATCH_RESTORE',
                   task.state.in_(('CANCELLED', 'PAUSED', 'FAILED')),
                   wave.status.not_in(('COMPLETED', 'VERIFIED', 'SUPERSEDED',
                                       'RESTORE_REAPPROVAL_REQUIRED'))))
    if view is not None:
        query = query.where(task.tenant_id == view.tenant, task.entity_type == 'tasks')
    return query.limit(MAX_INTERRUPTED + 1)


def interrupted_restore_uncertain(rows):
    """A local stop cannot withdraw an issued temporary restore from AWS."""
    from app import restore_submission_state as store

    for index, row in enumerate(rows):
        if (index >= MAX_INTERRUPTED or row.wave_id != row.receipt_wave
                or row.protocol != store.VERSION or not isinstance(row.progress, str)
                or len(row.progress) > store.MAX_JSON):
            return True
        try:
            progress = json.loads(row.progress)
        except (ValueError, RecursionError):
            return True
        families = progress.get('families') if isinstance(progress, dict) else None
        if (not isinstance(families, dict)
                or not families.keys() <= {'GLACIER', 'INTELLIGENT_TIERING'}
                or progress.get('phase') not in ('PREPARE', 'SUBMIT', 'DIRECT', 'COMPLETE')
                or (progress['phase'] == 'SUBMIT' and not families)
                or (progress['phase'] == 'DIRECT' and families)):
            return True
        if 'GLACIER' not in families:
            continue
        item = families['GLACIER']
        if not isinstance(item, dict):
            return True
        if (progress.get('phase') not in ('PREPARE', 'SUBMIT') or 'accepted_at' in item
                or type(item.get('applied_cursor')) is not int or item['applied_cursor'] != 0):
            return True
        if item.get('phase') == 'PREPARED' and 'issue_started' not in item:
            continue
        # Legacy receipts without the marker may already have issued CreateJob.
        if (progress['phase'] != 'SUBMIT' or item.get('phase') != 'MANIFEST_READY'
                or item.get('issue_started') is not False):
            return True
    return False


def observed_submissions(view):
    """A completed submission is covered only after object capture catches up."""
    from app import main, console_read_facts as facts, console_capture_namespace as capture
    from app import console_read_models as models
    f = facts.facts.c
    w = main.Wave
    rows = view.connection.execute(select(w.source_id, w.id, f.entity_id).select_from(w)
        .join(facts.facts, f.wave_id == w.id).where(
            requires_submission_capture(w), f.tenant_id == view.tenant,
            f.entity_type == 'tasks', f.kind == 'SUBMIT_BATCH_RESTORE',
            f.state == 'SUCCEEDED').limit(MAX_GROUPS + 1)).all()
    if not rows or len(rows) > MAX_GROUPS:
        return []
    # The observability membership barrier fences moves, additions and
    # removals. For progress-only changes the applied owner is authoritative.
    changes = models.changes.c
    sources = {row.source_id for row in rows}
    # Unknown owners or incomplete membership still fence every submission.
    # A known move fences both source ids. Never treat an excluded receipt
    # as observed: the live admission check still requires ALL active tasks.
    affected = set()
    if models.membership.blocked(view.connection, view.tenant, sources, affected=affected):
        return []
    sources -= affected
    if not sources:
        return []
    rows = [row for row in rows if row.source_id in sources]
    pending = select(changes.entity_id).where(
        changes.tenant_id.in_(capture.for_tenant(view.connection, view.tenant)),
        changes.entity_type == 'objects',
        or_(changes.source_id.in_(sources), changes.previous_source_id.in_(sources),
            changes.source_id.is_(None))).limit(MAX_GROUPS + 1).subquery()
    ledger = models.ledger.c
    fields = ('source_id', 'wave_id', 'size_bytes', 'is_current_revision',
              'storage_class', 'archive_status')
    updates = view.connection.execute(select(pending.c.entity_id, func.substr(ledger.payload_json, 1, 8193))
        .select_from(pending)
        .outerjoin(models.ledger, (ledger.entity_id == pending.c.entity_id)
                   & (ledger.tenant_id == view.tenant) & (ledger.entity_type == 'objects'))).all()
    if len(updates) > MAX_GROUPS:
        return []
    blocked = set()
    live = view.restore_checkpoint_details(identity for identity, _ in updates) if updates else {}
    for identity, raw in updates:
        row = live.get(identity)
        if not row:
            return []
        if not raw or len(raw) > 8192:
            return []
        previous = json.loads(raw)
        if not isinstance(previous, dict) or 'w' not in previous:
            return []
        # A newer checkpoint on the same active restore only decreases
        # remaining work. The published, older byte count is conservative.
        expiry = timestamp(row['restore_expires_at'])
        progress = previous.get('p')
        # Releasing a lease can return a checkpoint to RESTORED without
        # changing the restore liability. STANDARD siblings with no restore
        # history cannot add an expiry window. Never subtract live progress.
        progressing = row['state'] in ('RESTORED', 'TRANSFERRING') and row['transferred_at'] is None
        same_window = (expiry is not None and previous.get('forecast_expires_at') == expiry.isoformat())
        standard = (row['storage_class'] == 'STANDARD' and not row['archive_status']
                    and expiry is None and previous.get('forecast_expires_at') is None
                    and row['restore_requested_at'] is None and previous.get('q') is None)
        delivered = (row['state'] in ('TRANSFERRED', 'VERIFIED') and row['transferred_at'] is not None
                     and row['transfer_progress_bytes'] == row['size_bytes']
                     and row['delivery_integrity_status'] == 'OCI_ACCEPTED'
                     and row['delivery_integrity_verified_at'] is not None)
        if ((progressing or delivered) and previous.get('t') in ('RESTORED', 'TRANSFERRING')
                and row['is_current_revision'] and (same_window or standard) and previous.get('x') is None
                and type(progress) is int and row['transfer_progress_bytes'] is not None
                and 0 <= progress <= row['transfer_progress_bytes'] <= row['size_bytes']
                and all(previous.get(models.OBJECT_FIELDS[k]) == row[k] for k in fields)
                and previous.get('q') == models._epoch(row['restore_requested_at'])
                and previous.get('r') == models._epoch(row['restored_at'])):
            continue
        blocked.update((previous['w'], row['wave_id']))
    return sorted(row.entity_id for row in rows if row.id not in blocked)
def recent_samples(connection):
    from app.main import RuntimeLaneMeasurement as lane
    return connection.execute(select(lane.observed_at, lane.aggregate_mbps, lane.id)
        .order_by(lane.observed_at.desc(), lane.id.desc()).limit(SAMPLES)).all()


def sample_basis(samples):
    return [[row.id, timestamp(row.observed_at).isoformat(), row.aggregate_mbps] for row in samples]


def matches_recent_samples(connection, basis):
    """Compare all physical inputs, including corrections with unchanged timestamps."""
    samples = recent_samples(connection)
    return len(samples) == SAMPLES and sample_basis(samples) == basis


def prepare(view, forecast, now, generation):
    from app import console_read_models as models
    from app.main import RuntimeSettings
    samples = recent_samples(view.connection)
    busy, occupancy_reason = occupancy(view, forecast)
    estimates = {}
    pending, uncertainty = pending_windows(view, timestamp(now), estimates=estimates)
    if not uncertainty and interrupted_restore_uncertain(view.connection.execute(interrupted_submissions(view))):
        uncertainty = 'INTERRUPTED_SUBMISSION'
    limit = view.session.get(RuntimeSettings, 1).max_throughput_mbps
    # A missing submission can only add pressure. Preserve an independently
    # measured shortfall, never infer free capacity from the known subset.
    result = observe(forecast, samples, now,
                   occupied_bytes=busy['additional_bytes'] if busy is not None else None,
                   pending=pending,
                   limit_mbps=limit)
    if uncertainty:
        if result['reason'] != 'AT_RISK':
            # Discard partial rates, windows and volumes, including for
            # ordinary cold-start admission. No second database read.
            result = observe(forecast, samples, now, pending=None)
        if result['reason'] in ('AT_RISK', 'PENDING_RESTORE_UNCERTAIN'):
            result['pending_uncertainty'] = uncertainty
    if result['reason'] == 'OCCUPANCY_UNCERTAIN':
        result['occupancy_uncertainty'] = occupancy_reason
    # Informational only. Never use a predicted day to loosen a capacity veto.
    for window in result['windows']:
        if window['expires_at'] in estimates:
            window['estimated_pending_expiry_at'] = estimates[window['expires_at']]
    if (breakdown := attribute_critical_window(result, forecast, pending)) is not None:
        result['critical_wave_breakdown'] = breakdown
    c = models.snapshots.c
    # Read both private keys together, even when the first budget failed
    # and there is no previous successful publication in this generation.
    points = {row.scope_type: row for row in view.connection.execute(select(
        c.scope_type, c.version, c.computed_at, func.substr(c.payload_json, 1, 262145).label('raw'))
        .where(c.tenant_id == view.tenant, c.scope_type.in_((SCOPE, FAILURE_SCOPE)), c.scope_id == 0,
               c.generation == generation, c.contract_version == models.CONTRACT_VERSION))}
    saved, failed = points.get(SCOPE), points.get(FAILURE_SCOPE)
    previous = None
    if saved and (not failed or saved.version > failed.version) and len(saved.raw) <= 262144:
        try:
            previous = json.loads(saved.raw, parse_float=models._finite_json_float,
                                  parse_constant=models._reject_json_constant)
        except (ValueError, RecursionError):
            # Keep publishing fresh risk even if the old streak is unreadable.
            previous = None
    return stabilize(dict(result, bandwidth_limit_mbps=limit, sample_basis=sample_basis(samples)
                          if result['reason'] in ('OBSERVED', 'AT_RISK') else None,
                          occupancy=busy, observed_submissions=observed_submissions(view)), previous,
                     failed_at=timestamp(failed.computed_at) if failed else None,
                     previous_published_at=saved.computed_at if saved else None)
