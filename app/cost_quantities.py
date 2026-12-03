"""Exact, additive cost quantities shared by legacy and persisted producers.

No price, query, cloud call or operational admission belongs here. Open restore
intervals use linear coefficients. A persisted producer must reconcile its
indexed open-start clocks before finalizing after a clock rollback; this kernel
refuses an invalid clock bound rather than silently clamping an aggregate.
"""

from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone

MIB = 1024**2
GIB = 1024**3
MONTH_SECONDS = 30*24*3600
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)
QUANTITY_VERSION = 1
LEGACY_TIMING_V1 = 1


class CostClockPending(RuntimeError):
    pass


class CostTimingUpgradePending(RuntimeError):
    pass


def _utc(value):
    if value is None:
        return None
    if isinstance(value, str):
        value = datetime.fromisoformat(value.replace('Z', '+00:00'))
    if not isinstance(value, datetime):
        raise ValueError('Cost timestamps must be datetime values')
    return value.replace(tzinfo=value.tzinfo or timezone.utc).astimezone(timezone.utc)


def micros(value):
    stamp = _utc(value)
    if stamp is None:
        return None
    delta = stamp-EPOCH
    return (delta.days*86400+delta.seconds)*1000000+delta.microseconds


def encode_legacy_timing(row):
    """Keep exact dates only where ordinary restore facts intentionally omit them.

    Legacy/imported records can have restored_at without restore_requested_at.
    Operational restore facts must keep their existing request-based semantics;
    cost history has a different, pre-existing contract. Do not duplicate all
    timestamps on every object or store keys/credentials in this hint.
    """
    required = {'restored_at', 'transferred_at', 'restore_expires_at', 'restore_requested_at'}
    if not required <= row.keys() or row['restored_at'] is None or row['restore_requested_at'] is not None:
        return {}
    try:
        result = dict(cost_timing_version=LEGACY_TIMING_V1, cost_restored_at=_utc(row['restored_at']).isoformat())
        if row['restore_expires_at'] is not None:
            result['cost_expires_at'] = _utc(row['restore_expires_at']).isoformat()
    except (ValueError, TypeError, OverflowError):
        # A malformed optional legacy hint cannot break unrelated console
        # consolidation. No hint means cost must upgrade/refuse, never guess.
        return {}
    return result


def timing_from_payload(payload):
    """Applied-ledger timing only; missing precision requires bounded upgrade.

    Supported production schemas already captured full ISO facts for requested
    restores. A versioned hint distinguishes a known null legacy expiry from
    omitted evidence. Never substitute truncated epoch seconds or today's time.
    """
    if payload.get('r') is None:
        return dict(restored_at=None, transferred_at=None, expires_at=None)
    hinted = payload.get('cost_timing_version') == LEGACY_TIMING_V1
    restored = payload.get('cost_restored_at') if hinted else payload.get('fact_restored_at')
    if restored is None:
        raise CostTimingUpgradePending('Exact restored timestamp is missing')
    completed = payload.get('fact_completed_at')
    if payload.get('x') is not None and completed is None:
        raise CostTimingUpgradePending('Exact transferred timestamp is missing')
    expires = payload.get('cost_expires_at') if hinted else payload.get('fact_expires_at')
    return dict(restored_at=_utc(restored), transferred_at=_utc(completed), expires_at=_utc(expires))


def write_operations(size_bytes, multipart_part_mib):
    if type(size_bytes) is not int or size_bytes < 0:
        raise ValueError('Cost size must be a non-negative integer')
    if size_bytes <= 16*MIB:
        return 1
    configured = max(16*MIB, int(multipart_part_mib)*MIB)
    # Same multipart model as the existing estimator, with integer ceil-divs
    # rather than rounding byte counts through IEEE floating point.
    effective = max(configured, (size_bytes+9999)//10000)
    return (size_bytes+effective-1)//effective+2


@dataclass(frozen=True)
class Contribution:
    metrics: dict
    open_start_us: int | None
    active_open: bool


def contribution(*, size_bytes, storage_class, requires_restore, multipart_part_mib,
                 restored_at=None, transferred_at=None, expires_at=None, at,
                 active_open=None):
    """One applied object, all revisions as in the existing wave estimator.

    An explicit active_open override is for subtracting a previously accounted
    contribution using its persisted clock state, not today's clock state.
    """
    size = 0 if size_bytes is None else size_bytes
    writes = write_operations(size, multipart_part_mib)
    result = dict(objects=1, bytes=size, oci_write_operations=writes)
    if not requires_restore:
        return Contribution(result, None, False)
    tier = str(storage_class or '').upper()
    result['archive_objects'] = 1
    result['glacier_bytes' if tier == 'GLACIER' else 'deep_archive_bytes' if tier == 'DEEP_ARCHIVE'
        else 'unpriced_archive_bytes'] = size
    start = micros(restored_at)
    if start is None:
        return Contribution(result, None, False)
    result['observed_objects'] = 1
    # Preserve legacy precedence: transfer, otherwise known expiry (including
    # future expiry), otherwise the common observation instant. Do not change
    # retention/billing policy as an incidental read-model optimization.
    end = micros(transferred_at) if transferred_at is not None else micros(expires_at)
    if end is not None:
        result['observed_closed_byte_us'] = size*max(0, end-start)
        return Contribution(result, None, False)
    result['in_progress_objects'] = 1
    active = start <= micros(at) if active_open is None else bool(active_open)
    if active:
        result.update(observed_open_bytes=size, observed_open_byte_start_us=size*start)
    return Contribution(result, start, active)


def observed_byte_us(metrics, at, *, newest_active_start_us=None):
    stamp = micros(at)
    if stamp is None:
        raise ValueError('An observation instant is required')
    def integer(name):
        value = metrics.get(name, 0)
        if type(value) is not int:
            raise ValueError('Cost coefficients must remain integers')
        return value
    opened = integer('observed_open_bytes')
    closed = integer('observed_closed_byte_us')
    starts = integer('observed_open_byte_start_us')
    if opened < 0 or closed < 0 or (not opened and starts):
        raise CostClockPending('Invalid restore cost coefficients')
    if opened and (newest_active_start_us is None or newest_active_start_us > stamp):
        raise CostClockPending('Reconcile open restore clocks before publishing cost')
    if opened and (type(newest_active_start_us) is not int or starts > opened*newest_active_start_us):
        raise CostClockPending('Invalid restore clock bound')
    value = closed+opened*stamp-starts
    if value < 0:
        raise CostClockPending('Invalid open restore clock coefficients')
    return value


def observed_gib_months(metrics, at, *, newest_active_start_us=None):
    return observed_byte_us(metrics, at, newest_active_start_us=newest_active_start_us)/1000000/GIB/MONTH_SECONDS


def from_objects(objects, multipart_part_mib, at, restore_predicate):
    """Compatibility adapter for the existing explicit reference calculation.

    The persistent writer consumes contribution/coefficients directly. It must
    not materialize a list of objects just to call this reference adapter.
    """
    total = defaultdict(int)
    latest = None
    for obj in objects:
        item = contribution(size_bytes=obj.size_bytes, storage_class=obj.storage_class,
            requires_restore=restore_predicate(obj), multipart_part_mib=multipart_part_mib,
            restored_at=obj.restored_at, transferred_at=obj.transferred_at,
            expires_at=obj.restore_expires_at, at=at)
        for key, value in item.metrics.items():
            total[key] += value
        if item.active_open and item.metrics.get('observed_open_bytes'):
            latest = item.open_start_us if latest is None else max(latest, item.open_start_us)
    return dict(total), observed_gib_months(total, at, newest_active_start_us=latest)
