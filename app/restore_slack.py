"""Express shadow estimate. Never a dispatch or AWS authorization."""
from collections import defaultdict
from datetime import timedelta
import json
from math import ceil, isfinite

from sqlalchemy import or_, select

from app.console_read_facts import timestamp

SCOPE = 'express/restore-slack'
TTL = timedelta(seconds=30)
MARGIN = 3600  # same warning horizon as console_observability
SAMPLES = 3
PENDING = ('RESTORE_REQUESTED', 'RESTORE_REQUEST_ACCEPTED', 'RESTORING')
MAX_GROUPS = 512


def pending_windows(view, now):
    """Bound work by state/class aggregates, with indexed probes per wave.

    A request timestamp plus retention is a conservative lower bound, not
    an authoritative AWS expiration. Never infer one for Intelligent-Tiering.
    """
    from app import main, console_read_models as models, console_read_facts as facts
    c = models.cells.c
    wave = main.Wave
    source = main.Source
    rows = view.connection.execute(select(c.scope_id, c.dimension, c.metrics_json)
        .join(wave, wave.id == c.scope_id).join(source, source.id == wave.source_id)
        .where(c.tenant_id == view.tenant, c.scope_type == 'wave', source.archived_at.is_(None),
               or_(*(c.dimension.startswith('all:' + state + ':', autoescape=True) for state in PENDING)))
        .limit(MAX_GROUPS + 1)).all()
    if len(rows) > MAX_GROUPS:
        return None
    volumes = defaultdict(int)
    for identity, dimension, raw in rows:
        tier = dimension.split(':', 2)[2]
        if tier in ('STANDARD', 'INTELLIGENT_TIERING', 'INTELLIGENT_TIERING_ARCHIVE_ACCESS',
                    'INTELLIGENT_TIERING_DEEP_ARCHIVE_ACCESS'):
            continue
        if tier not in ('GLACIER', 'DEEP_ARCHIVE'):
            return None
        counts = json.loads(raw)
        if (counts.get('objects', 0) != counts.get('restore_requested_objects', 0)
                or counts.get('bytes', 0) < 0):
            return None
        if counts.get('objects', 0):
            volumes[identity] += counts.get('bytes', 0)
    if not volumes:
        return []
    f = facts.facts.c
    first = select(f.requested_at).where(f.tenant_id == view.tenant,
        f.entity_type == 'objects', f.wave_id == wave.id, f.requested_at.is_not(None)
    ).order_by(f.requested_at).limit(1).correlate(wave).scalar_subquery()
    overlap = select(f.entity_id).where(f.tenant_id == view.tenant,
        f.entity_type == 'restore_risk_objects', f.wave_id == wave.id,
        f.state.in_(PENDING)).correlate(wave).exists()
    windows = []
    for identity, days, start, duplicate in view.connection.execute(
            select(wave.id, wave.restore_days, first, overlap).where(wave.id.in_(volumes))):
        if duplicate or not start or timestamp(start) > now or days <= 0:
            return None
        windows.append((timestamp(start) + timedelta(days=days), volumes[identity]))
    return windows if len(windows) == len(volumes) else None


def observe(forecast, samples, now, *, limit_mbps=0, pending=()):
    """Use one physical lane, never sum source rates or parallel durations."""
    now = timestamp(now)
    result = dict(mode='OBSERVE', schema=2, observed_at=now, valid_until=now + TTL,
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
    for expiry, size in pending:
        requested[expiry] += size
        deadlines[expiry] += size
    result['pending_restore_bytes'] = sum(requested.values())
    cumulative = 0
    for expiry, size in sorted(deadlines.items()):
        cumulative += size
        result['windows'].append(dict(expires_at=expiry, remaining_bytes=size,
                                      pending_restore_bytes=requested[expiry],
                                      cumulative_bytes=cumulative))
    if len(samples) != SAMPLES:
        return dict(result, reason='MISSING_SAMPLES')
    times = [timestamp(row.observed_at) for row in samples]
    result['valid_until'] = min(now + TTL, times[0] + TTL)
    if (not times[0] <= now < result['valid_until'] or
            any(not 0 < (a-b).total_seconds() <= 60 for a, b in zip(times, times[1:]))):
        return dict(result, reason='STALE_SAMPLES')
    rates = [row.aggregate_mbps for row in samples]
    if limit_mbps > 0:
        rates.append(limit_mbps)
    if forecast['basis'] == 'ACTIVE_AGGREGATE_SNAPSHOT':
        rates.append(forecast['rate_mbps'])
    if any(not isfinite(rate) or rate <= 0 for rate in rates):
        return dict(result, reason='NO_MEASURED_CAPACITY')
    # Provisional retry allowance for calibration, not a fixed worker quota.
    rate = min(rates) * 0.9
    result['conservative_mbps'] = rate
    reserve = 0
    minimum = None
    for window in result['windows']:
        seconds = (window['expires_at'] - now).total_seconds() - MARGIN
        megabits = window['cumulative_bytes'] * 8 / 1_000_000
        slack = seconds - ceil(megabits / rate)
        window['slack_seconds'] = slack
        minimum = slack if minimum is None else min(minimum, slack)
        reserve = max(reserve, megabits / seconds if seconds > 0 else rate)
    risk = minimum is not None and minimum <= 0
    return dict(result, minimum_slack_seconds=minimum, protected_mbps=rate if risk else reserve,
                free_mbps=0 if risk else rate-reserve, reason='AT_RISK' if risk else 'OBSERVED')


def prepare(view, forecast, now):
    from app.main import RuntimeLaneMeasurement as lane, RuntimeSettings
    samples = view.connection.execute(select(lane.observed_at, lane.aggregate_mbps)
        .order_by(lane.observed_at.desc(), lane.id.desc()).limit(SAMPLES)).all()
    return observe(forecast, samples, now,
                   pending=pending_windows(view, timestamp(now)),
                   limit_mbps=view.session.get(RuntimeSettings, 1).max_throughput_mbps)
