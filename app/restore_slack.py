"""Express shadow estimate. Never a dispatch or AWS authorization."""
from collections import defaultdict
from datetime import timedelta
from math import ceil, isfinite

from sqlalchemy import select

from app.console_read_facts import timestamp

SCOPE = 'express/restore-slack'
TTL = timedelta(seconds=30)
MARGIN = 3600  # same warning horizon as console_observability
SAMPLES = 3


def observe(forecast, samples, now, *, limit_mbps=0):
    """Use one physical lane, never sum source rates or parallel durations."""
    now = timestamp(now)
    result = dict(mode='OBSERVE', schema=1, observed_at=now, valid_until=now + TTL,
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
    cumulative = 0
    for expiry, size in sorted(deadlines.items()):
        cumulative += size
        result['windows'].append(dict(expires_at=expiry, remaining_bytes=size,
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
                   limit_mbps=view.session.get(RuntimeSettings, 1).max_throughput_mbps)
