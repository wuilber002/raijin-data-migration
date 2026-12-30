"""Restore risk for operators only. Never used to authorize work."""

from datetime import timedelta
import json
from math import isfinite
from statistics import median

from sqlalchemy import and_, cast, func, BigInteger, JSON, select

from app.console_read_facts import timestamp
from app.console_restore_risk import calculate


def projected_rows(view):
    """Aggregate only sparse expiry facts, never the source inventory."""
    from app import main, console_read_models as models, console_read_facts as facts
    f, ledger = facts.facts, models.ledger
    payload = cast(ledger.c.payload_json, JSON) if view.connection.dialect.name == 'postgresql' else None

    def number(key):
        value = payload[key].as_string() if payload is not None else func.json_extract(ledger.c.payload_json, '$.' + key)
        return cast(value, BigInteger)

    wave, source = main.Wave, main.Source
    query = (select(wave.id, wave.name, source.name, f.c.expires_at,
                    func.sum(number('forecast_bytes')), func.sum(number('forecast_progress_bytes')),
                    func.count(), func.count(number('forecast_bytes')), func.count(number('forecast_progress_bytes')))
             .select_from(f.join(ledger, and_(ledger.c.tenant_id == f.c.tenant_id,
                          ledger.c.entity_type == 'objects', ledger.c.entity_id == f.c.entity_id), isouter=True)
                          .join(wave, wave.id == f.c.wave_id).join(source, source.id == wave.source_id))
             .where(f.c.tenant_id == view.tenant, f.c.entity_type == 'restore_risk_objects',
                    source.archived_at.is_(None))
             .group_by(wave.id, wave.name, source.name, f.c.expires_at).limit(2049))
    rows = view.connection.execute(query).all()
    if len(rows) > 2048 or any(r[3] is None or not r[6] == r[7] == r[8] for r in rows):
        raise models.ProjectionUnavailable("Incomplete restore expiry buckets")
    return [r[:6] for r in rows]


def measured_rate(samples, now, cap):
    """Newest first. Never bridge a restart gap or discard observed zeroes."""
    rates = []
    previous = now
    for observed, mbps in samples:
        observed = timestamp(observed)
        if (not 0 <= (previous - observed).total_seconds() <= 60
                or rates and previous == observed or mbps is None or not isfinite(mbps) or mbps < 0):
            break
        rates.append(mbps)
        previous = observed
    if len(rates) < 3:
        return None
    rate = median(rates) * 0.9
    return min(rate, cap) if cap > 0 else rate


def estimate(connection, now, fallback, cap):
    from app.main import RuntimeLaneMeasurement as lane
    samples = connection.execute(select(lane.observed_at, lane.aggregate_mbps)
        .where(lane.observed_at <= now, lane.observed_at >= now - timedelta(minutes=3))
        .order_by(lane.observed_at.desc(), lane.id.desc()).limit(5)).all()
    rate = measured_rate(samples, now, cap)
    return dict(rate_mbps=fallback if rate is None else rate,
                basis='FALLBACK' if rate is None else 'LANE_MEDIAN_90',
                sample_at=timestamp(samples[0][0]) if rate is not None else None)


SCOPE = 'risk/display'


def previous(connection):
    from app import console_read_models as models
    from sqlalchemy import inspect
    if not inspect(connection).has_table(models.snapshots.name):
        return {}
    s = models.snapshots.c
    c = models.control.c
    raw = connection.scalar(select(s.payload_json).select_from(models.snapshots.join(models.control,
        and_(s.tenant_id == c.tenant_id, s.generation == c.generation))).where(
        c.id == models.generation_context.slot(), s.contract_version == models.CONTRACT_VERSION,
        s.scope_type == SCOPE, s.scope_id == 0))
    return json.loads(raw) if raw else {}


def stabilize(buckets, estimate, prior, now):
    """Only new, contiguous measurements can prove two minutes of recovery."""
    sample = timestamp(estimate['sample_at'])
    last = timestamp(prior.get('sample_at'))
    old = prior.get('alerts', {})
    alerts, active = {}, {}
    worst = {}
    for row in buckets:
        margin = (row['expires_at'] - row['projected_complete_at']).total_seconds() - 3600
        key = str(row['wave_id'])
        if key not in worst or margin < worst[key][0]:
            worst[key] = (margin, row)
        if margin <= 0 or not estimate['rate_mbps']:
            alerts.setdefault(key, dict(row, severity='EXPIRED' if row['expires_at'] <= now else 'AT_RISK'))
            active[key] = None
    for key, (margin, row) in worst.items():
        if key in active or key not in old:
            continue
        since = None
        if margin > 900 and sample:
            continuous = last and 0 <= (sample-last).total_seconds() <= 60
            since = (timestamp(old[key]) if continuous else None) or sample
            if (sample-since).total_seconds() >= 120:
                continue
        active[key] = since
        alerts[key] = dict(row, severity='RECOVERING')
    return (dict(at_risk=len(alerts), waves=list(alerts.values())[:20], **estimate),
            dict(alerts=active, sample_at=sample))


def record(prior, state, buckets, estimate, now):
    """Bound history by decisions, not polling frequency. Never retain object or source names."""
    history = prior.get('history', [])[-64:]
    decisions = []
    cumulative = 0
    for row in buckets:
        cumulative += row['remaining_bytes']
        key = str(row['wave_id'])
        margin = ((row['expires_at'] - row['projected_complete_at']).total_seconds() - 3600
                  if estimate['rate_mbps'] else None)
        reason = ('EXPIRED' if row['expires_at'] <= now else 'STOPPED' if margin is None else
                  'AT_RISK' if margin <= 0 else 'RECOVERING' if key in state['alerts'] else
                  'FALLBACK' if not estimate['sample_at'] else 'CLEAR')
        decisions.append(dict(wave_id=row['wave_id'], expires_at=row['expires_at'].isoformat(),
                              remaining_bytes=row['remaining_bytes'], cumulative_bytes=cumulative,
                              margin_seconds=margin, reason=reason))
    decisions.sort(key=lambda d: (d['margin_seconds'] if d['margin_seconds'] is not None else 0, d['wave_id']))
    point = dict(at=now.isoformat(), rate_mbps=estimate['rate_mbps'], basis=estimate['basis'],
                 sample_at=estimate['sample_at'].isoformat() if estimate['sample_at'] else None,
                 at_risk=len(state['alerts']), buckets=decisions[:12], more=len(decisions)>12)
    if (not history or history[-1]['at_risk'] != point['at_risk']
            or (now-timestamp(history[-1]['at'])).total_seconds() >= 60):
        history = (history + [point])[-64:]
    state.update(latest=point, history=history)


def assess(connection, rows, now, estimate):
    buckets = calculate(rows, now=now, limit_mbps=0, live_mbps=estimate['rate_mbps'] or 1)['waves']
    prior = previous(connection)
    alerts, state = stabilize(buckets, estimate, prior, now)
    record(prior, state, buckets, estimate, now)
    return alerts, state, buckets


def evaluate(rows, now, rate):
    buckets = calculate(rows, now=now, limit_mbps=0, live_mbps=rate or 1)['waves']
    return stabilize(buckets, dict(rate_mbps=rate, sample_at=now), {}, now)[0], buckets
