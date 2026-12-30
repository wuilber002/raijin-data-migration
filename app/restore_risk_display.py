"""Restore risk for operators only. Never used to authorize work."""

from datetime import timedelta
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
                    func.count(), func.count(number('forecast_bytes')))
             .select_from(f.join(ledger, and_(ledger.c.tenant_id == f.c.tenant_id,
                          ledger.c.entity_type == 'objects', ledger.c.entity_id == f.c.entity_id), isouter=True)
                          .join(wave, wave.id == f.c.wave_id).join(source, source.id == wave.source_id))
             .where(f.c.tenant_id == view.tenant, f.c.entity_type == 'restore_risk_objects',
                    source.archived_at.is_(None))
             .group_by(wave.id, wave.name, source.name, f.c.expires_at).limit(2049))
    rows = view.connection.execute(query).all()
    if len(rows) > 2048 or any(r[3] is None or r[6] != r[7] or r[5] is None for r in rows):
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


def evaluate(rows, now, rate):
    # A measured standstill is not an unlimited/cold start estimate.
    stopped = rate == 0
    if stopped:
        rate = 1
    buckets = calculate(rows, now=now, limit_mbps=0, live_mbps=rate)['waves']
    alerts = {}
    for row in buckets:
        expiry = row['expires_at']
        if stopped or expiry <= row['projected_complete_at'] + timedelta(hours=1):
            alerts.setdefault(row['wave_id'], dict(row, severity='EXPIRED' if expiry <= now else 'AT_RISK'))
    return {'at_risk': len(alerts), 'waves': list(alerts.values())[:20]}, buckets
