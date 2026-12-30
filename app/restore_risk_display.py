"""Restore risk for operators only. Never used to authorize work."""

from datetime import timedelta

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


def evaluate(rows, now, rate):
    buckets = calculate(rows, now=now, limit_mbps=0, live_mbps=rate)['waves']
    alerts = {}
    for row in buckets:
        expiry = row['expires_at']
        if expiry <= row['projected_complete_at'] + timedelta(hours=1):
            alerts.setdefault(row['wave_id'], dict(row, severity='EXPIRED' if expiry <= now else 'AT_RISK'))
    return {'at_risk': len(alerts), 'waves': list(alerts.values())[:20]}, buckets
