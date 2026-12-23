"""Read-only sampling of the persisted Express observer, not a dispatch probe."""
import argparse
from collections import Counter
import json
from math import ceil
import time

from sqlalchemy import func, select, text
from sqlalchemy.exc import SQLAlchemyError

from app import console_read_models as models, restore_slack as slack


def sample(engine):
    c, s = models.control.c, models.snapshots.c
    with engine.connect() as conn, conn.begin():
        if conn.dialect.name == 'postgresql':
            conn.execute(text('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY'))
            conn.execute(text("SET LOCAL statement_timeout = '1500ms'"))
        point = conn.execute(select(s.computed_at, func.substr(s.payload_json, 1, 262145))
            .select_from(models.control.join(models.snapshots, c.tenant_id == s.tenant_id))
            .where(c.id == 1, c.capture_enabled.is_(True), c.baseline_complete.is_(True),
                   c.state.not_in(('SUSPENDED', 'BUILDING')), c.consecutive_failures == 0,
                   s.generation == c.generation, s.contract_version == models.CONTRACT_VERSION,
                   s.version.between(0, c.version), s.scope_type == slack.SCOPE, s.scope_id == 0)).first()
        samples = slack.recent_samples(conn)
    result = dict(at=models.now(), latest=slack.timestamp(samples[0].observed_at) if samples else None)
    if not point:
        return dict(result, state='NO_CURRENT_POINT')
    stamp, raw = point
    if not raw or len(raw) > 262144:
        return dict(result, state='INVALID_POINT')
    budget = json.loads(raw)
    stamp = slack.timestamp(stamp)
    expiry = slack.timestamp(budget['valid_until'])
    if (budget['schema'] != 3 or budget['mode'] != 'OBSERVE'
            or stamp != slack.timestamp(budget['observed_at'])
            or not expiry or expiry > stamp + slack.TTL or stamp > result['at']):
        return dict(result, state='INVALID_POINT')
    basis = slack.timestamp(budget.get('sample_at'))
    result.update(point=stamp, basis=basis)
    if result['at'] >= expiry:
        return dict(result, state='EXPIRED')
    if budget['reason'] != 'OBSERVED':
        return dict(result, state='AT_RISK' if budget['reason'] == 'AT_RISK' else 'NO_ESTIMATE')
    if len(samples) != slack.SAMPLES or budget.get('sample_basis') != slack.sample_basis(samples):
        return dict(result, state='NEW_INPUT')
    return dict(result, state='STABLE' if budget['healthy_samples'] == 2 else 'RECOVERING')


def summarize(rows):
    # The first point predates our observation window. Count subsequent
    # distinct physical timestamps only once, even after republication.
    seen = set()
    delays = []
    points = set()
    for row in rows:
        if row.get('point'):
            points.add(row['point'])
        basis = row.get('basis')
        if basis and basis not in seen and rows[0]['at'] < basis <= row['point']:
            delays.append((row['at'] - basis).total_seconds())
            seen.add(basis)
    return dict(start=rows[0]['at'].isoformat(), end=rows[-1]['at'].isoformat(),
                polls=len(rows), states=dict(Counter(row['state'] for row in rows)),
                distinct_points=len(points), observed_inputs=len(seen),
                first_seen_p95_s=sorted(delays)[ceil(.95*len(delays))-1] if delays else None,
                latest_inputs_seen=len({r['latest'] for r in rows if r.get('latest')
                                        and r['latest'] > rows[0]['at']}),
                mode='OBSERVE_ONLY')


def collect(engine, count, interval):
    rows = []
    for index in range(count):
        if index:
            time.sleep(interval)
        try:
            rows.append(sample(engine))
        except (SQLAlchemyError, ValueError, TypeError, KeyError, OverflowError, OSError, RecursionError):
            rows.append(dict(at=models.now(), state='READ_ERROR'))
    return summarize(rows)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--count', type=int, choices=range(1, 721), metavar='1..720', default=1)
    parser.add_argument('--interval', type=int, choices=range(2, 61), metavar='2..60', default=5)
    args = parser.parse_args()
    from app.main import engine
    print(json.dumps(collect(engine, args.count, args.interval)))


if __name__ == '__main__':
    main()
