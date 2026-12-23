from datetime import timedelta
import json

import pytest
from sqlalchemy import event

from app import express_shadow as shadow, main, console_read_models as rm
from test_console_read_models import settle
from test_console_read_models_integration import fixture
from test_console_pipeline_statistics import pipeline_postgres
from test_cost_pricing_reads_postgres import pricing_postgres


def test_first_visibility_does_not_count_old_points_or_repeat_inputs():
    start = rm.now()
    def observation(at, stamp, basis):
        return dict(at=start+timedelta(seconds=at), point=start+timedelta(seconds=stamp),
                    basis=start+timedelta(seconds=basis), state='RECOVERING')
    records = [observation(0, -1, -2), observation(5, -1, -2),
               observation(10, 9, 6), observation(15, 14, 6),
               observation(30, 29, 28)]
    assert shadow.summarize(records[:2])['first_seen_p95_s'] is None
    report = shadow.summarize(records)
    assert report['observed_inputs'] == 2 and report['distinct_points'] == 4
    assert report['first_seen_p95_s'] == 4


@pytest.mark.parametrize('backend', ['fixture', 'pipeline_postgres'])
def test_observe_without_changing_dispatch(request, backend, monkeypatch):
    engine, factory, _, _ = request.getfixturevalue(backend)
    now = rm.now() + timedelta(seconds=1)
    monkeypatch.setattr(rm, 'now', lambda: now)
    with factory.begin() as db:
        db.add_all(main.RuntimeLaneMeasurement(observed_at=now-timedelta(seconds=age),
                   aggregate_mbps=900, active_workers=2) for age in (40,20,0))
    settle(engine)
    queries = []
    def record(conn, cursor, sql, *args):
        queries.append(' '.join(sql.lower().split()))
    event.listen(engine, 'before_cursor_execute', record)
    try:
        report = shadow.collect(engine, 1, 5)
    finally:
        event.remove(engine, 'before_cursor_execute', record)
    assert report['states'] == {'RECOVERING': 1}
    assert 'sample_basis' not in json.dumps(report)
    assert len([q for q in queries if q.startswith('select ')]) == 2
    assert all(q.startswith(('select ', 'set ')) and 'from objects' not in q for q in queries)
    if backend == 'pipeline_postgres':
        assert 'read only' in queries[0]
    now += timedelta(seconds=1)
    with factory.begin() as db:
        db.add(main.RuntimeLaneMeasurement(observed_at=now, aggregate_mbps=900, active_workers=2))
    assert shadow.sample(engine)['state'] == 'NEW_INPUT'
    settle(engine)
    assert shadow.sample(engine)['state'] == 'STABLE'
    now += timedelta(seconds=30)
    assert shadow.sample(engine)['state'] == 'EXPIRED'
