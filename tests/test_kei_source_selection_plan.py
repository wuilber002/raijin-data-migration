"""Locally reproduce plans for source rotation over a dense captured inbox."""
import json
import time

import pytest
from sqlalchemy import text
from test_executive_incremental_efficiency import catalog
from test_cost_pricing_reads_postgres import pricing_postgres
from app import console_executive_readiness as ready, console_read_models as rm, console_read_scope as scope


def test_selection_plan_dense_backlog(catalog, record_property, monkeypatch):
    engine, current = catalog
    if engine.dialect.name != 'postgresql': pytest.skip('PostgreSQL plan experiment')
    with engine.begin() as connection:
        for identity in (17,18,19,20):
            connection.execute(scope.cursors.insert().values(tenant_id='test',entity_type=ready.KIND,
                owner_id=identity,cursor_key='{}',cursor_id=0,done=True))
        connection.execute(text("""INSERT INTO console_read_changes
            (tenant_id,entity_type,entity_id,bootstrap,queued_at,changed_at,source_id,previous_source_id)
            SELECT 'test','objects',n,false,now(),now(),17,NULL FROM generate_series(1,500000) n"""))
        connection.execute(text('ANALYZE console_read_changes'))
        base = """SELECT c.owner_id FROM console_read_scope_cursors c
          WHERE c.tenant_id='test' AND c.entity_type=:kind AND c.done IS true AND c.owner_id>17
          AND EXISTS (SELECT 1 FROM sources s WHERE s.id=c.owner_id AND s.status='DISCOVERED'
                      AND s.discovery_completed_at IS NOT NULL) AND """
        old = """(EXISTS (SELECT entity_id FROM console_read_changes x WHERE x.tenant_id='test'
                    AND x.source_id=c.owner_id LIMIT 1 OFFSET 0)
          OR EXISTS (SELECT entity_id FROM console_read_changes x WHERE x.tenant_id='test'
                    AND x.previous_source_id=c.owner_id LIMIT 1 OFFSET 0)
          OR EXISTS (SELECT entity_id FROM console_read_changes x WHERE x.tenant_id='test'
                    AND x.entity_type='sources' AND x.entity_id=c.owner_id LIMIT 1 OFFSET 0))"""
        new = """COALESCE((SELECT 1 FROM console_read_changes x WHERE x.tenant_id='test'
                    AND x.source_id=c.owner_id LIMIT 1 OFFSET 0),
          (SELECT 1 FROM console_read_changes x WHERE x.tenant_id='test'
                    AND x.previous_source_id=c.owner_id LIMIT 1 OFFSET 0),
          (SELECT 1 FROM console_read_changes x WHERE x.tenant_id='test'
                    AND x.entity_type='sources' AND x.entity_id=c.owner_id LIMIT 1 OFFSET 0),0)=1"""
        suffix = ' ORDER BY c.owner_id LIMIT 1'
        samples = {}
        for name, predicate in (('exists',old),('scalar',new)):
            sql = base+predicate+suffix
            started = time.perf_counter()
            rows = connection.execute(text(sql), {'kind':ready.KIND}).all()
            plan = connection.execute(text('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+sql),
                                      {'kind':ready.KIND}).scalar_one()
            samples[name] = dict(seconds=time.perf_counter()-started, rows=rows,
                execution_ms=plan[0]['Execution Time'], plan=plan[0]['Plan'])
        connection.execute(text('SET LOCAL enable_seqscan=off'))
        plan = connection.execute(text('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+base+old+suffix),
                                  {'kind':ready.KIND}).scalar_one()
        samples['exists_index_preferred'] = dict(execution_ms=plan[0]['Execution Time'], plan=plan[0]['Plan'])
        connection.execute(text('SET LOCAL enable_seqscan=on'))
        for identity in (17,18):
            query = text("EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) SELECT 1 FROM console_read_changes "
                         "WHERE tenant_id='test' AND source_id=:identity LIMIT 1")
            plan = connection.execute(query, {'identity': identity}).scalar_one()
            samples[f'point_{identity}'] = dict(execution_ms=plan[0]['Execution Time'], plan=plan[0]['Plan'])
        assert samples['exists']['rows'] == samples['scalar']['rows'] == []
        monkeypatch.setattr(rm.capture_namespace, 'input_tenants', lambda _current: ['test'])
        ready._rotation(connection, current, ready.ROTATION, 17)
        connection.execute(text("SET LOCAL statement_timeout='3s'"))
        started = time.perf_counter()
        assert ready._completed_turn(connection, current) == 17
        samples['bounded_selection_seconds'] = time.perf_counter() - started
        for identity in range(21, 41):
            connection.execute(text('INSERT INTO sources (id,migration_project_id) VALUES (:id,8)'), {'id':identity})
            connection.execute(scope.cursors.insert().values(tenant_id='test',entity_type=ready.KIND,
                owner_id=identity,cursor_key='{}',cursor_id=0,done=True))
        ready._rotation(connection, current, ready.ROTATION, 17)
        assert ready._completed_turn(connection, current) is None
        assert ready._completed_turn(connection, current) == 17
        record_property('selection_plan', json.dumps(samples, default=str))
