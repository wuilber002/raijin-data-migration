"""Active-wave range plans and exact legacy ownership/rate semantics."""
import json
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import (BigInteger, Column, DateTime, Float, Integer, MetaData,
                        String, Table, create_engine, event, func, select)
from sqlalchemy.orm import Session

from app import operations_transfer_totals as totals
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.fixture(params=['sqlite', 'postgresql'])
def transfer_db(request):
    db = (create_engine('sqlite+pysqlite:///:memory:') if request.param == 'sqlite'
          else request.getfixturevalue('pricing_postgres'))
    meta = MetaData()
    sources = Table('sources', meta, Column('id', Integer, primary_key=True),
                    Column('name', String), Column('migration_project_id', Integer))
    waves = Table('waves', meta, Column('id', Integer, primary_key=True),
                  Column('source_id', Integer), Column('name', String))
    queue = Table('transfer_queue_items', meta, Column('id', Integer, primary_key=True),
                  Column('wave_id', Integer), Column('state', String, index=True))
    objects = Table('objects', meta, Column('id', BigInteger, primary_key=True),
        Column('wave_id', Integer, index=True), Column('source_id', Integer),
        Column('state', String), Column('size_bytes', BigInteger),
        Column('transfer_progress_at', DateTime(timezone=True)),
        Column('transfer_progress_bytes', BigInteger), Column('transfer_rate_mbps', Float))
    meta.create_all(db)
    at = datetime(2026, 12, 11, tzinfo=timezone.utc)
    with db.begin() as c:
        c.execute(sources.insert(), [dict(id=i, name=str(i), migration_project_id=i) for i in (1, 2)])
        c.execute(waves.insert(), [dict(id=i, name=str(i), source_id=1 if i < 3 else 2)
                                  for i in (1, 2, 3, 99, 100)])
        c.execute(queue.insert(), [dict(id=i, wave_id=wave, state=state) for i, (wave, state)
            in enumerate(((1, 'LEASED'), (1, 'LEASED'), (2, 'LEASED'), (3, 'LEASED'), (99, 'READY')), 1)])
    yield db, objects, waves, sources, queue, at
    if request.param == 'sqlite':
        db.dispose()


@pytest.mark.parametrize('project', [None, 1, 2])
def test_exact_totals_and_recent_rate_in_one_read_even_with_mixed_ownership(transfer_db, project):
    db, objects, waves, sources, queue, at = transfer_db
    with db.begin() as c:
        c.execute(objects.insert(), [dict(id=i+1, wave_id=wave, source_id=1 if i%2 else 2,
            state=state, size_bytes=2**45+i, transfer_rate_mbps=1.25 if i%3 else None,
            transfer_progress_bytes=i*100,
            transfer_progress_at=at-timedelta(minutes=10) if i%4 else at)
            for i, (wave, state) in enumerate((w, s) for w in (1, 3, 99) for s in
                ('DISCOVERED', 'RESTORED', 'TRANSFERRING', 'TRANSFERRED', 'VERIFIED', 'FAILED', 'TRANSFERRING'))])
    statements = []
    def observe(_c, _cur, sql, *_a): statements.append(sql)
    with Session(db) as session:
        event.listen(db, 'before_cursor_execute', observe)
        try:
            actual = totals.read(session, objects, waves, sources, queue, project_id=project, since=at-timedelta(minutes=2))
        finally:
            event.remove(db, 'before_cursor_execute', observe)
        reference = list(session.execute(totals.statement(objects, waves, sources, queue,
            project_id=project, since=at-timedelta(minutes=2), dialect='sqlite')).mappings())
        assert actual == reference
        original_rate = session.scalar(select(func.coalesce(func.sum(objects.c.transfer_rate_mbps), 0)).where(
            objects.c.state == 'TRANSFERRING', objects.c.transfer_progress_at >= at-timedelta(minutes=2),
            objects.c.source_id.in_(select(sources.c.id).where(
                sources.c.migration_project_id == project if project is not None else True)),
            objects.c.wave_id.in_(select(queue.c.wave_id).where(queue.c.state == 'LEASED'))))
        if project is None:
            assert sum(row['recent_live_mbps'] for row in actual) == original_rate
        assert [row['wave_id'] for row in actual] == ({None: [1, 3], 1: [1], 2: [3]}[project])
        assert actual[0]['total_files'] == 7 and actual[0]['transferred_files'] == 2
        assert len(statements) == 1 and statements[0].lstrip().upper().startswith('SELECT')


def test_postgres_plan_keeps_each_inventory_read_correlated_to_active_wave(transfer_db, record_property):
    db, objects, waves, sources, queue, at = transfer_db
    if db.dialect.name != 'postgresql':
        pytest.skip('Actual PostgreSQL planner')
    with db.begin() as c:
        c.exec_driver_sql("INSERT INTO objects(id,wave_id,source_id,state,size_bytes,transfer_rate_mbps) "
            "SELECT n,CASE WHEN n<=25 THEN 1 ELSE 99+mod(n,2) END,1,'TRANSFERRED',1099511627776,0 "
            "FROM generate_series(1,30000)n")
        c.exec_driver_sql('ANALYZE objects')
        def walk(node):
            yield node
            for child in node.get('Plans', []): yield from walk(child)
        plans = {}
        for policy, dialect in (('candidate', 'postgresql'), ('reference_grouping', 'sqlite')):
            query = totals.statement(objects, waves, sources, queue, project_id=None, since=at, dialect=dialect)
            sql = str(query.compile(dialect=db.dialect, compile_kwargs={'literal_binds': True}))
            assert sql.count("= 'LEASED'") == 1
            sql = sql.replace("= 'LEASED'", '= $1')
            c.exec_driver_sql('PREPARE operations_transfer_' + policy + '(text) AS ' + sql)
            plans[policy] = {}
            for mode in ('force_custom_plan', 'force_generic_plan'):
                c.exec_driver_sql('SET LOCAL plan_cache_mode=' + mode)
                plan = c.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) EXECUTE '
                    + 'operations_transfer_' + policy + "('LEASED')").scalar_one()[0]
                plans[policy][mode] = plan
                if policy == 'candidate':
                    nodes = list(walk(plan['Plan']))
                    assert not any(n['Node Type'] == 'Seq Scan' and n.get('Relation Name') == 'objects' for n in nodes)
                    assert any('wave_id' in n.get('Index Cond', '') for n in nodes)
                    assert plan['Plan']['Actual Rows'] == 1
            c.exec_driver_sql('DEALLOCATE operations_transfer_' + policy)
        record_property('operations_transfer_range_plan', json.dumps(plans))
