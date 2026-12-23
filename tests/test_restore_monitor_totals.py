"""Exact aggregates and PostgreSQL index-range plans for the five-row page."""
import json

import pytest
from sqlalchemy import BigInteger, Column, Integer, MetaData, String, Table, create_engine, event, text
from sqlalchemy.orm import Session

from app import console_restore_monitor as monitor, restore_monitor_totals as totals
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.fixture(params=['sqlite', 'postgresql'])
def monitor_db(request):
    db = (create_engine('sqlite+pysqlite:///:memory:') if request.param == 'sqlite'
          else request.getfixturevalue('pricing_postgres'))
    table = Table('objects', MetaData(), Column('id', BigInteger, primary_key=True),
                  Column('wave_id', Integer, index=True), Column('state', String(32)),
                  Column('size_bytes', BigInteger))
    table.create(db)
    yield db, table
    if request.param == 'sqlite':
        db.dispose()


def test_mixed_storage_classes_are_unique_and_scoped(monitor_db):
    db, _ = monitor_db
    with db.begin() as connection:
        connection.exec_driver_sql('ALTER TABLE objects ADD COLUMN storage_class VARCHAR(64)')
        objects = Table('objects', MetaData(), autoload_with=connection)
        connection.execute(objects.insert(), [
            dict(id=i, wave_id=wave, storage_class=tier, state='RESTORED', size_bytes=100)
            for i,(wave,tier) in enumerate(((1,'STANDARD'),(1,'GLACIER'),(1,'STANDARD'),
                                          (2,None),(3,'DEEP_ARCHIVE')),1)])
    with Session(db) as session:
        rows=totals.read(session, objects, [1,2])
        assert rows[1]['storage_classes']==['GLACIER','STANDARD']
        assert rows[1]['tier_totals']=={'GLACIER':dict(objects=1,bytes=100),'STANDARD':dict(objects=2,bytes=200)}
        assert rows[1]['total_files']==3
        assert rows[2]['storage_classes']==[]


def test_historical_reference_combines_bounded_pages_without_losing_rows(monitor_db, monkeypatch):
    db, _ = monitor_db
    monkeypatch.setattr(monitor, 'REFERENCE_OBJECT_PAGE', 2)
    with db.begin() as connection:
        connection.exec_driver_sql('ALTER TABLE objects ADD COLUMN storage_class VARCHAR(64)')
        objects = Table('objects', MetaData(), autoload_with=connection)
        connection.execute(objects.insert(), [
            dict(id=identity, wave_id=wave, storage_class=tier, state=state, size_bytes=size)
            for identity, wave, tier, state, size in (
                (1, 1, 'STANDARD', 'VERIFIED', 0),
                (2, 99, 'GLACIER', 'FAILED', 100),
                (4, 1, 'STANDARD', 'TRANSFERRED', 8),
                (8, 1, 'GLACIER', 'RESTORED', 10),
                (16, 1, 'STANDARD', 'FAILED', 20),
                (32, 1, None, 'DISCOVERED', 40),
                (64, 1, 'UNKNOWN', 'TRANSFERRING', 80),
            )
        ])
        pages = []
        def query(statement):
            result = connection.execute(statement)
            groups = result.mappings().all()
            pages.append(sum(row['total_files'] for row in groups))
            return groups

        actual = totals.combine(monitor._reference_groups(query, objects, [1, 2]))
        expected = totals.combine(connection.execute(
            totals.statement(objects, [1, 2], db.dialect.name)).mappings())
        assert actual == expected
        assert actual[1]['tier_totals']['STANDARD'] == dict(objects=3, bytes=28)
        assert pages == [2, 2, 2, 0, 0]


def test_historical_reference_uses_index_for_sparse_waves(pricing_postgres):
    with pricing_postgres.begin() as connection:
        connection.exec_driver_sql(
            'CREATE TABLE objects (id bigint PRIMARY KEY, wave_id bigint, '
            'storage_class varchar(64), state varchar(32), size_bytes bigint)')
        objects = Table('objects', MetaData(), autoload_with=connection)
        assert not connection.scalar(monitor.REFERENCE_INDEX_READY)
        connection.exec_driver_sql('CREATE INDEX ix_objects_monitor_wave_id ON objects (wave_id, id) '
                                   'WHERE wave_id IS NOT NULL')
        assert connection.scalar(monitor.REFERENCE_INDEX_READY)
        connection.exec_driver_sql("INSERT INTO objects SELECT n, CASE WHEN mod(n, 3) = 0 THEN NULL "
                                   "WHEN mod(n, 101) = 0 THEN 15 ELSE 1 END, 'STANDARD', 'TRANSFERRED', 1 "
                                   "FROM generate_series(1, 100000) n")
        connection.exec_driver_sql('ANALYZE objects')
        plans = []

        def query(statement):
            sql = str(statement.compile(dialect=connection.dialect,
                                        compile_kwargs={'literal_binds': True}))
            plans.append('\n'.join(connection.execute(text('EXPLAIN (ANALYZE, COSTS OFF) ' + sql)).scalars()))
            return connection.execute(statement).mappings()

        actual = totals.combine(monitor._reference_groups(query, objects, [15, 1]))
        assert actual[15]['total_files'] == 660
        assert actual[1]['total_files'] == 66007
        assert len(plans) > 2
        assert 'ix_objects_monitor_wave_id' in plans[0], plans[0]
        assert all('Limit' in plan for plan in plans)


def test_all_states_large_sizes_empty_waves_and_foreign_rows_are_exact(monitor_db):
    db, objects = monitor_db
    states = ('DISCOVERED', 'RESTORED', 'TRANSFERRING', 'TRANSFERRED', 'VERIFIED', 'FAILED')
    with db.begin() as c:
        c.execute(objects.insert(), [dict(id=i+1, wave_id=wave, state=state, size_bytes=2**45+i)
                  for i, (wave, state) in enumerate((w, s) for w in (1, 2, 99) for s in states)])
    statements = []
    def count(*args):
        statements.append(args[2])
    with Session(db) as session:
        event.listen(db, 'before_cursor_execute', count)
        try:
            actual = totals.read(session, objects, [1, 2, 3])
        finally:
            event.remove(db, 'before_cursor_execute', count)
        reference = {row['wave_id']: {k: int(v) for k, v in row.items() if k != 'wave_id'}
                     for row in session.execute(totals.statement(objects, [1, 2, 3], 'sqlite')).mappings()}
        assert actual[1] == reference[1] and actual[2] == reference[2]
        assert 99 not in actual
        assert all(v == 0 for v in actual.get(3, {}).values())
        assert actual[1]['total_files'] == 6 and actual[1]['restored_files'] == 4
        assert actual[1]['transferred_files'] == 2 and actual[1]['failed_files'] == 1
        assert len(statements) == 1
        assert totals.read(session, objects, []) == {}


@pytest.mark.parametrize('ids', [[], list(range(1, 7)), [1, 1], [True], [0], [-1], [2**63]])
def test_unbounded_or_invalid_wave_sets_are_rejected(monitor_db, ids):
    db, objects = monitor_db
    with pytest.raises(ValueError):
        totals.statement(objects, ids, db.dialect.name)


def test_postgres_plan_seeks_wave_index_instead_of_grouping_inventory(monitor_db, record_property):
    db, objects = monitor_db
    if db.dialect.name != 'postgresql':
        pytest.skip('Actual PostgreSQL planner')
    with db.begin() as c:
        c.exec_driver_sql('ALTER TABLE objects ADD COLUMN storage_class VARCHAR(64) DEFAULT \'STANDARD\'')
        objects = Table('objects', MetaData(), autoload_with=c)
        query = totals.statement(objects, [1, 2, 3, 4, 5], 'postgresql')
        sql = str(query.compile(dialect=db.dialect, compile_kwargs={'literal_binds': True}))
        def walk(node):
            yield node
            for child in node.get('Plans', []):
                yield from walk(child)
        literal = '(VALUES (1), (2), (3), (4), (5))'
        assert sql.count(literal) == 1
        prepared = sql.replace(literal, '(VALUES ($1), ($2), ($3), ($4), ($5))')
        reference = str(totals.statement(objects, [1, 2, 3, 4, 5], 'sqlite').compile(
            dialect=db.dialect, compile_kwargs={'literal_binds': True}))
        assert reference.count('(1, 2, 3, 4, 5)') == 1
        reference = reference.replace('(1, 2, 3, 4, 5)', '($1, $2, $3, $4, $5)')
        scenarios = {}
        # Both physical layouts matter: the clustered reference already seeks
        # the index. Interleaved waves reproduce its broad generic scan without
        # forcing planner switches or changing resource/cost settings.
        for layout, foreign in (('clustered', '999'), ('interleaved', '999+mod(n,2)')):
            c.exec_driver_sql('TRUNCATE objects')
            c.exec_driver_sql("INSERT INTO objects SELECT n,CASE WHEN n<=25 THEN (n-1)/5+1 ELSE "
                + foreign + " END,'TRANSFERRED',1099511627776 FROM generate_series(1,30000) n")
            c.exec_driver_sql('ANALYZE objects')
            c.exec_driver_sql('PREPARE kei_monitor_totals(bigint,bigint,bigint,bigint,bigint) AS ' + prepared)
            c.exec_driver_sql('PREPARE kei_monitor_reference(bigint,bigint,bigint,bigint,bigint) AS ' + reference)
            plans = {}
            for mode in ('force_custom_plan', 'force_generic_plan'):
                c.exec_driver_sql('SET LOCAL plan_cache_mode=' + mode)
                plan = c.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '
                                        'EXECUTE kei_monitor_totals(1,2,3,4,5)').scalar_one()[0]
                nodes = list(walk(plan['Plan']))
                assert not any(n['Node Type'] == 'Seq Scan' and n.get('Relation Name') == 'objects' for n in nodes)
                assert any('wave_id' in n.get('Index Cond', '') for n in nodes)
                assert any(n['Node Type'] == 'Aggregate' and n['Actual Loops'] == 5 for n in nodes)
                assert plan['Plan']['Actual Rows'] == 5
                old = c.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '
                                       'EXECUTE kei_monitor_reference(1,2,3,4,5)').scalar_one()[0]
                if layout == 'interleaved' and mode == 'force_generic_plan':
                    assert any(n['Node Type'] == 'Seq Scan' for n in walk(old['Plan']))
                    def blocks(result):
                        return sum(result['Plan'][key] for key in ('Shared Hit Blocks', 'Shared Read Blocks'))
                    assert blocks(plan) < blocks(old)
                plans[mode] = dict(candidate=plan, reference=old)
            scenarios[layout] = plans
            c.exec_driver_sql('DEALLOCATE kei_monitor_totals')
            c.exec_driver_sql('DEALLOCATE kei_monitor_reference')
        record_property('restore_monitor_index_plan', json.dumps(scenarios))
