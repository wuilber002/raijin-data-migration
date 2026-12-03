"""Private parent document staging, not HTTP enablement or cloud operations."""

from contextlib import contextmanager
from datetime import datetime, timezone
import json

import pytest
from sqlalchemy import event, select, update

from app import console_read_models as rm, maintenance, cost_aggregates as math
from app import console_cost_parent_builds as builds
from test_console_read_models import engine, settle
from test_console_read_models_postgres import postgres
from test_cost_aggregates import estimate

AT = datetime(2026, 12, 3, tzinfo=timezone.utc)
BASIS = 'a'*64


@pytest.fixture(params=['engine', 'postgres'])
def db(request):
    engine = request.getfixturevalue(request.param)
    with engine.begin() as connection:
        builds.metadata.create_all(connection)
    rm.start_bootstrap(engine)
    settle(engine)
    return engine


@contextmanager
def unit(engine):
    token = maintenance.admit(engine, 'console-consolidator')
    assert token
    try:
        with rm.projection_transaction(engine) as connection:
            assert rm._lock(connection)
            yield connection, rm.state(connection)
    finally:
        maintenance.finish(engine, token, 'console-consolidator')


def start(engine, scope='source'):
    with unit(engine) as (connection, current):
        return builds.begin(connection, current, scope=scope, identity=1, basis=BASIS, reference_at=AT)['generation']


def metrics(engine, generation):
    with engine.connect() as connection:
        return json.loads(builds.get(connection, rm.state(connection), generation)['metrics_json'])


def test_page_cursor_metrics_and_parts_commit_or_rollback_together(db):
    generation = start(db)
    with pytest.raises(RuntimeError, match='page fault'):
        with unit(db) as (connection, current):
            assert builds.feed_page(connection, current, generation, basis=BASIS, expected_cursor=0,
                identities=[1, 2], estimates={1:estimate(1)}, limit=2, done=False) == 2
            raise RuntimeError('page fault')
    with db.connect() as connection:
        row = builds.get(connection, rm.state(connection), generation)
        assert row['cursor_id'] == 0 and row['revision'] == 0
        assert connection.execute(select(builds.parts)).first() is None
    with unit(db) as (connection, current):
        builds.feed_page(connection, current, generation, basis=BASIS, expected_cursor=0,
            identities=[1, 2], estimates={1:estimate(1)}, limit=2, done=False)
        with pytest.raises(ValueError, match='cursor'):
            builds.feed_page(connection, current, generation, basis=BASIS, expected_cursor=0,
                identities=[1, 2], estimates={1:estimate(1)}, limit=2, done=False)
    assert metrics(db, generation) == math.contribution(estimate(1))['metrics']


@pytest.mark.parametrize('scope', ['source', 'project'])
def test_changes_behind_cursor_coalesce_and_changes_above_it_are_seen_by_later_pages(db, scope):
    generation = start(db, scope)
    with unit(db) as (connection, current):
        builds.feed_page(connection, current, generation, basis=BASIS, expected_cursor=0,
            identities=[1, 2], estimates={1:estimate(1)}, limit=2, done=False)
        # New member below the cursor; repeated metadata/copy changes coalesce.
        assert builds.mark_dirty(connection, current, generation, basis=BASIS, identities=[1, 2, 3]) == 2
        builds.mark_dirty(connection, current, generation, basis=BASIS, identities=[1, 2, 3])
        assert builds.pending_page(connection, current, generation, basis=BASIS, limit=1) == [1]
        assert builds.pending_page(connection, current, generation, basis=BASIS, limit=2) == [1, 2]
        builds.feed_page(connection, current, generation, basis=BASIS, expected_cursor=2,
            identities=[3], estimates={3:estimate(3, 3)}, limit=2, done=True)
        with pytest.raises(ValueError, match='pending'):
            builds.seal(connection, current, generation, basis=BASIS)
        builds.correct_page(connection, current, generation, basis=BASIS, identities=[1, 2],
            estimates={1:estimate(1, 2), 2:estimate(2, 4)}, limit=2)
        # A deleted/reparented wave is removed by the same compensating path.
        builds.mark_dirty(connection, current, generation, basis=BASIS, identities=[3])
        builds.correct_page(connection, current, generation, basis=BASIS, identities=[3], estimates={}, limit=1)
        sealed = builds.seal(connection, current, generation, basis=BASIS)
        assert sealed['state'] == 'SEALED'
        packet1, packet2 = math.contribution(estimate(1, 2)), math.contribution(estimate(2, 4))
        assert json.loads(sealed['metrics_json']) == math.combine(math.combine(math.empty(), packet1), packet2)
        rows = list(connection.scalars(select(builds.parts.c.row_json).order_by(builds.parts.c.wave_id)))
        assert [json.loads(row) for row in rows] == [math.wave_row(packet1), math.wave_row(packet2)]


def test_correction_and_dirty_ack_are_atomic_with_each_other(db):
    generation = start(db)
    with unit(db) as (connection, current):
        builds.feed_page(connection, current, generation, basis=BASIS, expected_cursor=0,
            identities=[1], estimates={1:estimate(1)}, limit=1, done=True)
        builds.mark_dirty(connection, current, generation, basis=BASIS, identities=[1])
    before = metrics(db, generation)
    with pytest.raises(RuntimeError):
        with unit(db) as (connection, current):
            builds.correct_page(connection, current, generation, basis=BASIS, identities=[1], estimates={}, limit=1)
            raise RuntimeError('correction fault')
    assert metrics(db, generation) == before
    with unit(db) as (connection, current):
        assert builds.pending_page(connection, current, generation, basis=BASIS, limit=1) == [1]
        builds.correct_page(connection, current, generation, basis=BASIS, identities=[1], estimates={}, limit=1)
        assert json.loads(builds.seal(connection, current, generation, basis=BASIS)['metrics_json']) == math.empty()


def test_wave_inserted_above_the_cursor_after_eof_cannot_be_lost_before_sealing(db):
    generation = start(db)
    with unit(db) as (connection, current):
        assert builds.feed_page(connection, current, generation, basis=BASIS, expected_cursor=0,
            identities=[], estimates={}, limit=2, done=True) == 1
        assert builds.mark_dirty(connection, current, generation, basis=BASIS, identities=[999]) == 1
        with pytest.raises(ValueError, match='pending'):
            builds.seal(connection, current, generation, basis=BASIS)
        builds.correct_page(connection, current, generation, basis=BASIS,
            identities=[999], estimates={999:estimate(999)}, limit=2)
        assert json.loads(builds.seal(connection, current, generation, basis=BASIS)['metrics_json'])['waves'] == 1


def test_sealed_parts_and_headers_are_immutable_and_sealing_does_not_publish_a_root_snapshot(db):
    generation = start(db)
    with unit(db) as (connection, current):
        before = list(connection.execute(select(rm.snapshots)))
        builds.feed_page(connection, current, generation, basis=BASIS, expected_cursor=0,
            identities=[], estimates={}, limit=1, done=True)
        sealed = builds.seal(connection, current, generation, basis=BASIS)
        assert list(connection.execute(select(rm.snapshots))) == before
        assert rm.facts.timestamp(sealed['reference_at']) == AT
        for operation in [lambda:builds.mark_dirty(connection, current, generation, basis=BASIS, identities=[1]),
                lambda:builds.seal(connection, current, generation, basis=BASIS),
                lambda:builds.feed_page(connection, current, generation, basis=BASIS, expected_cursor=0,
                    identities=[1], estimates={1:estimate(1)}, limit=1, done=True)]:
            with pytest.raises(ValueError, match='not writable'):
                operation()


def test_basis_and_namespace_changes_reject_stale_writers_without_losing_their_private_candidate(db):
    generation = start(db)
    with unit(db) as (connection, current):
        with pytest.raises(ValueError, match='not writable'):
            builds.feed_page(connection, current, generation, basis='b'*64, expected_cursor=0,
                identities=[1], estimates={1:estimate(1)}, limit=1, done=True)
        with pytest.raises(ValueError, match='namespace'):
            builds.get(connection, dict(current, tenant_id='another-namespace'), generation)
        assert builds.get(connection, current, generation)['cursor_id'] == 0


def test_another_candidate_does_not_edit_the_last_sealed_document(db):
    first = start(db)
    with unit(db) as (connection, current):
        builds.feed_page(connection, current, first, basis=BASIS, expected_cursor=0,
            identities=[1], estimates={1:estimate(1)}, limit=1, done=True)
        original = builds.seal(connection, current, first, basis=BASIS)
        rows = list(connection.execute(select(builds.parts).where(builds.parts.c.generation == first)))
    second = start(db)
    with unit(db) as (connection, current):
        builds.feed_page(connection, current, second, basis=BASIS, expected_cursor=0,
            identities=[1], estimates={1:estimate(1, 99)}, limit=1, done=True)
        builds.seal(connection, current, second, basis=BASIS)
        assert dict(builds.get(connection, current, first)) == original
        assert list(connection.execute(select(builds.parts).where(builds.parts.c.generation == first))) == rows


def test_private_generation_context_cannot_cross_read_or_write_the_active_parent(db):
    from app import console_generation_context as context
    active = start(db)
    with unit(db) as (connection, current):
        private = dict(current, id=2, tenant_id='parent-private-namespace', generation='b'*32)
        connection.execute(rm.control.insert().values(**private))
        with context.candidate():
            actual = rm.state(connection)
            with pytest.raises(ValueError, match='namespace'):
                builds.get(connection, current, active)
            assert builds.get(connection, actual, active) is None
            candidate = builds.begin(connection, actual, scope='source', identity=1,
                basis='b'*64, reference_at=AT)
            builds.feed_page(connection, actual, candidate['generation'], basis='b'*64, expected_cursor=0,
                identities=[1], estimates={1:estimate(1)}, limit=1, done=True)
        assert builds.get(connection, current, candidate['generation']) is None
        assert builds.get(connection, current, active)['cursor_id'] == 0


def test_suspension_blocks_writes_even_with_a_stale_shadow_control_argument(db):
    generation = start(db)
    with unit(db) as (connection, current):
        connection.execute(update(rm.control).where(rm.control.c.id == 1).values(state='SUSPENDED'))
        with pytest.raises(ValueError, match='baseline'):
            builds.feed_page(connection, current, generation, basis=BASIS, expected_cursor=0,
                identities=[1], estimates={1:estimate(1)}, limit=1, done=True)
        with pytest.raises(ValueError, match='baseline'):
            builds.begin(connection, current, scope='project', identity=1, basis=BASIS, reference_at=AT)
        assert builds.get(connection, current, generation)['cursor_id'] == 0  # Read-only remains possible.


@pytest.mark.parametrize('identities,estimates,limit', [([2, 1], {}, 2), ([1, 1], {}, 2),
    ([0], {}, 1), ([True], {}, 1), ([1, 2], {}, 1), ([1], {2:estimate(2)}, 1),
    ([1], {1:estimate(2)}, 1), ([1], {}, 0)])
def test_invalid_pages_do_not_mutate_the_candidate(db, identities, estimates, limit):
    generation = start(db)
    with unit(db) as (connection, current):
        before = dict(builds.get(connection, current, generation))
        with pytest.raises(ValueError):
            builds.feed_page(connection, current, generation, basis=BASIS, expected_cursor=0,
                identities=identities, estimates=estimates, limit=limit, done=True)
        assert dict(builds.get(connection, current, generation)) == before
        assert connection.execute(select(builds.parts)).first() is None


def test_staging_performs_no_domain_query_or_mutation(db):
    generation = start(db)
    statements = []
    def capture(_c, _cu, sql, *_):
        statements.append(sql.lower())
    event.listen(db, 'before_cursor_execute', capture)
    try:
        with unit(db) as (connection, current):
            builds.feed_page(connection, current, generation, basis=BASIS, expected_cursor=0,
                identities=[1], estimates={1:estimate(1)}, limit=1, done=True)
            builds.mark_dirty(connection, current, generation, basis=BASIS, identities=[1])
            builds.correct_page(connection, current, generation, basis=BASIS, identities=[1],
                estimates={1:estimate(1, 2)}, limit=1)
            builds.seal(connection, current, generation, basis=BASIS)
    finally:
        event.remove(db, 'before_cursor_execute', capture)
    assert not any(f' {verb} {table}' in sql for sql in statements for verb in ('from', 'join', 'update', 'into')
        for table in ('objects', 'transfer_queue_items', 'sources', 'waves', 'cost_pricing', 'global_aws_pricing'))


def test_reading_sealed_detail_pages_is_read_only_ordered_and_does_not_recalculate(db, monkeypatch):
    generation = start(db)
    with unit(db) as (connection, current):
        with pytest.raises(ValueError, match='not sealed'):
            builds.read_sealed_page(connection, current, generation)
        builds.feed_page(connection, current, generation, basis=BASIS, expected_cursor=0,
            identities=[1, 2, 3], estimates={identity:estimate(identity) for identity in (1, 2, 3)}, limit=3, done=True)
        builds.seal(connection, current, generation, basis=BASIS)
    monkeypatch.setattr(math, 'contribution', lambda *_: pytest.fail('Detail read tried to calculate'))
    monkeypatch.setattr(math, 'wave_row', lambda *_: pytest.fail('Detail read tried to rebuild public rows'))
    statements = []
    def capture(_c, _cu, sql, *_):
        statements.append(sql.lower())
    event.listen(db, 'before_cursor_execute', capture)
    try:
        with db.connect() as connection:
            transaction = connection.begin()
            if connection.dialect.name == 'postgresql':
                connection.exec_driver_sql('SET TRANSACTION READ ONLY')
            current = rm.state(connection)
            assert [row['wave_id'] for row in builds.read_sealed_page(connection, current, generation, limit=2)] == [1, 2]
            assert [row['wave_id'] for row in builds.read_sealed_page(connection, current, generation, after_wave_id=2, limit=2)] == [3]
            assert builds.read_sealed_page(connection, current, generation, after_wave_id=3, limit=2) == []
            transaction.rollback()
    finally:
        event.remove(db, 'before_cursor_execute', capture)
    assert not any(sql.lstrip().startswith(('insert ', 'update ', 'delete ')) or 'count(' in sql or 'sum(' in sql for sql in statements)


@pytest.mark.parametrize('raw', ['{}', '[]', '{"wave_id":2,"one_time":1,"complete":true}',
    '{"wave_id":1,"one_time":true,"complete":true}', '{"wave_id":1,"one_time":NaN,"complete":true}',
    '{"wave_id":1,"one_time":-1,"complete":true}', '{"wave_id":1,"one_time":1,"complete":"true"}', 'x'*4097])
def test_damaged_sealed_rows_are_never_returned_as_plausible_zero(db, raw):
    generation = start(db)
    with unit(db) as (connection, current):
        builds.feed_page(connection, current, generation, basis=BASIS, expected_cursor=0,
            identities=[1], estimates={1:estimate(1)}, limit=1, done=True)
        builds.seal(connection, current, generation, basis=BASIS)
        connection.execute(update(builds.parts).where(builds.parts.c.generation == generation).values(row_json=raw))
    with db.connect() as connection, pytest.raises(ValueError):
        builds.read_sealed_page(connection, rm.state(connection), generation)


@pytest.mark.parametrize('db', ['postgres'], indirect=True)
def test_postgres_sealed_detail_page_seeks_after_cursor_without_sorting_ten_thousand_parts(db):
    generation = start(db)
    with unit(db) as (connection, current):
        for cursor in range(0, 10000, 1000):
            identities = list(range(cursor+1, cursor+1001))
            assert builds.feed_page(connection, current, generation, basis=BASIS, expected_cursor=cursor,
                identities=identities, estimates={identity:estimate(identity) for identity in identities},
                limit=1000, done=cursor == 9000) == 1000
        builds.seal(connection, current, generation, basis=BASIS)
        connection.exec_driver_sql('ANALYZE console_cost_parent_parts')
        statements = []
        def capture(_c, _cu, sql, parameters, *_):
            if 'FROM console_cost_parent_parts' in sql:
                statements.append((sql, parameters))
        event.listen(connection, 'before_cursor_execute', capture)
        try:
            assert [row['wave_id'] for row in builds.read_sealed_page(connection, current, generation,
                after_wave_id=5000, limit=2)] == [5001, 5002]
        finally:
            event.remove(connection, 'before_cursor_execute', capture)
        assert len(statements) == 1 and 'packet_json' not in statements[0][0]
        sql, parameters = statements[0]
        plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+sql, parameters).scalar_one()[0]['Plan']
        indexes = set()
        def check(node):
            assert node['Node Type'] not in {'Seq Scan', 'Sort', 'Aggregate'}
            assert node.get('Rows Removed by Filter', 0) <= 2
            if 'Index Name' in node:
                indexes.add(node['Index Name'])
            for child in node.get('Plans', []):
                check(child)
        check(plan)
        assert 'console_cost_parent_parts_pkey' in indexes
