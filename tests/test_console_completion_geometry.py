"""Typed source/time input seeks on the real Root's applied report records."""

from contextlib import contextmanager
from datetime import timedelta
import json
import time

import pytest
from sqlalchemy import delete, event, insert, select, text, update
from sqlalchemy.orm import Session

from app import main, console_read_models as rm, console_report_records as records
from app import console_completion_geometry as geometry
from test_console_report_statistics import report_model
from test_console_cost_adapter import cost_model, AT
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_read_models import settle


@contextmanager
def root(engine):
    with engine.begin() as connection:
        assert rm._lock(connection)
        connection.info['console_projection_budget'] = (connection.get_transaction(), time.monotonic()+30)
        yield connection, rm.state(connection)


@pytest.fixture(autouse=True)
def prepared_geometry(request):
    # Pure option tests do not request an engine or manufacture any state.
    if 'report_model' not in request.fixturenames:
        return
    engine = request.getfixturevalue('report_model')
    for _ in range(10):
        with root(engine) as (connection, current):
            for kind in geometry.KINDS:
                geometry.request_replay(connection, current, kind)
            if all(geometry.ready(connection, current, kind) for kind in geometry.KINDS):
                return
        settle(engine)
    pytest.fail('Geometry coverage did not finish')


def read(engine, source=1, kind='transfer_lane_segments', **options):
    with root(engine) as (connection, current):
        return geometry.page(connection, current, source, kind, **options)


def test_real_root_keeps_zero_bytes_open_ends_and_exact_large_integers_without_text_reads(report_model):
    with report_model.begin() as connection:
        connection.execute(update(main.TransferLaneSegment).where(main.TransferLaneSegment.id == 1).values(
            started_at=AT, completed_at=AT+timedelta(seconds=10)))
        connection.execute(update(main.TransferLaneSegment).where(main.TransferLaneSegment.id == 2).values(
            started_at=AT+timedelta(seconds=1), completed_at=None))
    settle(report_model)
    sql, offsets = [], []
    def record(_c, _cu, statement, params, *_a):
        normalized = ' '.join(statement.lower().split())
        sql.append(normalized)
        if ' offset ' in normalized:
            # SQLite's SQLAlchemy dialect emits OFFSET 0 for an ordinary
            # LIMIT. It is not cursor pagination by a growing offset.
            assert report_model.dialect.name == 'sqlite'
            offsets.append(params[-1])
    event.listen(report_model, 'before_cursor_execute', record)
    try:
        first = read(report_model, limit=1)
        second = read(report_model, after=first['next_after'], limit=1)
    finally:
        event.remove(report_model, 'before_cursor_execute', record)
    assert first['items'][0]['bytes_transferred'] == 2**60+3
    assert first['items'][0]['queue_item_id'] == 1
    assert first['items'][0]['started_at'] == AT
    assert first['items'][0]['completed_at'] == AT+timedelta(seconds=10)
    assert second['items'][0]['bytes_transferred'] == 0 and second['items'][0]['completed_at'] is None
    assert second['next_after'] is None
    forbidden = [statement for statement in sql if any(token in statement for token in (
        'payload_json', ' from objects ', ' from transfer_lane_segments ', ' from transfer_queue_items ', 'count(', 'sum('))]
    assert not forbidden, forbidden
    assert all(offset == 0 for offset in offsets)
    assert not any(statement.startswith(('insert ', 'update ', 'delete ')) for statement in sql)


def test_start_time_and_identity_keyset_are_stable_across_equal_timestamps(report_model):
    with report_model.begin() as connection:
        connection.execute(update(main.TransferLaneSegment).values(started_at=AT))
    settle(report_model)
    first = read(report_model, limit=1)
    second = read(report_model, limit=1, after=first['next_after'])
    assert [first['items'][0]['entity_id'], second['items'][0]['entity_id']] == [1, 2]
    assert second['next_after'] is None
    with report_model.begin() as connection:
        connection.execute(update(main.TransferLaneSegment).where(main.TransferLaneSegment.id == 2)
            .values(started_at=AT-timedelta(seconds=1)))
    settle(report_model)
    assert [item['entity_id'] for item in read(report_model)['items']] == [2, 1]


def test_replay_is_explicit_bounded_and_preserves_future_protocol_and_bootstrap_marker(report_model):
    table = geometry.rows
    with report_model.begin() as connection:
        connection.execute(delete(geometry.replays))
        connection.execute(delete(table).where(table.c.entity_type == 'transfer_lane_segments'))
        connection.execute(update(table).where(table.c.entity_type == 'transfer_dispatch_batches').values(protocol=2))
        rm.enqueue(connection, rm.state(connection), 'transfer_lane_segments', 1, initial=True)
    with pytest.raises(rm.ProjectionUnavailable, match='replay explícito'):
        read(report_model)
    sql = []
    def record(_c, _cu, statement, *_a): sql.append(' '.join(statement.lower().split()))
    event.listen(report_model, 'before_cursor_execute', record)
    try:
        with root(report_model) as (connection, current):
            assert geometry.request_replay(connection, current, 'transfer_lane_segments', limit=1) == 1
            assert connection.scalar(select(rm.changes.c.bootstrap).where(
                rm.changes.c.entity_type == 'transfer_lane_segments', rm.changes.c.entity_id == 1)) is True
    finally:
        event.remove(report_model, 'before_cursor_execute', record)
    assert not any(' from '+name+' ' in statement for name in ('objects', 'transfer_lane_segments', 'transfer_queue_items')
        for statement in sql)
    settle(report_model)
    # After the explicit first page, Root owns the finite continuation.
    # The other kind is still absent until explicitly requested.
    assert len(read(report_model)['items']) == 2
    with root(report_model) as (connection, current):
        assert geometry.request_replay(connection, current, 'transfer_lane_segments', limit=1) == 0
        assert geometry.request_replay(connection, current, 'transfer_dispatch_batches', limit=100) == 2
    settle(report_model)
    with pytest.raises(rm.ProjectionUnavailable, match='replay explícito'):
        read(report_model, kind='transfer_dispatch_batches')
    with report_model.connect() as connection:
        assert set(connection.scalars(select(table.c.protocol).where(
            table.c.entity_type == 'transfer_dispatch_batches'))) == {2}


def test_old_owner_and_new_owner_index_change_or_delete_only_with_root_commit(report_model):
    with Session(report_model) as session:
        session.add(main.Source(id=2, name='other', s3_bucket='other', destination_bucket='other', aws_region='sa-east-1'))
        session.add(main.Wave(id=4, source_id=2, name='other-wave', max_bytes=1, restore_days=4, restore_tier='BULK'))
        session.commit()
    settle(report_model)
    with report_model.begin() as connection:
        connection.execute(update(main.TransferLaneSegment).where(main.TransferLaneSegment.id == 1).values(source_id=2, wave_id=4))
    with pytest.raises(RuntimeError, match='fixture crash'):
        with root(report_model) as (connection, current):
            packet = rm._payloads(connection, [dict(entity_type='transfer_lane_segments', entity_id=1)])[('transfer_lane_segments', 1)]
            rm._apply(connection, current, 'transfer_lane_segments', 1, packet)
            assert [item['entity_id'] for item in geometry.page(connection, current, 2, 'transfer_lane_segments')['items']] == [1]
            raise RuntimeError('fixture crash')
    assert [item['entity_id'] for item in read(report_model)['items']] == [1, 2]
    assert read(report_model, source=2)['items'] == []
    settle(report_model)
    assert [item['entity_id'] for item in read(report_model)['items']] == [2]
    assert [item['entity_id'] for item in read(report_model, source=2)['items']] == [1]
    with report_model.begin() as connection:
        connection.execute(delete(main.TransferLaneSegment).where(main.TransferLaneSegment.id == 1))
    settle(report_model)
    assert read(report_model, source=2)['items'] == []


def test_geometry_requires_root_budget_and_rejects_corrupt_rows_not_empty_source(report_model):
    with report_model.begin() as connection:
        with pytest.raises(RuntimeError, match='Root transaction'):
            geometry.page(connection, rm.state(connection), 1, 'transfer_lane_segments')
        connection.execute(update(geometry.rows).where(geometry.rows.c.entity_type == 'transfer_lane_segments',
            geometry.rows.c.entity_id == 1).values(valid=False))
    with pytest.raises(rm.ProjectionUnavailable, match='incompatíveis'):
        read(report_model)
    with root(report_model) as (connection, current):
        with pytest.raises(ValueError, match='another Root'):
            geometry.page(connection, dict(current, tenant_id='unrelated'), 1, 'transfer_lane_segments')
        connection.info['console_projection_budget'] = (connection.get_transaction(), time.monotonic()-1)
        with pytest.raises(rm.ProjectionUnavailable, match='Orçamento'):
            geometry.request_replay(connection, current, 'transfer_lane_segments')


@pytest.mark.parametrize('options', [dict(source=0), dict(source=True), dict(kind='objects'), dict(kind=[]),
    dict(limit=True), dict(limit=0), dict(limit=1001), dict(after=(AT, True)), dict(after=(None, 1)),
    dict(after=('bad', 1)), dict(after=[AT, 1])])
def test_bad_scope_or_page_is_rejected_before_database(options):
    with pytest.raises(ValueError):
        geometry.page(None, {}, **{'source':1, 'kind':'transfer_lane_segments', **options})


def test_postgres_source_time_and_pending_checks_use_natural_bounded_indexes(report_model):
    if report_model.dialect.name != 'postgresql': pytest.skip('Natural PostgreSQL execution plan')
    with report_model.begin() as connection:
        current = rm.state(connection)
        original = dict(connection.execute(select(geometry.rows).where(geometry.rows.c.entity_type == 'transfer_lane_segments').limit(1)).mappings().one())
        connection.execute(insert(geometry.rows), [dict(original, entity_id=identity, source_id=2)
            for identity in range(100, 20100)])
        connection.execute(text('ANALYZE console_completion_geometry'))
    sql = []
    def record(_c, _cu, statement, params, *_a):
        if ' from console_completion_geometry ' in ' '.join(statement.lower().split()): sql.append((statement, params))
    with root(report_model) as (connection, current):
        connection.execute(text('SET TRANSACTION READ ONLY'))
        event.listen(connection, 'before_cursor_execute', record)
        try: result = geometry.page(connection, current, 1, 'transfer_lane_segments', limit=1)
        finally: event.remove(connection, 'before_cursor_execute', record)
        assert len(result['items']) == 1 and len(sql) == 2
        for statement, params in sql:
            plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+statement, params).scalar()[0]['Plan']
            assert plan['Node Type'] == 'Limit'
            scan = plan['Plans'][0]
            assert scan['Node Type'] in {'Index Scan', 'Index Only Scan'}
            assert scan['Index Name'] in {'ix_console_completion_source_time', 'ix_console_completion_incompatible'}
            assert scan.get('Rows Removed by Filter', 0) == 0
            assert plan.get('Shared Hit Blocks', 0)+plan.get('Shared Read Blocks', 0) < 40


def test_source_only_dispatch_decision_is_indexed_without_a_fictitious_wave(report_model):
    with Session(report_model) as session:
        session.add(main.TransferDispatchBatch(id=3, source_id=1, wave_id=None, started_at=AT))
        session.commit()
    settle(report_model)
    value = read(report_model, kind='transfer_dispatch_batches')
    assert any(item['entity_id'] == 3 and item['wave_id'] is None for item in value['items'])
    with report_model.connect() as connection:
        assert connection.execute(select(records.records).where(records.records.c.entity_type == 'transfer_dispatch_batches',
            records.records.c.entity_id == 3)).first() is None
        assert connection.execute(select(rm.snapshots).where(rm.snapshots.c.scope_type == 'ui/wave-report',
            rm.snapshots.c.scope_id == 0)).first() is None


def test_replay_frontier_and_enqueues_roll_back_together_then_resume(report_model):
    with report_model.begin() as connection:
        connection.execute(delete(geometry.replays).where(geometry.replays.c.entity_type == 'transfer_lane_segments'))
    with pytest.raises(RuntimeError, match='fixture crash'):
        with root(report_model) as (connection, current):
            assert geometry.request_replay(connection, current, 'transfer_lane_segments', limit=1) == 1
            assert connection.scalar(select(geometry.replays.c.cursor_id).where(
                geometry.replays.c.entity_type == 'transfer_lane_segments')) == 1
            raise RuntimeError('fixture crash')
    with report_model.connect() as connection:
        assert connection.execute(select(geometry.replays).where(
            geometry.replays.c.entity_type == 'transfer_lane_segments')).first() is None
        assert connection.execute(select(rm.changes).where(rm.changes.c.entity_type == 'transfer_lane_segments')).first() is None
    with root(report_model) as (connection, current):
        assert geometry.request_replay(connection, current, 'transfer_lane_segments', limit=1) == 1


def test_known_gc_checkpoints_translate_once_while_future_and_finished_are_preserved(report_model):
    from app import console_generation_cleanup as cleanup
    old_count = len(cleanup.NAMESPACE_TABLES_V19)
    cases = [('before', 5, 'PENDING', cleanup.V19_TABLE_CONTRACT),
        ('tail', old_count+1, 'WORKING', cleanup.V19_TABLE_CONTRACT),
        ('done', old_count+1, 'DONE', cleanup.V19_TABLE_CONTRACT),
        ('future', old_count+1, 'PENDING', 'future-contract'),
        ('bad', -1, 'PENDING', cleanup.V19_TABLE_CONTRACT)]
    with root(report_model) as (connection, current):
        connection.execute(cleanup.checkpoints.insert(), [dict(execution_id=name, namespace='fixture-'+name,
            purpose='RETIRED', state=state, table_index=index, cursor_json='[5]', table_contract=contract,
            not_before=AT, created_at=AT, updated_at=AT) for name, index, state, contract in cases])
        before = {row['execution_id']: dict(row) for row in connection.execute(select(cleanup.checkpoints)).mappings()}
        cleanup.migrate_v19_checkpoints(connection)
        after = {row['execution_id']: dict(row) for row in connection.execute(select(cleanup.checkpoints)).mappings()}
        cleanup.migrate_v19_checkpoints(connection)
        assert {row['execution_id']: dict(row) for row in connection.execute(select(cleanup.checkpoints)).mappings()} == after
        assert after['before'] == dict(before['before'], table_contract=cleanup.V20_TABLE_CONTRACT)
        assert after['tail'] == dict(before['tail'], table_contract=cleanup.V20_TABLE_CONTRACT, table_index=old_count+3)
        assert all(after[name] == before[name] for name in ('done', 'future', 'bad'))
        assert cleanup._table('console_completion_geometry') is geometry.rows
        assert cleanup._table('console_completion_replays') is geometry.replays


def test_explicit_prepare_resumes_in_real_root_without_exceeding_budget(report_model):
    with report_model.begin() as connection:
        connection.execute(delete(geometry.replays))
        connection.execute(delete(geometry.rows))
        before = rm.state(connection)
        routes = list(connection.execute(select(rm.routes)))
    geometry.prepare(report_model)
    for _ in range(40):
        result = rm.consume(report_model, batch_size=3, budget_seconds=30)
        assert result['processed']+result['inventory_processed'] <= 3
        with report_model.connect() as connection:
            current = rm.state(connection)
            if all(geometry.ready(connection, current, kind) for kind in geometry.KINDS):
                break
    else: pytest.fail('Root did not finish the explicitly requested replay')
    assert len(read(report_model)['items']) == 2
    with report_model.connect() as connection:
        expected = geometry.diagnostics(connection, rm.state(connection))
        assert rm.state(connection)['tenant_id'] == before['tenant_id']
        assert list(connection.execute(select(rm.routes))) == routes
    assert geometry.prepare(report_model) == expected


def test_one_entity_turn_reserves_replay_progress_without_discarding_pending_input(report_model):
    with report_model.begin() as connection:
        connection.execute(delete(geometry.replays))
    geometry.prepare(report_model)
    # Pay/ack the two initially requested identities before requesting the
    # next replay page. A reserved turn must not skip its predecessor receipts.
    result = rm.consume(report_model, batch_size=2, budget_seconds=30)
    assert result['processed'] == 2
    with report_model.begin() as connection:
        connection.execute(update(main.TransferLaneSegment).where(main.TransferLaneSegment.id == 2).values(bytes_transferred=1))
        connection.execute(update(rm.control).where(rm.control.c.id == 1).values(version=32))
        queued = list(connection.execute(select(rm.changes).order_by(rm.changes.c.entity_type, rm.changes.c.entity_id)))
    result = rm.consume(report_model, batch_size=1, budget_seconds=30)
    assert result['processed'] == 0 and result['completion_geometry_processed'] == 1
    assert result['inventory_processed'] == 1
    with report_model.connect() as connection:
        row = geometry._control(connection, rm.state(connection), 'transfer_dispatch_batches')
        assert row['cursor_id'] == 2 and not row['enumerated'] and not row['done']
        after = list(connection.execute(select(rm.changes).order_by(rm.changes.c.entity_type, rm.changes.c.entity_id)))
        assert all(item in after for item in queued)


def test_replay_prepare_respects_maintenance_and_expired_unit_rolls_back(report_model, monkeypatch):
    from app import maintenance
    with report_model.begin() as connection:
        connection.execute(delete(geometry.replays))
        connection.execute(update(maintenance.control).where(maintenance.control.c.id == 1)
            .values(active=True, state='QUIESCENT'))
    with pytest.raises(rm.ProjectionUnavailable, match='manutenção'):
        geometry.prepare(report_model)
    with report_model.begin() as connection:
        assert connection.execute(select(geometry.replays)).first() is None
        connection.execute(update(maintenance.control).where(maintenance.control.c.id == 1).values(active=False, state='NORMAL'))
    geometry.prepare(report_model)
    with root(report_model) as (connection, current):
        before = list(connection.execute(select(geometry.replays).order_by(geometry.replays.c.entity_type)))
        queued = list(connection.execute(select(rm.changes).order_by(rm.changes.c.entity_type, rm.changes.c.entity_id)))
        original = geometry.request_replay
        def expired(*args, **kwargs):
            original(*args, **kwargs)
            raise rm.ProjectionUnavailable('Orçamento da unidade encerrado')
        monkeypatch.setattr(geometry, 'request_replay', expired)
        assert geometry.guarded_advance(connection, current, 1) == 0
        assert list(connection.execute(select(geometry.replays).order_by(geometry.replays.c.entity_type))) == before
        assert list(connection.execute(select(rm.changes).order_by(rm.changes.c.entity_type, rm.changes.c.entity_id))) == queued


def test_idle_geometry_diagnostics_and_future_controls_never_start_or_overwrite_replay(report_model):
    with report_model.begin() as connection:
        connection.execute(delete(geometry.replays))
    with root(report_model) as (connection, current):
        assert not geometry.work_pending(connection, current)
        assert geometry.guarded_advance(connection, current, 1) == 0
        assert all(row is None for row in geometry.diagnostics(connection, current)['kinds'].values())
    geometry.prepare(report_model)
    with report_model.begin() as connection:
        connection.execute(update(geometry.replays).values(protocol=geometry.REPLAY_VERSION+1))
    with root(report_model) as (connection, current):
        assert not geometry.work_pending(connection, current)
        assert geometry.guarded_advance(connection, current, 1) == 0
    with pytest.raises(rm.ProjectionUnavailable, match='incompatível'):
        geometry.prepare(report_model)
    with report_model.connect() as connection:
        assert set(connection.scalars(select(geometry.replays.c.protocol))) == {geometry.REPLAY_VERSION+1}
