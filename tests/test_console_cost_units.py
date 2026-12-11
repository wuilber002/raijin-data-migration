"""Applied-ledger cursors, cost generations, clocks and auxiliary failures."""

from datetime import datetime, timedelta, timezone
import json

import pytest
from sqlalchemy import event, select, text, update

from app import console_read_models as rm, console_cost_units as costs, maintenance
from test_console_generation_rebuild import db
from test_console_read_models import engine, obj, settle
from test_console_read_models_postgres import postgres


@pytest.fixture
def costdb(db):
    with db.begin() as connection:
        connection.execute(text('CREATE TABLE runtime_settings(id INTEGER PRIMARY KEY, '
            'cost_estimation_enabled BOOLEAN,multipart_part_size_mib INTEGER)'))
        connection.execute(text('INSERT INTO runtime_settings VALUES(1,true,64)'))
        kind = 'TIMESTAMPTZ' if db.dialect.name == 'postgresql' else 'TIMESTAMP'
        connection.execute(text('ALTER TABLE objects ADD COLUMN restore_expires_at '+kind))
    return db


def unit(db, limit=2):
    token = maintenance.admit(db, 'console-consolidator')
    assert token
    try:
        with rm.projection_transaction(db) as connection:
            assert rm._lock(connection)
            return costs.advance(connection, rm.state(connection), rm.now(), limit)
    finally:
        maintenance.finish(db, token, 'console-consolidator')


def ready(db, limit=5):
    for _ in range(300):
        result = rm.consume(db, batch_size=limit)
        assert result['processed']+result.get('inventory_processed', 0)+result.get('rebuild_failed_attempt_budget', 0) <= limit
        with db.connect() as connection:
            current = rm.state(connection)
            if not costs.pending(connection, current, rm.now()) and not rm.capture_namespace.pending(connection, current['tenant_id']):
                return
    pytest.fail('Cost quantities did not settle')


def quantity(db, scope='source', identity=1):
    with db.connect() as connection:
        return costs.quantities(connection, rm.state(connection), scope, identity, rm.now())


def test_diagnostics_never_creates_cost_work_or_scans_inventory(costdb):
    statements = []
    event.listen(costdb, 'before_cursor_execute', lambda _c, _cu, sql, *_: statements.append(sql.lower()))
    with costdb.connect() as connection:
        data = costs.diagnostics(connection, rm.state(connection))
        assert data['configured_part_mib'] == 64 and data['head'] is None
        assert connection.execute(select(costs.generations)).first() is None
    assert not any(' from objects' in sql or ' from transfer_queue_items' in sql or 'count(' in sql or
        sql.lstrip().startswith(('insert ', 'update ', 'delete ')) for sql in statements)


def test_bootstrap_compensation_reparent_delete_and_parameter_rebuild(costdb):
    with costdb.begin() as connection:
        obj(connection, identity=1, size=16*1024**2)
        obj(connection, identity=5, size=128*1024**2+1)
    ready(costdb, 2)
    assert quantity(costdb)['metrics']['objects'] == 2
    assert quantity(costdb)['metrics']['oci_write_operations'] == 6
    previous = quantity(costdb)['generation']
    with costdb.begin() as connection:
        connection.execute(text('UPDATE objects SET source_id=2,wave_id=20,size_bytes=:size WHERE id=1'), {'size': 32*1024**2+1})
        connection.execute(text('DELETE FROM objects WHERE id=5'))
    ready(costdb, 2)
    assert quantity(costdb)['metrics'] == {}
    assert quantity(costdb, identity=2)['metrics']['objects'] == 1
    assert quantity(costdb, 'wave', 20)['metrics']['oci_write_operations'] == 3
    with costdb.begin() as connection:
        connection.execute(text('UPDATE runtime_settings SET multipart_part_size_mib=16'))
    with pytest.raises(rm.ProjectionUnavailable):
        quantity(costdb, 'wave', 20)
    ready(costdb, 1)
    current = quantity(costdb, 'wave', 20)
    assert current['part_mib'] == 16 and current['generation'] != previous
    assert current['metrics']['oci_write_operations'] == 5


def test_cursor_uses_serialized_applied_ledger_not_concurrent_producer_id_frontier(costdb, monkeypatch):
    with costdb.begin() as connection:
        for identity in (2, 8, 20):
            obj(connection, identity=identity, size=100)
    with monkeypatch.context() as patch:
        patch.setattr(costs, 'guarded_advance', lambda *_: 0)
        settle(costdb)
        assert unit(costdb, 1) == 1
        with costdb.connect() as connection:
            row = costs.head(connection, rm.state(connection)['tenant_id'])
            assert costs._generation(connection, row['tenant_id'], row['building_generation'])['cursor_id'] == 2
        with costdb.begin() as connection:
            obj(connection, identity=1, size=50)  # Late below the candidate cursor.
            connection.execute(text('UPDATE objects SET size_bytes=200 WHERE id=2'))
            connection.execute(text('DELETE FROM objects WHERE id=8'))
            connection.execute(text('UPDATE objects SET source_id=2,wave_id=20 WHERE id=20'))
        settle(costdb)
        for _ in range(10):
            unit(costdb, 1)
            with costdb.connect() as connection:
                if not costs.pending(connection, rm.state(connection), rm.now()):
                    break
    assert quantity(costdb)['metrics']['objects'] == 2
    assert quantity(costdb)['metrics']['bytes'] == 250
    assert quantity(costdb, identity=2)['metrics']['objects'] == 1
    assert quantity(costdb, identity=2)['metrics']['bytes'] == 100


def test_open_clock_forward_backward_and_transfer_end_are_compensated(costdb, monkeypatch):
    start = datetime(2026, 12, 3, tzinfo=timezone.utc)
    clock = [start]
    monkeypatch.setattr(rm, 'now', lambda: clock[0])
    with costdb.begin() as connection:
        obj(connection, size=1024**3, state='RESTORED')
        connection.execute(text("UPDATE objects SET storage_class='GLACIER',restored_at=:at WHERE id=1"),
            {'at': start+timedelta(seconds=10)})
    ready(costdb)
    assert quantity(costdb)['observed_gib_months'] == 0
    clock[0] = start+timedelta(seconds=20)
    with pytest.raises(rm.ProjectionUnavailable):
        quantity(costdb)
    ready(costdb)
    assert quantity(costdb)['observed_gib_months'] == pytest.approx(10/(30*86400))
    clock[0] = start
    ready(costdb)
    assert quantity(costdb)['observed_gib_months'] == 0
    clock[0] = start+timedelta(seconds=30)
    with costdb.begin() as connection:
        connection.execute(text("UPDATE objects SET state='TRANSFERRED',transferred_at=:at WHERE id=1"),
            {'at': start+timedelta(seconds=25)})
    ready(costdb)
    assert quantity(costdb)['observed_gib_months'] == pytest.approx(15/(30*86400))
    assert quantity(costdb)['metrics'].get('in_progress_objects', 0) == 0
    with costdb.connect() as connection:
        assert connection.execute(select(costs.clocks)).first() is None


def test_auxiliary_failure_commits_root_change_but_invalidates_and_rebuilds_cost(costdb, monkeypatch):
    with costdb.begin() as connection:
        obj(connection, size=100)
    ready(costdb)
    def fail(*_):
        raise RuntimeError('sensitive SQL/provider detail must not be stored')
    with costdb.begin() as connection:
        connection.execute(text('UPDATE objects SET size_bytes=200 WHERE id=1'))
    with monkeypatch.context() as patch:
        patch.setattr(costs, '_flush', fail)
        rm.consume(costdb, batch_size=10)
    with costdb.begin() as connection:
        current = rm.state(connection)
        assert rm.read_snapshot(connection, 'source', 1)['payload']['totals']['bytes'] == 200
        assert not rm.capture_namespace.pending(connection, current['tenant_id'])
        assert current['last_error_code'] is None
        row = costs.head(connection, current['tenant_id'])
        assert row['active_generation'] is None and row['error_code'] == 'RuntimeError'
        assert 'sensitive' not in str(dict(row))
        connection.execute(update(costs.heads).values(retry_at=None))
    ready(costdb)
    assert quantity(costdb)['metrics']['bytes'] == 200


def test_gc_failure_never_invalidates_active_quantities(costdb, monkeypatch):
    with costdb.begin() as connection:
        obj(connection)
    ready(costdb)
    with costdb.begin() as connection:
        connection.execute(text('UPDATE runtime_settings SET multipart_part_size_mib=16'))
    ready(costdb, 1)
    active = quantity(costdb)['generation']
    def fail(*_):
        raise RuntimeError('private GC fault')
    with monkeypatch.context() as patch:
        patch.setattr(costs, '_collect', fail)
        for _ in range(5):
            unit(costdb, 2)
    assert quantity(costdb)['generation'] == active
    with costdb.connect() as connection:
        row = costs.head(connection, rm.state(connection)['tenant_id'])
        assert row['gc_error_code'] == 'RuntimeError' and row['error_code'] is None


def test_legacy_timing_upgrade_replays_without_crossing_unaccounted_cursor_hole(costdb, monkeypatch):
    at = datetime(2026, 12, 3, tzinfo=timezone.utc)
    monkeypatch.setattr(rm, 'now', lambda: at+timedelta(seconds=20))
    with costdb.begin() as connection:
        obj(connection, size=1024**3, state='RESTORED')
        connection.execute(text("UPDATE objects SET storage_class='GLACIER',restored_at=:at WHERE id=1"), {'at': at})
    with monkeypatch.context() as patch:
        patch.setattr(costs, 'guarded_advance', lambda *_: 0)
        settle(costdb)
        with costdb.begin() as connection:
            raw = connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.entity_type == 'objects'))
            payload = json.loads(raw)
            payload.pop('cost_timing_version'); payload.pop('cost_restored_at')
            connection.execute(update(rm.ledger).where(rm.ledger.c.entity_type == 'objects').values(payload_json=rm.dumps(payload)))
        assert unit(costdb, 1) == 1
        with costdb.connect() as connection:
            row = costs.head(connection, rm.state(connection)['tenant_id'])
            gen = costs._generation(connection, row['tenant_id'], row['building_generation'])
            assert row['replay_object_id'] == 1 and gen['cursor_id'] == 0
            assert connection.execute(select(costs.cells)).first() is None
        settle(costdb)  # Normal object replay restores precision and clears retry.
    ready(costdb)
    assert quantity(costdb)['metrics']['objects'] == 1
    assert quantity(costdb)['observed_gib_months'] == pytest.approx(20/(30*86400))


def test_disable_and_reenable_rebuilds_from_latest_applied_ledger(costdb):
    with costdb.begin() as connection:
        obj(connection, size=100)
    ready(costdb)
    with costdb.begin() as connection:
        connection.execute(text('UPDATE runtime_settings SET cost_estimation_enabled=false'))
        connection.execute(text('UPDATE objects SET size_bytes=300'))
    rm.consume(costdb)
    with pytest.raises(rm.ProjectionUnavailable):
        quantity(costdb)
    with costdb.begin() as connection:
        connection.execute(text('UPDATE runtime_settings SET cost_estimation_enabled=true'))
    ready(costdb)
    assert quantity(costdb)['metrics']['bytes'] == 300


def test_quantity_reader_does_not_publish_prefix_as_complete_while_root_baseline_builds(costdb):
    with costdb.begin() as connection:
        obj(connection)
    ready(costdb)
    with costdb.begin() as connection:
        connection.execute(update(rm.control).where(rm.control.c.id == 1).values(baseline_complete=False))
    with pytest.raises(rm.ProjectionUnavailable):
        quantity(costdb)


def test_single_entity_budget_advances_replacement_during_continuous_input(costdb):
    with costdb.begin() as connection:
        for identity in range(1, 9):
            obj(connection, identity=identity, size=32*1024**2+1)
    ready(costdb)
    previous = quantity(costdb)['generation']
    with costdb.begin() as connection:
        connection.execute(text('UPDATE runtime_settings SET multipart_part_size_mib=16'))
    input_applied = auxiliary_applied = 0
    for number in range(100):
        with costdb.begin() as connection:
            connection.execute(text('UPDATE objects SET size_bytes=:size WHERE id=1'), {'size': 32*1024**2+number})
        result = rm.consume(costdb, batch_size=1)
        assert result['processed']+result.get('inventory_processed', 0)+result.get('rebuild_failed_attempt_budget', 0) <= 1
        input_applied += result['processed']
        auxiliary_applied += result.get('cost_quantity_processed', 0)
        with costdb.connect() as connection:
            current = rm.state(connection)
            if not costs.pending(connection, current, rm.now()):
                break
    else:
        pytest.fail('One-entity cost bootstrap starved under continuous traffic')
    assert input_applied and auxiliary_applied
    assert quantity(costdb)['generation'] != previous
    assert quantity(costdb)['part_mib'] == 16


def test_real_sql_failure_rolls_back_only_auxiliary_savepoint(costdb, monkeypatch):
    with costdb.begin() as connection:
        obj(connection, size=100)
    ready(costdb)
    def fail(connection, *_):
        connection.execute(text('SELECT * FROM deliberate_missing_cost_test_table'))
    with costdb.begin() as connection:
        connection.execute(text('UPDATE objects SET size_bytes=222 WHERE id=1'))
    with monkeypatch.context() as patch:
        patch.setattr(costs, '_flush', fail)
        result = rm.consume(costdb)
        assert result['processed']
    with costdb.begin() as connection:
        current = rm.state(connection)
        assert current['last_error_code'] is None
        assert not rm.capture_namespace.pending(connection, current['tenant_id'])
        assert rm.read_snapshot(connection, 'source', 1)['payload']['totals']['bytes'] == 222
        row = costs.head(connection, current['tenant_id'])
        assert row['active_generation'] is None
        assert row['error_code'] in ('ProgrammingError', 'OperationalError')
        connection.execute(update(costs.heads).values(retry_at=None))
    with pytest.raises(rm.ProjectionUnavailable):
        quantity(costdb)
    ready(costdb)
    assert quantity(costdb)['metrics']['bytes'] == 222


def test_batched_open_clock_is_rolled_back_when_auxiliary_flush_fails(costdb, monkeypatch):
    """The batched clock write must not escape Root's auxiliary savepoint."""
    with costdb.begin() as connection:
        obj(connection, size=100)
    ready(costdb)
    with costdb.begin() as connection:
        assert connection.execute(select(costs.clocks)).first() is None
        connection.execute(text("UPDATE objects SET storage_class='GLACIER', "
            "state='RESTORED', restored_at=:at, size_bytes=222 WHERE id=1"),
            {'at': datetime.now(timezone.utc)})
    observed = []
    def fail_after_clock(connection, *_):
        observed.append(connection.execute(select(costs.clocks)).first() is not None)
        raise RuntimeError('simulated post-clock failure')
    with monkeypatch.context() as patch:
        patch.setattr(costs, '_flush', fail_after_clock)
        assert rm.consume(costdb, batch_size=10)['processed']
    assert observed == [True]
    with costdb.begin() as connection:
        current = rm.state(connection)
        assert connection.execute(select(costs.clocks)).first() is None
        assert rm.read_snapshot(connection, 'source', 1)['payload']['totals']['bytes'] == 222
        assert costs.head(connection, current['tenant_id'])['active_generation'] is None
        connection.execute(update(costs.heads).values(retry_at=None))
    ready(costdb)
    with costdb.connect() as connection:
        assert connection.execute(select(costs.clocks)).first() is not None
    assert quantity(costdb)['metrics']['bytes'] == 222


def test_invalid_configuration_never_truncates_or_hot_retries(costdb):
    with costdb.begin() as connection:
        obj(connection)
    ready(costdb)
    with costdb.begin() as connection:
        connection.execute(text('UPDATE runtime_settings SET multipart_part_size_mib=15'))
    for _ in range(3):
        result = rm.consume(costdb, batch_size=1)
        assert result.get('cost_quantity_processed', 0) == 0
    with costdb.connect() as connection:
        current = rm.state(connection)
        assert costs.pending(connection, current, rm.now())
        assert not costs.work_pending(connection, current, rm.now())
        assert costs.diagnostics(connection, current)['configuration_error'] == 'ValueError'
    with pytest.raises(rm.ProjectionUnavailable):
        quantity(costdb)


def test_private_namespace_cost_cleanup_preserves_active_quantities(costdb):
    from app import console_generation_cleanup as cleanup, console_generation_rebuild as rebuild
    from app import console_generation_context as context
    from test_console_generation_cleanup import finish
    with costdb.begin() as connection:
        obj(connection, size=100)
    ready(costdb)
    active = quantity(costdb)
    requested = rebuild.request(costdb)
    with costdb.begin() as connection, context.candidate():
        current = rm.state(connection)
        row = costs.configure(connection, current, rm.now())
        gen = row['building_generation']
        assert current['tenant_id'] != requested['active_tenant']
        connection.execute(costs.cells.insert().values(tenant_id=current['tenant_id'], generation=gen,
            scope_type='source', scope_id=1, metrics_json='{"objects":1,"bytes":999}'))
        connection.execute(costs.clocks.insert().values(tenant_id=current['tenant_id'], generation=gen,
            object_id=1, source_id=1, start_us=123, active=True))
    cleanup.cancel(costdb, requested['execution_id'])
    finish(costdb, through_worker=False, limit=1)
    assert quantity(costdb)['metrics'] == active['metrics']
    assert quantity(costdb)['generation'] == active['generation']
    with costdb.connect() as connection:
        for table in costs.metadata.sorted_tables:
            assert connection.execute(select(table).where(table.c.tenant_id == requested['candidate_tenant'])).first() is None


def test_replacement_generation_keeps_cost_namespaces_isolated_and_blocks_incompatible_cutover(costdb):
    from app import console_generation_context as context, console_generation_rebuild as rebuild
    from app import console_generation_cutover as cutover
    from test_console_generation_cutover import validated
    with costdb.begin() as connection:
        obj(connection, size=32*1024**2+1)
    ready(costdb)
    active = quantity(costdb)
    requested = validated(costdb)
    with costdb.connect() as connection, context.candidate():
        private = costs.quantities(connection, rm.state(connection), 'source', 1, rm.now())
        assert private['metrics'] == active['metrics'] and private['generation'] != active['generation']
    with costdb.begin() as connection:
        connection.execute(text('UPDATE runtime_settings SET multipart_part_size_mib=16'))
    with pytest.raises(rm.ProjectionUnavailable):
        cutover.promote(costdb, requested['execution_id'])
    for _ in range(250):
        rm.consume(costdb, batch_size=10)
        with costdb.connect() as connection:
            if rebuild.current(connection)['state'] != 'READY' or costs.pending(connection, rm.state(connection), rm.now()):
                continue
            with context.candidate():
                if costs.pending(connection, rm.state(connection), rm.now()):
                    continue
                private = costs.quantities(connection, rm.state(connection), 'source', 1, rm.now())
            break
    else:
        pytest.fail('Both cost namespaces did not become compatible')
    assert private['part_mib'] == 16 and private['metrics']['oci_write_operations'] == 5
    assert cutover.promote(costdb, requested['execution_id'])['state'] == 'COLLECTING'
    assert quantity(costdb)['generation'] == private['generation']
    assert quantity(costdb)['metrics'] == private['metrics']


def test_postgres_quantity_bootstrap_seeks_applied_ledger_primary_key(postgres):
    # Add optional settings only after the minimal capture cohort is installed.
    rm.start_bootstrap(postgres)
    settle(postgres)
    with postgres.begin() as connection:
        connection.execute(text('CREATE TABLE runtime_settings(id INTEGER PRIMARY KEY,cost_estimation_enabled BOOLEAN,multipart_part_size_mib INTEGER)'))
        connection.execute(text('INSERT INTO runtime_settings VALUES(1,true,64)'))
    with postgres.begin() as connection:
        current = rm.state(connection)
        packet = rm.dumps(dict(s=1, w=10, b=1024, k='STANDARD', a=None, r=None, q=None, x=None))
        connection.execute(text("INSERT INTO console_read_contributions(tenant_id,entity_type,entity_id,payload_json) "
            "SELECT :owner,'objects',g,:packet FROM generate_series(1,10000) g"),
            {'owner': current['tenant_id'], 'packet': packet})
        row = costs.configure(connection, current, rm.now())
        # If a tiny empty baseline already completed, explicitly create the
        # replacement used by this controlled partial-prefix scale fixture.
        if not row['building_generation']:
            connection.execute(text('UPDATE runtime_settings SET multipart_part_size_mib=16'))
    with postgres.begin() as connection:
        current = rm.state(connection)
        row = costs.configure(connection, current, rm.now())
        identity = row['building_generation']
        assert identity
        connection.execute(update(costs.generations).where(costs.generations.c.generation == identity).values(cursor_id=7000))
        connection.execute(costs.cells.insert(), [dict(tenant_id=current['tenant_id'], generation=identity,
            scope_type=scope, scope_id=owner, metrics_json=rm.dumps(dict(objects=7000, bytes=7000*1024,
                oci_write_operations=7000))) for scope, owner in [('source', 1), ('wave', 10)]])
        connection.execute(text('ANALYZE console_read_contributions'))
    captured = []
    def record(_c, _cu, sql, parameters, *_args):
        if sql.lstrip().lower().startswith('select') and 'from console_read_contributions' in sql.lower():
            captured.append((sql, parameters))
    event.listen(postgres, 'before_cursor_execute', record)
    try:
        assert unit(postgres, 20) == 20
    finally:
        event.remove(postgres, 'before_cursor_execute', record)
    assert len(captured) == 1 and 'offset' not in captured[0][0].lower()
    with postgres.connect() as connection:
        plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+captured[0][0], captured[0][1]).scalar_one()[0]['Plan']
        def nodes(node):
            return [node]+[child for item in node.get('Plans', []) for child in nodes(item)]
        assert any(node['Node Type'] in ('Index Scan', 'Index Only Scan') and
            node.get('Index Name') == 'console_read_contributions_pkey' for node in nodes(plan))
        assert not any(node['Node Type'] in ('Seq Scan', 'Sort', 'Aggregate') for node in nodes(plan))
        assert plan['Actual Rows'] == 20
        values = json.loads(connection.scalar(select(costs.cells.c.metrics_json).where(
            costs.cells.c.generation == identity, costs.cells.c.scope_type == 'source')))
        assert values['objects'] == 7020 and values['bytes'] == 7020*1024


def test_postgres_clock_pages_and_latest_scope_bound_use_prefix_indexes(postgres):
    rm.start_bootstrap(postgres)
    settle(postgres)
    at = datetime(1970, 1, 1, tzinfo=timezone.utc)+timedelta(microseconds=5000)
    with postgres.begin() as connection:
        connection.execute(text('CREATE TABLE runtime_settings(id INTEGER PRIMARY KEY,cost_estimation_enabled BOOLEAN,multipart_part_size_mib INTEGER)'))
        connection.execute(text('INSERT INTO runtime_settings VALUES(1,true,64)'))
    ready(postgres)
    with postgres.begin() as connection:
        current = rm.state(connection)
        row = costs.head(connection, current['tenant_id'])
        gen = costs._generation(connection, current['tenant_id'], row['active_generation'])
        connection.execute(text('INSERT INTO console_cost_open_clocks(tenant_id,generation,object_id,source_id,wave_id,start_us,active) '
            'SELECT :owner,:gen,g,1+(g-1)%100,10+(g-1)%100,g,g<=5000 FROM generate_series(1,10000) g'),
            {'owner': current['tenant_id'], 'gen': gen['generation']})
        connection.execute(costs.cells.insert().values(tenant_id=current['tenant_id'], generation=gen['generation'],
            scope_type='source', scope_id=1, metrics_json=rm.dumps(dict(objects=100, bytes=100,
                observed_open_bytes=50, observed_open_byte_start_us=50*(1+4901)//2))))
        connection.execute(text('ANALYZE console_cost_open_clocks'))
    captured = []
    def record(_c, _cu, sql, parameters, *_args):
        if sql.lstrip().lower().startswith('select') and 'from console_cost_open_clocks' in sql.lower():
            captured.append((sql, parameters))
    event.listen(postgres, 'before_cursor_execute', record)
    try:
        with postgres.connect() as connection:
            values = costs.quantities(connection, rm.state(connection), 'source', 1, at)
            assert values['observed_gib_months'] > 0
            due = costs._clocks_due(connection, current['tenant_id'], gen, at-timedelta(microseconds=4000), 20)
            assert [item['object_id'] for item in due] == list(range(1001, 1021))
    finally:
        event.remove(postgres, 'before_cursor_execute', record)
    assert len(captured) == 4  # Two empty readiness seeks, latest scoped start, one due page.
    with postgres.connect() as connection:
        for sql, parameters in captured:
            plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+sql, parameters).scalar_one()[0]['Plan']
            def nodes(node):
                return [node]+[child for item in node.get('Plans', []) for child in nodes(item)]
            indexed = [node for node in nodes(plan) if node['Node Type'] in ('Index Scan', 'Index Only Scan')]
            expected = 'ix_console_cost_clocks_source' if 'source_id =' in sql else 'ix_console_cost_clocks_due'
            assert any(node['Index Name'] == expected for node in indexed), (sql, plan)
            assert all('active' in node.get('Index Cond', '') and node.get('Rows Removed by Filter', 0) <= 20
                for node in indexed), (sql, plan)
            assert not any(node['Node Type'] in ('Seq Scan', 'Sort', 'Aggregate') for node in nodes(plan))
            assert plan['Actual Rows'] <= 20
