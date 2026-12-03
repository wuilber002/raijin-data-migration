"""One historical applied quantity point while live restore clocks keep moving."""

from datetime import datetime, timedelta, timezone
import json

import pytest
from sqlalchemy import event, select, text, update

from app import console_cost_frames as frames, console_read_models as rm, cost_quantities
from test_console_cost_units import costdb, ready, quantity
from test_console_generation_rebuild import db
from test_console_read_models import engine, obj, settle
from test_console_read_models_postgres import postgres
from test_console_cost_parent_builds import unit

AT = datetime(2026, 12, 3, tzinfo=timezone.utc)
BASIS = 'a'*64


@pytest.fixture
def frame_db(costdb, monkeypatch):
    clock = [AT]
    monkeypatch.setattr(rm, 'now', lambda: clock[0])
    with costdb.begin() as connection:
        obj(connection, size=1024**3)
    ready(costdb)
    return costdb, clock


def begin(db):
    with unit(db) as (connection, current):
        return frames.begin(connection, current, basis=BASIS, reference_at=rm.now())['generation']


def frozen(db, generation, scope='wave', identity=10):
    with db.connect() as connection:
        return frames.read_frozen(connection, rm.state(connection), generation, scope, identity)


def test_restore_start_after_reference_is_frozen_before_the_new_active_clock(frame_db):
    db, clock = frame_db
    generation = begin(db)
    original = quantity(db, 'wave', 10)
    clock[0] = AT+timedelta(seconds=20)
    with db.begin() as connection:
        connection.execute(text("UPDATE objects SET storage_class='GLACIER',state='RESTORED',restored_at=:at WHERE id=1"),
            {'at': AT+timedelta(seconds=10)})
    ready(db)
    assert quantity(db, 'wave', 10)['metrics']['archive_objects'] == 1
    with db.connect() as connection:
        with pytest.raises(rm.ProjectionUnavailable):
            rm.cost_units.quantities(connection, rm.state(connection), 'wave', 10, AT)
    saved = frozen(db, generation)
    assert saved['metrics'] == original['metrics'] and saved['observed_gib_months'] == 0
    assert cost_quantities.micros(saved['reference_at']) == cost_quantities.micros(AT)
    assert frozen(db, generation, 'source', 1)['metrics'] == original['metrics']
    with unit(db) as (connection, current):
        assert frames.freeze(connection, current, generation, [('wave', 10)]) == 0


def test_clock_activation_and_rollback_capture_the_old_class_before_mutation(frame_db):
    db, clock = frame_db
    with db.begin() as connection:
        connection.execute(text("UPDATE objects SET storage_class='GLACIER',restored_at=:at WHERE id=1"),
            {'at': AT+timedelta(seconds=10)})
    ready(db)
    first = begin(db)
    before = quantity(db, 'wave', 10)
    clock[0] = AT+timedelta(seconds=20)
    ready(db)
    assert frozen(db, first)['metrics'] == before['metrics']
    with unit(db) as (connection, current):
        frames.seal(connection, current, first)
    second = begin(db)
    before = quantity(db, 'wave', 10)
    clock[0] = AT
    ready(db)
    assert quantity(db, 'wave', 10)['observed_gib_months'] == 0
    saved = frozen(db, second)
    assert saved['metrics'] == before['metrics']
    assert saved['observed_gib_months'] == before['observed_gib_months']


def test_transfer_delete_and_reparent_keep_empty_sentinels_and_first_before_image(frame_db):
    db, clock = frame_db
    generation = begin(db)
    clock[0] += timedelta(seconds=20)
    with db.begin() as connection:
        connection.execute(text('UPDATE objects SET source_id=2,wave_id=20,size_bytes=17 WHERE id=1'))
    ready(db)
    assert frozen(db, generation)['metrics']['bytes'] == 1024**3
    assert frozen(db, generation, 'source', 2)['metrics'] == {}
    assert frozen(db, generation, 'wave', 20)['metrics'] == {}
    with db.begin() as connection:
        connection.execute(text('DELETE FROM objects WHERE id=1'))
    ready(db)
    assert quantity(db, 'wave', 10)['metrics'] == {}
    assert frozen(db, generation)['metrics']['bytes'] == 1024**3
    assert frozen(db, generation, 'wave', 20)['metrics'] == {}
    with unit(db) as (connection, current):
        frames.seal(connection, current, generation)
    with db.begin() as connection:
        obj(connection, size=3)
    ready(db)
    assert frozen(db, generation)['metrics']['bytes'] == 1024**3


def test_explicit_freeze_is_bounded_idempotent_and_rolls_back_with_its_checkpoint(frame_db):
    db, _ = frame_db
    generation = begin(db)
    with pytest.raises(RuntimeError, match='page failure'):
        with unit(db) as (connection, current):
            assert frames.freeze(connection, current, generation, [('wave', 10), ('source', 1)]) == 2
            raise RuntimeError('page failure')
    with pytest.raises(ValueError, match='not been frozen'):
        frozen(db, generation)
    with unit(db) as (connection, current):
        assert frames.freeze(connection, current, generation, [('wave', 10), ('wave', 10), ('source', 1)]) == 2
        assert frames.freeze(connection, current, generation, [('wave', 10)]) == 0
        with pytest.raises(ValueError, match='bounded'):
            frames.freeze(connection, current, generation, [('wave', True)])
        frames.seal(connection, current, generation)
        with pytest.raises(ValueError, match='capturing'):
            frames.freeze(connection, current, generation, [('wave', 10)])


def test_failed_capture_aborts_only_frame_and_does_not_lose_root_ack_or_rebuild_quantities(frame_db, monkeypatch):
    db, _ = frame_db
    generation = begin(db)
    original = quantity(db)['generation']
    freeze = frames.freeze
    def fail(*args):
        freeze(*args)  # Prove that even already-written before-images roll back.
        raise RuntimeError('private provider/PAR/SQL error must not be retained')
    monkeypatch.setattr(frames, 'freeze', fail)
    with db.begin() as connection:
        connection.execute(text('UPDATE objects SET size_bytes=19 WHERE id=1'))
    ready(db)
    assert quantity(db)['metrics']['bytes'] == 19 and quantity(db)['generation'] == original
    with db.connect() as connection:
        current = rm.state(connection)
        assert not rm.capture_namespace.pending(connection, current['tenant_id'])
        assert current['last_error_code'] is None
        frame = frames.get(connection, current, generation)
        assert frame['state'] == 'ABORTED' and frame['error_code'] == 'RuntimeError'
        assert frames.capturing(connection, current) is None
        assert 'provider' not in str(dict(frame))
        assert connection.execute(select(frames.quantities)).first() is None
    with pytest.raises(ValueError, match='unavailable'):
        frozen(db, generation)


def test_sealed_quantity_read_is_read_only_and_never_queries_live_domain_or_live_cost_tables(frame_db):
    db, _ = frame_db
    generation = begin(db)
    with unit(db) as (connection, current):
        frames.freeze(connection, current, generation, [('wave', 10)])
        frames.seal(connection, current, generation)
    statements = []
    def observe(_c, _cu, sql, *_):
        statements.append(sql.lower())
    event.listen(db, 'before_cursor_execute', observe)
    try:
        with db.begin() as connection:
            if db.dialect.name == 'postgresql':
                connection.execute(text('SET TRANSACTION READ ONLY'))
            else:
                connection.execute(text('PRAGMA query_only=ON'))
            result = frames.read_frozen(connection, rm.state(connection), generation, 'wave', 10)
            assert result['metrics']['bytes'] == 1024**3
    finally:
        event.remove(db, 'before_cursor_execute', observe)
        if db.dialect.name == 'sqlite':
            with db.connect() as connection:
                connection.execute(text('PRAGMA query_only=OFF'))
    assert not any('from objects' in sql or 'from transfer_queue_items' in sql or
        'from console_cost_cells' in sql or 'from console_cost_open_clocks' in sql or
        sql.lstrip().startswith(('insert ', 'update ', 'delete ')) for sql in statements)


def test_quantity_policy_replacement_aborts_capturing_frame_but_preserves_sealed_inputs(frame_db):
    db, _ = frame_db
    sealed = begin(db)
    with unit(db) as (connection, current):
        frames.freeze(connection, current, sealed, [('wave', 10)])
        frames.seal(connection, current, sealed)
    capturing = begin(db)
    with db.begin() as connection:
        connection.execute(text('UPDATE runtime_settings SET multipart_part_size_mib=16'))
    ready(db, 1)
    with db.connect() as connection:
        current = rm.state(connection)
        row = frames.get(connection, current, capturing)
        assert row['state'] == 'ABORTED' and row['error_code'] == 'QuantityGenerationRetired'
        assert frames.capturing(connection, current) is None
    assert frozen(db, sealed)['part_mib'] == 64
    replacement = begin(db)
    with unit(db) as (connection, current):
        frames.freeze(connection, current, replacement, [('wave', 10)])
    assert frozen(db, replacement)['part_mib'] == 16


def test_begin_refuses_incomplete_or_unreconciled_input_and_suspension_preserves_last_sealed_values(frame_db):
    db, clock = frame_db
    generation = begin(db)
    with unit(db) as (connection, current):
        with pytest.raises(ValueError, match='already capturing'):
            frames.begin(connection, current, basis=BASIS, reference_at=AT)
        frames.freeze(connection, current, generation, [('wave', 10)])
        frames.seal(connection, current, generation)
    with db.begin() as connection:
        connection.execute(text("UPDATE objects SET storage_class='GLACIER',restored_at=:at WHERE id=1"),
            {'at': AT+timedelta(seconds=10)})
    ready(db)
    clock[0] += timedelta(seconds=20)
    with unit(db) as (connection, current):
        with pytest.raises(ValueError, match='reconciled'):
            frames.begin(connection, current, basis=BASIS, reference_at=clock[0])
        connection.execute(update(rm.control).where(rm.control.c.id == 1).values(state='SUSPENDED'))
        with pytest.raises(ValueError, match='not writable'):
            frames.begin(connection, current, basis=BASIS, reference_at=clock[0])
    assert frozen(db, generation)['metrics']['bytes'] == 1024**3


@pytest.mark.parametrize('raw', ['null', '{"bytes":true}', '{"bytes":-1}', '{"unexpected":1}', 'x'*16385])
def test_damaged_frozen_coefficients_are_not_returned_as_zero(frame_db, raw):
    db, _ = frame_db
    generation = begin(db)
    with unit(db) as (connection, current):
        frames.freeze(connection, current, generation, [('wave', 10)])
        connection.execute(update(frames.quantities).values(metrics_json=raw))
    with pytest.raises((ValueError, cost_quantities.CostClockPending)):
        frozen(db, generation)


def test_corrupted_clock_bound_and_stale_head_do_not_become_a_plausible_zero(frame_db):
    db, _ = frame_db
    generation = begin(db)
    with unit(db) as (connection, current):
        frames.freeze(connection, current, generation, [('wave', 10)])
        connection.execute(update(frames.quantities).values(latest_active_start_us=cost_quantities.micros(AT)))
        with pytest.raises(ValueError, match='orphan active clock'):
            frames.read_frozen(connection, current, generation, 'wave', 10)
        connection.execute(update(frames.heads).values(capturing_generation=None))
        with pytest.raises(ValueError, match='head changed'):
            frames.seal(connection, current, generation)


def test_private_frame_namespace_and_its_cleanup_cannot_touch_active_copies(frame_db):
    from app import console_generation_context as context, console_generation_cleanup as cleanup
    from app import console_generation_rebuild as rebuild
    from test_console_generation_cutover import validated
    db, _ = frame_db
    generation = begin(db)
    with unit(db) as (connection, current):
        frames.freeze(connection, current, generation, [('wave', 10)])
    job = validated(db)
    with unit(db) as (connection, active), context.candidate():
        current = rm.state(connection)
        assert frames.get(connection, current, generation) is None
        with pytest.raises(ValueError, match='namespace'):
            frames.get(connection, active, generation)
        candidate = frames.begin(connection, current, basis=BASIS, reference_at=rm.now())['generation']
        frames.freeze(connection, current, candidate, [('wave', 10)])
        assert frames.read_frozen(connection, current, candidate, 'wave', 10)['metrics']['bytes'] == 1024**3
    cleanup.cancel(db, job['execution_id'])
    for _ in range(200):
        rm.consume(db, batch_size=2)
        with db.connect() as connection:
            if rebuild.current(connection)['state'] == 'CANCELLED':
                break
    else:
        pytest.fail('Private frame namespace was not collected')
    assert frozen(db, generation)['metrics']['bytes'] == 1024**3
    with db.connect() as connection:
        for table in frames.metadata.sorted_tables:
            assert connection.execute(select(table).where(table.c.tenant_id == job['candidate_tenant'])).first() is None


def test_postgres_frame_capture_seeks_each_small_vector_and_top_one_clock_without_grouping(postgres, monkeypatch):
    from app import console_cost_units as units
    monkeypatch.setattr(rm, 'now', lambda: AT)
    with postgres.begin() as connection:
        connection.execute(text('CREATE TABLE runtime_settings(id INTEGER PRIMARY KEY,cost_estimation_enabled BOOLEAN,multipart_part_size_mib INTEGER)'))
        connection.execute(text('INSERT INTO runtime_settings VALUES(1,true,64)'))
        rm.install(connection, entities=('runtime_settings',))
    rm.start_bootstrap(postgres)
    settle(postgres)
    ready(postgres)
    with postgres.begin() as connection:
        current = rm.state(connection)
        gen = units.head(connection, current['tenant_id'])['active_generation']
        stamp = cost_quantities.micros(AT)
        connection.execute(text('INSERT INTO console_cost_open_clocks(tenant_id,generation,object_id,source_id,wave_id,start_us,active) '
            'SELECT :tenant,:gen,g,1+(g-1)%100,10+(g-1)%100,:stamp-g,true FROM generate_series(1,10000) g'),
            {'tenant': current['tenant_id'], 'gen': gen, 'stamp': stamp})
        rows = []
        for scope in ('source', 'wave'):
            for identity in range(1, 10001):
                metrics = dict(objects=1, bytes=1, oci_write_operations=1)
                if identity <= 100:
                    metrics.update(objects=100, bytes=100, observed_objects=100, in_progress_objects=100,
                        observed_open_bytes=100, observed_open_byte_start_us=100*stamp-100*identity-495000)
                rows.append(dict(tenant_id=current['tenant_id'], generation=gen, scope_type=scope,
                    scope_id=identity if scope == 'source' else identity+9, metrics_json=rm.dumps(metrics)))
        connection.execute(units.cells.insert(), rows)
        connection.execute(text('ANALYZE console_cost_cells'))
        connection.execute(text('ANALYZE console_cost_open_clocks'))
    generation = begin(postgres)
    captured = []
    def record(_c, _cu, sql, parameters, *_):
        if 'frame_scope_ids' in sql:
            captured.append((sql, parameters))
    event.listen(postgres, 'before_cursor_execute', record)
    try:
        with unit(postgres) as (connection, current):
            keys = [('source', identity) for identity in range(1, 101)]+[('wave', identity) for identity in range(10, 110)]
            assert frames.freeze(connection, current, generation, keys) == 200
    finally:
        event.remove(postgres, 'before_cursor_execute', record)
    assert len(captured) == 2
    with postgres.connect() as connection:
        for sql, parameters in captured:
            assert 'group by' not in sql.lower()
            plan = connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+sql, parameters).scalar_one()[0]['Plan']
            def nodes(node):
                return [node]+[child for item in node.get('Plans', []) for child in nodes(item)]
            found = nodes(plan)
            assert not any(node['Node Type'] in {'Seq Scan', 'Sort', 'Aggregate'} for node in found), plan
            indexes = {node.get('Index Name') for node in found}
            assert 'console_cost_cells_pkey' in indexes
            assert indexes & {'ix_console_cost_clocks_source', 'ix_console_cost_clocks_wave'}
            assert plan['Actual Rows'] == 100
            assert all(node.get('Rows Removed by Filter', 0) == 0 for node in found)
