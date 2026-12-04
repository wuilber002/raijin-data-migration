"""Exact report generation, replay and compensation in the existing Root lane."""

import json

import pytest
from sqlalchemy import case, delete, event, func, select, update
from sqlalchemy.orm import Session

from app import main, maintenance, console_read_models as rm, console_report_vectors as vectors
from app import console_report_quantities as kernel
from test_console_cost_adapter import cost_model, AT
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_read_models import settle


@pytest.fixture
def model(cost_model):
    with cost_model.begin() as connection:
        connection.execute(update(main.RuntimeSettings).where(main.RuntimeSettings.id == 1).values(cost_estimation_enabled=False))
    settle(cost_model)
    return cost_model


def finish(engine, limit=10):
    for _ in range(500):
        value = rm.consume(engine, batch_size=limit)
        assert value['processed']+value.get('inventory_processed', 0) <= limit
        with engine.connect() as connection:
            current = rm.state(connection)
            if not vectors.pending(connection, current, AT) and not vectors.work_pending(connection, current, AT):
                return dict(vectors.head(connection, current['tenant_id']))
    pytest.fail('Report vector generation did not finish')


def read(engine, scope='source', identity=1):
    with engine.connect() as connection:
        return vectors.read(connection, rm.state(connection), scope, identity)


def reference(engine, scope='source', identity=1):
    with Session(engine) as session:
        table = main.ObjectRecord
        row = session.execute(select(func.count(table.id), func.coalesce(func.sum(table.size_bytes), 0),
            func.coalesce(func.sum(case((main.archive_object_filter(), 1), else_=0)), 0),
            func.coalesce(func.sum(case((main.archive_object_filter(), table.size_bytes), else_=0)), 0),
            func.coalesce(func.sum(case((table.integrity_verified_at.is_not(None), 1), else_=0)), 0),
            func.coalesce(func.sum(case((table.integrity_error.is_not(None), 1), else_=0)), 0))
            .where((table.source_id if scope == 'source' else table.wave_id) == identity)).one()
        return dict(zip(kernel.METRICS, row))


def unit(engine, limit=10):
    with engine.begin() as connection:
        assert rm._lock(connection)
        return vectors.guarded_advance(connection, rm.state(connection), AT, limit)


def test_disabled_costs_do_not_disable_explicit_paged_report_vectors(model):
    vectors.configure_producer(model, enabled=True)
    assert unit(model, 1) == 1
    with pytest.raises(rm.ProjectionUnavailable):
        read(model)
    finish(model, 1)
    assert read(model)['values'] == reference(model)
    for wave in (1, 2, 3):
        assert read(model, 'wave', wave)['values'] == reference(model, 'wave', wave)
    assert read(model, 'wave', 3)['values'] == kernel.empty()
    with model.connect() as connection:
        assert connection.scalar(select(main.RuntimeSettings.cost_estimation_enabled).where(main.RuntimeSettings.id == 1)) is False


def test_original_unknown_hint_queues_bounded_replay_and_does_not_cross_hole(model):
    with model.begin() as connection:
        tenant = rm.state(connection)['tenant_id']
        for identity in (2, 4):
            raw = connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id == tenant,
                rm.ledger.c.entity_type == 'objects', rm.ledger.c.entity_id == identity))
            payload = json.loads(raw); payload.pop('report_v'); payload.pop('report_error', None)
            connection.execute(update(rm.ledger).where(rm.ledger.c.tenant_id == tenant,
                rm.ledger.c.entity_type == 'objects', rm.ledger.c.entity_id == identity).values(payload_json=rm.dumps(payload)))
    vectors.configure_producer(model, enabled=True)
    assert unit(model) == 1
    assert unit(model, 8) == 8
    with model.connect() as connection:
        head = vectors.head(connection, tenant)
        assert head['error_code'] == 'ReportInputPending'
        gen = vectors._generation(connection, tenant, head['building_generation'])
        assert gen['cursor_id'] == 1
        assert list(connection.scalars(select(vectors.members.c.object_id).where(
            vectors.members.c.tenant_id == tenant, vectors.members.c.generation == gen['generation']))) == [1]
        queued = set(connection.scalars(select(rm.changes.c.entity_id).where(rm.changes.c.tenant_id == tenant,
            rm.changes.c.entity_type == 'objects')))
        assert queued == {2, 4}
    finish(model, 1)
    assert read(model)['values'] == reference(model)


def test_active_vectors_compensate_delete_insert_size_and_wave_membership(model):
    vectors.configure_producer(model, enabled=True); finish(model)
    with Session(model) as session:
        obj = session.get(main.ObjectRecord, 1)
        obj.wave_id, obj.size_bytes, obj.integrity_error, obj.integrity_verified_at = 2, 50, '', AT
        session.delete(session.get(main.ObjectRecord, 6))
        session.add(main.ObjectRecord(id=100, source_id=1, wave_id=2, object_key='late-zero', size_bytes=0,
            storage_class='GLACIER', integrity_verified_at=AT, integrity_error='retained', state='DISCOVERED'))
        session.commit()
    settle(model); finish(model)
    assert read(model)['values'] == reference(model)
    assert read(model, 'wave', 1)['values'] == reference(model, 'wave', 1)
    assert read(model, 'wave', 2)['values'] == reference(model, 'wave', 2)


def test_building_generation_compensates_only_accounted_prefix(model):
    vectors.configure_producer(model, enabled=True)
    unit(model); unit(model, 3)
    with model.begin() as connection:
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1).values(size_bytes=2**40))
        connection.execute(delete(main.ObjectRecord).where(main.ObjectRecord.id == 2))
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 8).values(integrity_error='later in cursor'))
    finish(model, 1)
    assert read(model)['values'] == reference(model)


def test_disabling_then_reenabling_rebuilds_after_unobserved_changes(model):
    vectors.configure_producer(model, enabled=True); finish(model)
    original = read(model)['generation']
    vectors.configure_producer(model, enabled=False)
    with model.begin() as connection:
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1).values(integrity_error='offline mutation'))
    settle(model)
    with pytest.raises(rm.ProjectionUnavailable):
        read(model)
    vectors.configure_producer(model, enabled=True); finish(model, 1)
    assert read(model)['generation'] != original
    assert read(model)['values'] == reference(model)


def test_readonly_totals_never_load_original_inventory_or_write(model):
    vectors.configure_producer(model, enabled=True); finish(model)
    statements = []
    def capture(_c, _cu, sql, *_):
        statements.append(sql.lower())
    with model.connect() as connection:
        transaction = connection.begin()
        if connection.dialect.name == 'postgresql':
            connection.exec_driver_sql('SET TRANSACTION READ ONLY')
        event.listen(connection, 'before_cursor_execute', capture)
        try:
            current = rm.state(connection)
            assert vectors.read(connection, current, 'source', 1)['values']['objects'] == 8
            with pytest.raises(ValueError, match='namespace'):
                vectors.read(connection, dict(current, tenant_id='foreign'), 'source', 1)
        finally:
            event.remove(connection, 'before_cursor_execute', capture)
            transaction.rollback()
    assert all(sql.lstrip().startswith('select ') for sql in statements)
    assert not any('from objects' in sql or 'join objects' in sql or 'count(' in sql or 'sum(' in sql for sql in statements)


def test_maintenance_holds_generation_and_manual_exit_resumes_cursor(model):
    vectors.configure_producer(model, enabled=True); unit(model); unit(model, 2)
    with model.connect() as connection:
        before = vectors.diagnostics(connection, rm.state(connection))
    maintenance.enter(model, actor='test', reason='Report vector checkpoint')
    assert rm.consume(model)['state'] == 'PAUSED'
    with model.connect() as connection:
        assert vectors.diagnostics(connection, rm.state(connection)) == before
    with model.begin() as connection:
        connection.execute(update(maintenance.control).where(maintenance.control.c.id == 1).values(active=False))
    finish(model)
    assert read(model)['values'] == reference(model)


def test_late_insert_below_builder_cursor_is_not_lost_or_double_counted(model):
    with model.begin() as connection:
        connection.execute(delete(main.ObjectRecord).where(main.ObjectRecord.id == 2))
    settle(model)
    vectors.configure_producer(model, enabled=True); unit(model); unit(model, 3)
    with Session(model) as session:
        session.add(main.ObjectRecord(id=2, source_id=1, wave_id=1, object_key='late-low-id',
            size_bytes=17, storage_class='STANDARD', integrity_error=''))
        session.commit()
    finish(model, 1)
    assert read(model)['values'] == reference(model)
    with model.connect() as connection:
        assert connection.execute(select(vectors.members.c.object_id).where(
            vectors.members.c.generation == read(model)['generation'], vectors.members.c.object_id == 2,
            vectors.members.c.wave_id == 1)).first()


def test_policy_change_keeps_frozen_old_semantics_until_atomic_new_generation(model, monkeypatch):
    vectors.configure_producer(model, enabled=True); finish(model)
    original = read(model)['generation']
    monkeypatch.setattr(main, 'ARCHIVE_STORAGE_CLASSES', {*main.ARCHIVE_STORAGE_CLASSES, 'GLACIER_IR'})
    with pytest.raises(rm.ProjectionUnavailable):
        read(model)
    with model.begin() as connection:
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1).values(storage_class='GLACIER_IR'))
    rm.consume(model, batch_size=10)
    with model.connect() as connection:
        current = rm.state(connection)
        old = vectors._generation(connection, current['tenant_id'], original)
        assert 'GLACIER_IR' not in json.loads(old['policy_json'])['archive_classes']
    finish(model, 1)
    assert read(model)['generation'] != original
    assert read(model)['values'] == reference(model)


def test_new_kernel_version_replays_old_hints_without_deadlocking_one_unit_budget(model, monkeypatch):
    vectors.configure_producer(model, enabled=True); finish(model)
    original = read(model)['generation']
    monkeypatch.setattr(kernel, 'VERSION', kernel.VERSION+1)
    finish(model, 1)
    assert read(model)['generation'] != original
    assert read(model)['values'] == reference(model)


def test_private_sql_failure_does_not_rollback_root_ack_and_rebuild_recovers(model, monkeypatch):
    vectors.configure_producer(model, enabled=True); finish(model)
    original_flush = vectors._flush
    def fail(connection, *_args, **_kwargs):
        if connection.dialect.name == 'postgresql':
            connection.exec_driver_sql('SELECT nonexistent_report_vector_column FROM console_report_vector_heads')
        raise RuntimeError('isolated report vector failure')
    monkeypatch.setattr(vectors, '_flush', fail)
    with model.begin() as connection:
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1).values(size_bytes=22))
    rm.consume(model, batch_size=10)
    with model.connect() as connection:
        current = rm.state(connection)
        packet = json.loads(connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id == current['tenant_id'],
            rm.ledger.c.entity_type == 'objects', rm.ledger.c.entity_id == 1)))
        assert packet['b'] == 22 and current['consecutive_failures'] == 0
        assert not connection.execute(select(rm.changes.c.entity_id).where(rm.changes.c.entity_type == 'objects',
            rm.changes.c.entity_id == 1)).first()
        assert vectors.head(connection, current['tenant_id'])['error_code'] in {'RuntimeError', 'ProgrammingError'}
    with pytest.raises(rm.ProjectionUnavailable):
        read(model)
    monkeypatch.setattr(vectors, '_flush', original_flush)
    vectors.configure_producer(model, enabled=True); finish(model, 1)
    assert read(model)['values'] == reference(model)


def test_collector_failure_does_not_invalidate_healthy_active_generation(model, monkeypatch):
    vectors.configure_producer(model, enabled=True); finish(model)
    original = read(model)['generation']
    vectors.configure_producer(model, enabled=True, rebuild=True)
    for _ in range(30):
        unit(model, 2)
        with model.connect() as connection:
            row = vectors.head(connection, rm.state(connection)['tenant_id'])
            if row['active_generation'] != original:
                break
    else:
        pytest.fail('Replacement did not publish')
    def fail(*_args, **_kwargs):
        raise RuntimeError('isolated collector failure')
    monkeypatch.setattr(vectors, '_collect', fail)
    assert unit(model, 1) == 1
    assert read(model)['values'] == reference(model)
    with model.connect() as connection:
        row = vectors.head(connection, rm.state(connection)['tenant_id'])
        assert row['gc_error_code'] == 'RuntimeError' and row['error_code'] is None


def test_deadline_commits_only_processed_prefix_and_repeated_enable_keeps_cursor(model):
    vectors.configure_producer(model, enabled=True); unit(model)
    with model.begin() as connection:
        assert rm._lock(connection)
        current = rm.state(connection)
        assert vectors.guarded_advance(connection, current, AT, 8, deadline=0) == 1
        row = vectors.head(connection, current['tenant_id'])
        before = vectors._generation(connection, current['tenant_id'], row['building_generation'])
    vectors.configure_producer(model, enabled=True)
    with model.connect() as connection:
        row = vectors.head(connection, rm.state(connection)['tenant_id'])
        assert row['building_generation'] == before['generation']
        assert vectors._generation(connection, row['tenant_id'], row['building_generation'])['cursor_id'] == 1
    finish(model, 1)
    assert read(model)['values'] == reference(model)


def test_one_unit_generation_cannot_starve_under_continuous_object_traffic(model):
    vectors.configure_producer(model, enabled=True)
    for number in range(160):
        with model.begin() as connection:
            connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 8)
                .values(transfer_progress_bytes=number+1))
        value = rm.consume(model, batch_size=1)
        assert value['processed']+value.get('inventory_processed', 0) <= 1
        with model.connect() as connection:
            current = rm.state(connection)
            if not vectors.pending(connection, current, AT):
                break
    else:
        pytest.fail('Continuous producer traffic starved report vector generation')
    assert read(model)['values'] == reference(model)


def test_rebuild_does_not_implicitly_enable_a_disabled_producer(model):
    with pytest.raises(rm.ProjectionUnavailable, match='Habilite explicitamente'):
        vectors.configure_producer(model, enabled=True, rebuild=True)
    with model.connect() as connection:
        assert vectors.head(connection, rm.state(connection)['tenant_id']) is None
    vectors.configure_producer(model, enabled=False)
    with pytest.raises(rm.ProjectionUnavailable, match='Habilite explicitamente'):
        vectors.configure_producer(model, enabled=True, rebuild=True)
    with model.connect() as connection:
        row = vectors.head(connection, rm.state(connection)['tenant_id'])
        assert not row['enabled'] and row['active_generation'] is None and row['building_generation'] is None


def test_global_rebuild_clones_only_intent_and_candidate_cleanup_preserves_active_vectors(model):
    from app import console_generation_context as context, console_generation_cleanup as cleanup
    vectors.configure_producer(model, enabled=True); finish(model)
    original = read(model)
    requested = rm.generation_rebuild.request(model)
    with model.connect() as connection:
        job = rm.generation_rebuild.current(connection)
        candidate = job['candidate_tenant']
        row = vectors.head(connection, candidate)
        assert row['enabled'] and row['active_generation'] is None and row['building_generation'] is None
        assert not connection.execute(select(vectors.cells.c.scope_id).where(vectors.cells.c.tenant_id == candidate)).first()
    with pytest.raises(rm.ProjectionUnavailable, match='Reconstrução integral'):
        vectors.configure_producer(model, enabled=False)
    for _ in range(300):
        result = rm.consume(model, batch_size=30)
        assert result['processed']+result.get('inventory_processed', 0)+result.get('rebuild_failed_attempt_budget', 0) <= 30
        with model.connect() as connection, context.candidate():
            current = rm.state(connection)
            if current['baseline_complete'] and not vectors.pending(connection, current, AT):
                assert vectors.read(connection, current, 'source', 1)['values'] == original['values']
                break
    else:
        pytest.fail('Candidate did not construct independent vectors')
    cleanup.cancel(model, requested['execution_id'])
    for _ in range(400):
        rm.consume(model, batch_size=30)
        with model.connect() as connection:
            if rm.generation_rebuild.current(connection)['state'] == 'CANCELLED':
                assert not connection.execute(select(vectors.heads.c.tenant_id).where(vectors.heads.c.tenant_id == candidate)).first()
                assert not connection.execute(select(vectors.generations.c.generation).where(vectors.generations.c.tenant_id == candidate)).first()
                assert not connection.execute(select(vectors.cells.c.scope_id).where(vectors.cells.c.tenant_id == candidate)).first()
                break
    else:
        pytest.fail('Candidate cleanup did not complete')
    assert read(model)['generation'] == original['generation']
    assert read(model)['values'] == original['values']


def test_exhausting_report_deadline_does_not_start_other_background_work(model, monkeypatch):
    vectors.configure_producer(model, enabled=True)
    with model.begin() as connection:
        current = rm.state(connection)
        connection.execute(update(rm.control).where(rm.control.c.id == 1)
            .values(version=current['version']+(2-current['version']) % 4))
    clock = [100.0]
    monkeypatch.setattr(rm.time, 'monotonic', lambda: clock[0])
    def consume_deadline(*_args, **_kwargs):
        clock[0] += 10
        return 1
    monkeypatch.setattr(vectors, 'guarded_advance', consume_deadline)
    monkeypatch.setattr(rm.transfer_evidence, 'advance', lambda *_a, **_k: pytest.fail('Background work ran after report deadline'))
    result = rm.consume(model, batch_size=4, budget_seconds=.1)
    assert result['report_vector_processed'] == 1 and result['processed']+result['inventory_processed'] <= 4
