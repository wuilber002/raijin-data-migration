"""Durable preparation and mirroring, not proof of an online cutover yet."""

import json

import pytest
from sqlalchemy import delete, event, func, select, text, update

from app import console_generation_rebuild as rebuild, console_generation_context as context
from app import console_read_models as rm, console_inventory_generations as inventory
from test_console_read_models import engine, obj, settle
from test_console_read_models_postgres import postgres
from test_console_read_models_integration import fixture
from test_console_inventory_generations_postgres import inventory_postgres


@pytest.fixture(params=['engine', 'postgres'])
def db(request):
    result = request.getfixturevalue(request.param)
    rm.start_bootstrap(result)
    settle(result)
    return result


@pytest.fixture(params=['fixture', 'inventory_postgres'])
def retained(request):
    value = request.getfixturevalue(request.param)
    return (value[0], value[3], 3, 2000) if request.param == 'fixture' else (value, 1, 4, 40)


def step(db, limit=2):
    with db.begin() as connection:
        assert rm._lock(connection)
        return rebuild.advance_preparation(connection, rm.state(connection), limit)


def prepare(db, limit=2):
    for _ in range(100):
        with db.connect() as connection:
            if rebuild.current(connection)['state'] == 'BUILDING':
                return dict(rebuild.current(connection))
        assert 0 < step(db, limit) <= limit
    pytest.fail('Preparation did not finish')


def test_internal_request_is_disabled_until_explicit_and_never_scans_original_inventory(db):
    statements = []
    def record(_c, _cu, sql, *_):
        statements.append(sql.lower())
    with db.connect() as connection:
        assert rebuild.current(connection) is None
    event.listen(db, 'before_cursor_execute', record)
    try:
        requested = rebuild.request(db)
    finally:
        event.remove(db, 'before_cursor_execute', record)
    assert requested['state'] == 'COHORT'
    assert not any(' from objects' in sql or ' from transfer_queue_items' in sql for sql in statements)
    with db.connect() as connection:
        active = rm.state(connection)
        assert active['tenant_id'] == requested['active_tenant']
        with context.candidate():
            private = rm.state(connection)
            assert private['tenant_id'] == requested['candidate_tenant']
            assert private['capture_tenant_id'] == active['capture_tenant_id']
            assert not private['baseline_complete']
    with pytest.raises(rm.ProjectionUnavailable, match='Já existe'):
        rebuild.request(db)


def test_committed_input_is_mirrored_before_active_ack_and_only_once(db):
    requested = rebuild.request(db)
    with db.begin() as connection:
        obj(connection)
    rm.consume(db)
    with db.connect() as connection:
        canonical = rm.state(connection)['capture_tenant_id']
        assert connection.execute(select(rm.changes).where(rm.changes.c.tenant_id == canonical,
            rm.changes.c.entity_type == 'objects')).first() is None
        values = list(connection.execute(select(rm.changes).where(
            rm.changes.c.tenant_id == requested['candidate_tenant'], rm.changes.c.entity_type == 'objects')).mappings())
        assert len(values) == 1 and values[0]['entity_id'] == 1
    with db.begin() as connection:
        connection.execute(text('UPDATE objects SET size_bytes=2000 WHERE id=1'))
    rm.consume(db)
    with db.connect() as connection:
        assert len(list(connection.execute(select(rm.changes).where(
            rm.changes.c.tenant_id == requested['candidate_tenant'], rm.changes.c.entity_type == 'objects')))) == 1


def test_mirror_failure_rolls_back_both_namespaces_and_active_application(db, monkeypatch):
    requested = rebuild.request(db)
    with db.begin() as connection:
        obj(connection)
    original = rebuild.mirror
    def fail(*args, **kwargs):
        original(*args, **kwargs)
        raise RuntimeError('mirror transaction fault')
    with monkeypatch.context() as patch:
        patch.setattr(rebuild, 'mirror', fail)
        with pytest.raises(RuntimeError, match='mirror transaction'):
            rm.consume(db)
    with db.connect() as connection:
        assert connection.execute(select(rm.changes).where(
            rm.changes.c.tenant_id == requested['active_tenant'])).first() is not None
        assert connection.execute(select(rm.changes).where(
            rm.changes.c.tenant_id == requested['candidate_tenant'])).first() is None
        assert connection.execute(select(rm.ledger).where(rm.ledger.c.entity_type == 'objects')).first() is None
    rm.consume(db)
    with db.connect() as connection:
        assert connection.execute(select(rm.changes).where(
            rm.changes.c.tenant_id == requested['candidate_tenant'])).first() is not None


def test_only_applied_selected_inputs_are_mirrored_and_candidate_cannot_mirror(db):
    rebuild.request(db)
    with db.begin() as connection:
        obj(connection)
        obj(connection, identity=2)
        active = rm.state(connection)
        selected = list(connection.execute(select(rm.changes)).mappings())
        assert rebuild.mirror(connection, active, selected, [('objects', 1)]) == 1
        with context.candidate():
            assert rebuild.mirror(connection, active, selected, [('objects', 2)]) == 0
        requested = rebuild.current(connection)
        assert list(connection.scalars(select(rm.changes.c.entity_id).where(
            rm.changes.c.tenant_id == requested['candidate_tenant']))) == [1]


def test_retained_last_complete_survives_raw_deletion_and_corrupt_cached_total(retained):
    db, source, objects, size = retained
    with db.begin() as connection:
        connection.execute(text("UPDATE sources SET status='DISCOVERING',discovery_completed_at=NULL WHERE id=:id"), {'id': source})
        connection.execute(text('DELETE FROM objects WHERE source_id=:id'), {'id': source})
    settle(db)
    with db.connect() as connection:
        original = inventory.published(connection, rm.state(connection)['tenant_id'], source)
        assert original['totals']['objects'] == objects
    requested = rebuild.request(db)
    with db.begin() as connection:
        connection.execute(update(inventory.generations).where(inventory.generations.c.tenant_id == requested['active_tenant'])
            .values(summary_json='{"totals":{"objects":999999,"bytes":888888}}'))
    prepare(db, limit=1)
    with db.connect() as connection:
        copied = inventory.published(connection, requested['candidate_tenant'], source)
        assert copied['totals']['objects'] == objects and copied['totals']['bytes'] == size
        assert copied['inventory_generation'] != original['inventory_generation']
        assert copied['completion_token'] == original['completion_token']
        assert connection.scalar(select(func.count()).select_from(inventory.live).where(
            inventory.live.c.tenant_id == requested['candidate_tenant'])) == 0


def test_root_gc_cannot_delete_members_ahead_of_pin_or_while_pinned(retained):
    db, source, objects, _size = retained
    requested = rebuild.request(db)
    with db.begin() as connection:
        original = inventory.published(connection, requested['active_tenant'], source)['inventory_generation']
        # A legitimately retired, unrelated generation tests the initial global
        # hold. The real last-complete is pinned separately in the next phase.
        extra = dict(connection.execute(select(inventory.generations).where(
            inventory.generations.c.generation == original)).mappings().one())
        extra.update(generation='a'*32, state='RETIRED')
        connection.execute(inventory.generations.insert().values(**extra))
        assert inventory.collect(connection, requested['active_tenant'], 10) == 0
    assert step(db) > 0  # COHORT -> PINNING
    with db.begin() as connection:
        assert inventory.collect(connection, requested['active_tenant'], 10) == 0
    assert step(db) > 0  # PINNING -> COPYING for one source.
    with db.begin() as connection:
        connection.execute(update(inventory.generations).where(inventory.generations.c.generation == original)
            .values(state='RETIRED'))
        assert inventory.collect(connection, requested['active_tenant'], 10) == 1  # Unrelated empty generation.
        assert inventory.collect(connection, requested['active_tenant'], 10) == 0  # Pinned generation.
        assert connection.scalar(select(func.count()).select_from(inventory.members).where(
            inventory.members.c.tenant_id == requested['active_tenant'], inventory.members.c.generation == original)) == objects
    prepare(db, limit=1)
    with db.connect() as connection:
        assert inventory.published(connection, requested['candidate_tenant'], source)['totals']['objects'] == objects


def test_member_copy_rollback_and_resume_do_not_double_count(retained, monkeypatch):
    db, source, objects, size = retained
    requested = rebuild.request(db)
    step(db)
    step(db)
    original = inventory._replace_members
    def fail(*args, **kwargs):
        original(*args, **kwargs)
        raise RuntimeError('copy fault after member write')
    with monkeypatch.context() as patch:
        patch.setattr(inventory, '_replace_members', fail)
        assert step(db, 1) == 1
    with db.begin() as connection:
        assert connection.scalar(select(func.count()).select_from(inventory.members).where(
            inventory.members.c.tenant_id == requested['candidate_tenant'])) == 0
        assert connection.scalar(select(rebuild.pins.c.cursor_id)) == 0
        assert rebuild.current(connection)['error_code'] == 'RuntimeError'
        connection.execute(update(rebuild.jobs).values(candidate_retry_at=None))
    prepare(db, limit=1)
    with db.connect() as connection:
        summary = inventory.published(connection, requested['candidate_tenant'], source)
        assert summary['totals']['objects'] == objects and summary['totals']['bytes'] == size


def test_preparation_uses_the_existing_unit_budget_and_never_scans_raw_data(retained):
    db, _source, objects, _size = retained
    rebuild.request(db)
    for _ in range(objects+10):
        result = rm.consume(db, batch_size=1)
        assert result['processed']+result.get('inventory_processed', 0) <= 1
        with db.connect() as connection:
            if rebuild.current(connection)['state'] == 'BUILDING':
                break
    else:
        pytest.fail('One-entity budget never finished retained membership copy')


def test_private_context_cannot_request_or_advance_shared_preparation(db):
    with context.candidate(), pytest.raises(ValueError, match='active projection context'):
        rebuild.request(db)
    rebuild.request(db)
    with db.begin() as connection, context.candidate(), pytest.raises(ValueError, match='active projection context'):
        rebuild.advance_preparation(connection, {}, 1)


def test_scheduler_builds_candidate_with_the_shared_budget_without_public_cutover(db):
    requested = rebuild.request(db)
    prepare(db)
    with db.begin() as connection:
        obj(connection, identity=7, size=707)
    for _ in range(100):
        result = rm.consume(db, batch_size=8)
        assert result['processed']+result.get('inventory_processed', 0)+result.get('rebuild_failed_attempt_budget', 0) <= 8
        with db.connect() as connection:
            assert rm.state(connection)['tenant_id'] == requested['active_tenant']
            with context.candidate():
                private = rm.state(connection)
                queued = connection.execute(select(rm.changes).where(rm.changes.c.tenant_id == private['tenant_id'])).first()
                if private['baseline_complete'] and not queued and not inventory.pending(connection, private['tenant_id']):
                    snapshot = rm.read_snapshot(connection, 'source', 1)
                    if snapshot['payload']:
                        assert snapshot['payload']['totals']['bytes'] == 707
                        break
    else:
        pytest.fail('Scheduled candidate did not catch up')


def test_candidate_failure_keeps_active_commit_and_records_only_sanitized_diagnostic(db, monkeypatch):
    requested = rebuild.request(db)
    prepare(db)
    with db.begin() as connection:
        obj(connection)
    original = rm._payloads
    def fail(connection, work):
        if context.slot() == 2:
            raise RuntimeError('secret SQL or object key must not persist')
        return original(connection, work)
    with monkeypatch.context() as patch:
        # This test injects a candidate fault, not a wall-clock overrun. Under
        # a loaded full suite the active lane may legitimately use the whole
        # two-second unit, leaving no candidate attempt to fail that turn.
        patch.setattr(rm.time, 'monotonic', lambda: 0.0)
        patch.setattr(rm, '_payloads', fail)
        result = rm.consume(db, batch_size=8)
    assert result['rebuild_failed_attempt_budget'] > 0
    assert result['processed']+result.get('inventory_processed', 0)+result['rebuild_failed_attempt_budget'] <= 8
    with db.connect() as connection:
        assert rm.read_snapshot(connection, 'source', 1)['payload']['totals']['objects'] == 1
        root = rm.state(connection)
        assert root['last_error_code'] is None
        assert connection.execute(select(rm.changes).where(rm.changes.c.tenant_id == root['capture_tenant_id'])).first() is None
        assert connection.execute(select(rm.changes).where(rm.changes.c.tenant_id == requested['candidate_tenant'])).first() is not None
        job = rebuild.current(connection)
        assert job['error_code'] == 'RuntimeError' and job['candidate_retry_at'] is not None
        assert 'secret' not in str(dict(job))
    # A backed-off candidate must not prevent subsequent active changes.
    with db.begin() as connection:
        obj(connection, identity=2)
    result = rm.consume(db, batch_size=8)
    assert not result.get('rebuild_lanes')
    with db.connect() as connection:
        assert rm.read_snapshot(connection, 'source', 1)['payload']['totals']['objects'] == 2


def test_exhausted_active_deadline_defers_candidate_without_fabricating_failure(db, monkeypatch):
    requested = rebuild.request(db)
    prepare(db)
    with db.begin() as connection:
        obj(connection)
    clock, exhausted, attempted = [0.0], [False], []
    original = rm._payloads
    def payloads(connection, work):
        attempted.append(context.slot())
        result = original(connection, work)
        if context.slot() == 1 and not exhausted[0]:
            clock[0], exhausted[0] = 3.0, True
        return result
    with monkeypatch.context() as patch:
        patch.setattr(rm.time, 'monotonic', lambda: clock[0])
        patch.setattr(rm, '_payloads', payloads)
        result = rm.consume(db, batch_size=8, budget_seconds=2)
        assert attempted == [1]
        assert result['rebuild_failed_attempt_budget'] == 0
        assert set(result['rebuild_lanes']) == {'active'}
        with db.connect() as connection:
            assert rm.read_snapshot(connection, 'source', 1)['payload']['totals']['objects'] == 1
            assert rebuild.current(connection)['error_code'] is None
            assert connection.execute(select(rm.changes).where(
                rm.changes.c.tenant_id == requested['candidate_tenant'])).first() is not None
        clock[0] = 0.0
        rm.consume(db, batch_size=8, budget_seconds=2)
        assert 2 in attempted


def test_one_entity_scheduler_gives_both_lanes_a_turn(db):
    requested = rebuild.request(db)
    prepare(db)
    with db.begin() as connection:
        obj(connection)
        connection.execute(update(rebuild.jobs).values(scheduling_turn=3))
    result = rm.consume(db, batch_size=1)
    assert set(result['rebuild_lanes']) == {'candidate'}
    with db.connect() as connection:
        assert connection.execute(select(rm.changes).where(rm.changes.c.tenant_id == requested['active_tenant'])).first()
    result = rm.consume(db, batch_size=1)
    assert set(result['rebuild_lanes']) == {'active'}
    with db.connect() as connection:
        assert connection.execute(select(rm.ledger).where(rm.ledger.c.tenant_id == requested['active_tenant'],
            rm.ledger.c.entity_type == 'objects')).first()


def test_scope_changes_and_source_rebuild_do_not_cross_global_replacement(retained):
    db, source, _objects, _size = retained
    rebuild.request(db)
    with pytest.raises(rm.ProjectionUnavailable, match='Reconstrução integral'):
        rm.expand_bootstrap(db)
    with pytest.raises(rm.ProjectionUnavailable, match='Reconstrução integral'):
        inventory.configure_rebuild(db, source)


def test_maintenance_freezes_both_lanes_and_the_preparation_checkpoint(db):
    from app import maintenance
    rebuild.request(db)
    prepare(db)
    with db.begin() as connection:
        # Minimal projection fixtures deliberately omit operational policy.
        connection.execute(text('CREATE TABLE runtime_settings (id INTEGER PRIMARY KEY, '
            'continuous_transfer_drain_requested BOOLEAN, deep_audit_queue_paused BOOLEAN)'))
        connection.execute(text('INSERT INTO runtime_settings VALUES(1,false,false)'))
    maintenance.enter(db, actor='test', reason='rebuild maintenance barrier')
    with db.connect() as connection:
        before = dict(rebuild.current(connection))
        controls = list(connection.execute(select(rm.control)))
    assert rm.consume(db)['state'] == 'PAUSED'
    with db.connect() as connection:
        assert dict(rebuild.current(connection)) == before
        assert list(connection.execute(select(rm.control))) == controls


def test_incompatible_candidate_cannot_block_active_processing(db):
    rebuild.request(db)
    prepare(db)
    with db.begin() as connection:
        connection.execute(update(rebuild.jobs).values(schema_revision=0))
        obj(connection)
    rm.consume(db)
    with db.connect() as connection:
        assert rm.read_snapshot(connection, 'source', 1)['payload']['totals']['objects'] == 1
        row = rebuild.current(connection)
        assert row['state'] == 'FAILED' and row['error_code'] == 'REBUILD_INPUT_SCHEMA_CHANGED'


def test_preparation_cannot_starve_behind_active_backlog_with_one_entity_budget(db):
    requested = rebuild.request(db)
    with db.begin() as connection:
        for identity in range(1, 20):
            obj(connection, identity=identity)
        connection.execute(update(rebuild.jobs).values(scheduling_turn=3))
    result = rm.consume(db, batch_size=1)
    assert result['rebuild_prepared_first'] == 1 and result['processed'] == 0
    assert result['inventory_processed'] == 1
    with db.connect() as connection:
        assert rebuild.current(connection)['state'] == 'PINNING'
        assert connection.scalar(select(func.count()).select_from(rm.changes).where(
            rm.changes.c.tenant_id == requested['active_tenant'])) == 19
    assert rm.consume(db, batch_size=1)['processed'] == 1


def test_late_commit_below_candidate_cursor_is_mirrored_after_active_ack(postgres):
    rm.start_bootstrap(postgres)
    settle(postgres)
    rebuild.request(postgres)
    prepare(postgres)
    delayed = postgres.connect()
    transaction = delayed.begin()
    def wait_for_count(expected):
        for _ in range(100):
            rm.consume(postgres, batch_size=16)
            with postgres.connect() as connection, context.candidate():
                value = rm.read_snapshot(connection, 'source', 1)
                if rm.state(connection)['baseline_complete'] and value['payload'] and value['payload']['totals'].get('objects') == expected:
                    return
        pytest.fail('Candidate did not apply the expected committed identities')
    try:
        obj(delayed, identity=1)
        with postgres.begin() as connection:
            obj(connection, identity=2)
        wait_for_count(1)
        transaction.commit()
    finally:
        if transaction.is_active:
            transaction.rollback()
        delayed.close()
    wait_for_count(2)


def test_preparation_failure_does_not_rollback_active_application(retained, monkeypatch):
    db, source_id, _objects, size = retained
    rebuild.request(db)
    step(db)
    step(db)
    with db.begin() as connection:
        connection.execute(text('UPDATE objects SET size_bytes=size_bytes+1 WHERE id=(SELECT min(id) FROM objects)'))
    def fail(*_args):
        raise RuntimeError('private preparation SQL must not persist')
    with monkeypatch.context() as patch:
        patch.setattr(rebuild, '_copy', fail)
        rm.consume(db, batch_size=8)
    with db.connect() as connection:
        source = rm.read_snapshot(connection, 'source', source_id)
        assert source['payload']['totals']['bytes'] == size+1
        assert rm.state(connection)['last_error_code'] is None
        job = rebuild.current(connection)
        assert job['error_code'] == 'RuntimeError' and job['candidate_retry_at']
        assert 'private preparation SQL' not in str(dict(job))


@pytest.mark.parametrize('phase', ['COPYING', 'BUILDING'])
def test_postgres_sql_failure_rolls_back_savepoint_not_active_commit(postgres, monkeypatch, phase):
    rm.start_bootstrap(postgres)
    settle(postgres)
    rebuild.request(postgres)
    if phase == 'BUILDING':
        prepare(postgres)
    else:
        step(postgres)
        step(postgres)
    with postgres.begin() as connection:
        obj(connection)
    original = rm._payloads
    def broken_input(connection, work):
        if context.slot() == 2:
            connection.execute(text('SELECT 1/0'))
        return original(connection, work)
    def broken_copy(connection, *_args):
        connection.execute(text('SELECT 1/0'))
    with monkeypatch.context() as patch:
        if phase == 'BUILDING':
            patch.setattr(rm, '_payloads', broken_input)
        else:
            patch.setattr(rebuild, '_copy', broken_copy)
        rm.consume(postgres, batch_size=8)
    with postgres.connect() as connection:
        assert rm.read_snapshot(connection, 'source', 1)['payload']['totals']['objects'] == 1
        assert rm.state(connection)['last_error_code'] is None
        assert rebuild.current(connection)['error_code'] == 'DataError'
