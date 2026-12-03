"""Private Batch recovery is admitted, charged and committed by the real Root."""

import time
from uuid import uuid4

import pytest
from sqlalchemy import delete, event, func, insert, select, text, update

from app import main, maintenance
from app import console_batch_driver as driver, console_batch_recovery as recovery
from app import console_batch_capture as capture, console_batch_reasons as reasons
from app import console_read_models as rm, console_generation_context as context
from app import console_generation_rebuild as rebuild, console_generation_validation as validation
from test_console_batch_capture import packet
from test_console_batch_recovery import model
from test_console_batch_results import counter_values
from test_restored_transfer_priority import session


@pytest.fixture(autouse=True)
def isolated_database_advisory_key(monkeypatch):
    # Schemas isolate rows, not database-wide advisory locks in parallel suites.
    monkeypatch.setattr(rm, 'LOCK_ID', uuid4().int % 2**63)


def prepared(session):
    value = model(session)
    with value.engine.begin() as connection:
        recovery.prepare_bootstrap(connection, rm.state(connection))
    return value


def pending(value):
    with value.engine.connect() as connection:
        current = rm.state(connection)
        return driver.pending(connection, current)


def finish(value, size=3):
    results = []
    for _ in range(180):
        if not pending(value):
            return results
        result = rm.consume(value.engine, batch_size=size, budget_seconds=30)
        assert result['processed']+result['inventory_processed'] <= size
        assert result['batch_recovery_processed'] <= size
        results.append(result)
    raise AssertionError('Root did not finish bounded Batch recovery')


def hint(connection, tenant, kind, identity):
    stamp = rm.now()
    rm._upsert(connection, rm.changes, dict(tenant_id=tenant, entity_type=kind,
        entity_id=identity, bootstrap=False, queued_at=stamp, changed_at=stamp),
        ('tenant_id', 'entity_type', 'entity_id'), ('changed_at',))


def test_actual_root_consumes_bootstrap_results_and_owner_hints_under_one_budget(session):
    value = prepared(session)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), [
            dict(packet(100), task_status='SUCCEEDED'),
            dict(packet(101), task_status='FAILED', error_code='AccessDenied', http_status=403)])
    used = finish(value, size=3)
    assert any(row['batch_recovery_processed'] for row in used)
    with value.engine.begin() as connection:
        assert counter_values(connection, value.tenant)['objects'] == 2
        assert counter_values(connection, value.tenant)['raw_succeeded'] == 1
        assert counter_values(connection, value.tenant)['unexpected_failed'] == 1
        assert connection.scalar(select(func.count()).select_from(reasons.groups)) == 1
        # Parent-only invalidation below a completed result frontier. No new
        # result update/identity is needed to discover its changed ownership.
        connection.execute(update(main.Wave).where(main.Wave.id == 1).values(source_id=2))
        connection.execute(delete(rm.changes))
        hint(connection, value.tenant, capture.WAVE_HINT, 1)
    finish(value, size=2)
    with value.engine.connect() as connection:
        assert counter_values(connection, value.tenant)['objects'] == 0
        assert connection.execute(select(recovery.references).limit(1)).first() is None
        assert connection.execute(select(reasons.groups).limit(1)).first() is None
        assert connection.execute(select(rm.ledger).where(rm.ledger.c.entity_type.in_(driver.HINTS)).limit(1)).first() is None
        assert not driver.diagnostics(connection, rm.state(connection))['publication_ready']


def test_one_entity_budget_advances_batch_while_producer_keeps_its_inbox_nonempty(session):
    value = prepared(session)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), dict(packet(100), task_status='SUCCEEDED'))
        connection.execute(insert(main.Wave), [dict(id=i, source_id=1, name='large-bootstrap-'+str(i),
            max_bytes=100, restore_days=7, restore_tier='BULK') for i in range(3,35)])
        connection.execute(delete(rm.changes))
    observed = []
    for _ in range(48):
        with value.engine.begin() as connection:
            # Constant ordinary traffic must not starve the new owner lane.
            hint(connection, value.tenant, 'objects', 1)
        result = rm.consume(value.engine, batch_size=1, budget_seconds=30)
        observed.append(result)
        assert result['processed']+result['inventory_processed'] <= 1
        with value.engine.connect() as connection:
            if counter_values(connection, value.tenant)['raw_succeeded'] == 1:
                assert not driver.checkpoint(connection, rm.state(connection))['enumerated']
                break
    else:
        pytest.fail('One-entity live traffic starved the Batch lane')
    assert any(row['processed'] for row in observed)
    assert any(row['batch_recovery_processed'] for row in observed)


def test_unprepared_owner_hint_is_not_acknowledged_or_silently_discarded(session):
    value = model(session)
    with value.engine.begin() as connection:
        hint(connection, value.tenant, capture.ATTEMPT_HINT, 1)
    with pytest.raises(ValueError, match='not been prepared'):
        rm.consume(value.engine, batch_size=3, budget_seconds=30)
    with value.engine.connect() as connection:
        assert connection.execute(select(rm.changes).where(rm.changes.c.entity_type == capture.ATTEMPT_HINT)).first()
        assert connection.execute(select(recovery.jobs).limit(1)).first() is None


def test_owner_eof_does_not_hide_the_last_unapplied_result_page(session):
    value = prepared(session)
    with value.engine.begin() as connection:
        connection.execute(update(recovery.bootstrap).values(enumerated=True, references_done=True))
        connection.execute(insert(main.RestoreObjectResult), dict(packet(100), task_status='SUCCEEDED'))
        current = rm.state(connection)
        assert not driver.work_pending(connection, current)
        assert driver.pending(connection, current)
    result = rm.consume(value.engine, batch_size=2, budget_seconds=30)
    assert not result['batch_recovery_pending']
    with value.engine.connect() as connection:
        assert counter_values(connection, value.tenant)['raw_succeeded'] == 1


def test_outside_owner_hint_in_actual_root_never_enumerates_its_result_history(session):
    value = prepared(session)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult), [packet(i, 2) for i in range(100,1100)])
        connection.execute(delete(rm.changes))
        hint(connection, value.tenant, capture.ATTEMPT_HINT, 2)
    statements = []
    def record(_c, _cu, sql, *_):
        statements.append(' '.join(sql.lower().split()))
    event.listen(value.engine, 'before_cursor_execute', record)
    try:
        result = rm.consume(value.engine, batch_size=1, budget_seconds=30)
    finally:
        event.remove(value.engine, 'before_cursor_execute', record)
    assert result['processed'] == 1 and result['batch_recovery_processed'] == 0
    assert not any(' from restore_object_results' in sql for sql in statements)
    with value.engine.connect() as connection:
        assert connection.execute(select(recovery.jobs).where(recovery.jobs.c.owner_id == 2)).first() is None


def test_root_rolls_back_hint_ack_owner_jobs_and_cursor_together(session, monkeypatch):
    value = prepared(session)
    with value.engine.begin() as connection:
        hint(connection, value.tenant, capture.ATTEMPT_HINT, 1)
        before = dict(driver.checkpoint(connection, rm.state(connection)))
    original = driver.advance
    def crash(*args, **kwargs):
        original(*args, **kwargs)
        raise RuntimeError('crash after owner advance')
    monkeypatch.setattr(driver, 'advance', crash)
    with pytest.raises(RuntimeError, match='crash after owner advance'):
        rm.consume(value.engine, batch_size=20, budget_seconds=30)
    with value.engine.connect() as connection:
        assert dict(driver.checkpoint(connection, rm.state(connection))) == before
        assert connection.execute(select(rm.changes).where(rm.changes.c.entity_type == capture.ATTEMPT_HINT)).first()
        assert connection.execute(select(recovery.jobs).limit(1)).first() is None
    monkeypatch.setattr(driver, 'advance', original)
    finish(value)


def test_batch_units_stop_for_maintenance_and_resume_without_losing_intent(session):
    value = prepared(session)
    entered = maintenance.enter(value.engine, actor='local-test', reason='Batch driver barrier')
    result = rm.consume(value.engine, batch_size=3)
    assert result['processed'] == 0
    with value.engine.connect() as connection:
        assert not driver.checkpoint(connection, rm.state(connection))['enumerated']
        assert connection.execute(select(recovery.jobs).limit(1)).first() is None
    assert maintenance.admit(value.engine, 'all', worker=True) is None
    assert maintenance.status(value.engine)['quiescent']
    maintenance.resume(value.engine, execution_id=entered['execution_id'])
    assert finish(value)
    with value.engine.connect() as connection:
        assert driver.checkpoint(connection, rm.state(connection))['enumerated']


@pytest.mark.parametrize('limit', [0, 1, 2, 512])
def test_zero_or_expired_budget_neither_enumerates_nor_moves_checkpoint(session, limit):
    value = prepared(session)
    statements = []
    def record(_c, _cu, sql, *_):
        statements.append(sql.lower())
    event.listen(value.engine, 'before_cursor_execute', record)
    try:
        with value.engine.begin() as connection:
            assert driver.advance(connection, value.current, rm.now(), limit, deadline=time.monotonic()-1) == 0
    finally:
        event.remove(value.engine, 'before_cursor_execute', record)
    assert statements == []


def test_owner_discovery_and_recovery_rotate_without_two_separate_budgets(session, monkeypatch):
    value = prepared(session)
    calls = []
    def page(lane):
        def run(_connection, _current, _at, limit, *, deadline):
            calls.append((lane, limit))
            return limit
        return run
    monkeypatch.setattr(recovery, 'advance_bootstrap', page('bootstrap'))
    monkeypatch.setattr(recovery, 'advance', page('owners'))
    with value.engine.begin() as connection:
        for version in (0,1,4,12):
            connection.execute(update(rm.control).where(rm.control.c.id == 1).values(version=version))
            current = dict(rm.state(connection), version=version)
            assert driver.advance(connection, current, rm.now(), 3, deadline=time.monotonic()+30) == 3
    assert calls == [('bootstrap',3), ('owners',3), ('bootstrap',3), ('owners',3)]


def test_clone_intent_and_mirror_preserve_private_namespace_and_block_unproven_promotion(session):
    value = prepared(session)
    with value.engine.begin() as connection:
        active = rm.state(connection)
        candidate = dict(active, id=2, tenant_id='candidate-batch', generation='candidate', version=0)
        connection.execute(insert(rm.control), candidate)
        driver.clone_intent(connection, active, candidate)
        # Use the existing rebuild mirror, not a second capture inbox/writer.
        from app.production_migrations import PRODUCTION_SCHEMA_VERSION
        stamp = rm.now()
        connection.execute(insert(rebuild.jobs), dict(id=1, execution_id='b'*32,
            active_tenant=active['tenant_id'], candidate_tenant=candidate['tenant_id'],
            active_generation=active['generation'], schema_revision=PRODUCTION_SCHEMA_VERSION,
            state='BUILDING', cohort_cursor=0, source_cursor=0, copied_members=0, scheduling_turn=0,
            candidate_failures=0, created_at=stamp, updated_at=stamp))
        rows = [dict(tenant_id=value.tenant, entity_type=kind, entity_id=100,
            queued_at=stamp, changed_at=stamp, source_id=1, previous_source_id=None) for kind in driver.KINDS]
        assert rebuild.mirror(connection, active, rows, [(r['entity_type'],100) for r in rows]) == len(driver.KINDS)
        assert validation.blocked(connection, stamp) == 'ACTIVE_BATCH_COMPARISON_PENDING'
        with context.candidate():
            private = rm.state(connection)
            assert driver.checkpoint(connection, private)['cursor_id'] == 0
            assert driver.checkpoint(connection, private)['references_cursor_id'] == 0
            assert not driver.checkpoint(connection, private)['references_done']
            assert set(connection.scalars(select(rm.changes.c.entity_type).where(
                rm.changes.c.tenant_id == private['tenant_id']))) == driver.KINDS


def test_diagnostics_are_bounded_metadata_only_and_never_claim_public_coverage(session):
    value = prepared(session)
    stamp = rm.now()
    with value.engine.begin() as connection:
        connection.execute(insert(recovery.jobs), [dict(tenant_id=value.tenant,
            owner_type='attempt', owner_id=i, requested_version=1, processing_version=1,
            phase='domain', cursor_id=0, queued_at=stamp, last_served_at=stamp) for i in range(1,31)])
    statements = []
    def record(_c, _cu, sql, *_):
        statements.append(sql.lower())
    event.listen(value.engine, 'before_cursor_execute', record)
    try:
        with value.engine.connect() as connection:
            result = driver.diagnostics(connection, rm.state(connection))
    finally:
        event.remove(value.engine, 'before_cursor_execute', record)
    assert len(result['owners']) == 20 and result['owners_more']
    assert not result['publication_ready'] and result['configured']
    assert not any(' from restore_object_results' in sql or ' from objects' in sql for sql in statements)


@pytest.mark.parametrize('state', ['SUSPENDED','OFF'])
def test_diagnostics_remain_readable_when_writing_is_suspended_or_disabled(session, state):
    value = prepared(session)
    with value.engine.begin() as connection:
        connection.execute(update(recovery.bootstrap).values(enumerated=True, references_done=True))
        recovery.request(connection, value.current, 'attempt', 1, rm.now())
        connection.execute(update(rm.control).where(rm.control.c.id == 1).values(
            state=state, capture_enabled=state != 'OFF'))
    with value.engine.begin() as connection:
        if connection.dialect.name == 'postgresql':
            connection.execute(text('SET TRANSACTION READ ONLY'))
        current = rm.state(connection)
        result = driver.diagnostics(connection, current)
        assert result['configured'] and result['pending'] and not result['publication_ready']
        assert driver.work_pending(connection, current)
