"""Private reference checkpoints, never a reader or promotion receipt."""
import json

import pytest
from sqlalchemy import select, text, update

from app import console_flight_board_reference as reference
from app import console_flight_board_reference_jobs as jobs
from app import console_source_completion_originals as originals
from app import console_source_raw_epochs as raw
from test_console_source_raw_closure import ack, drive, model
from test_console_source_raw_preparation import model as prep_model, root
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.fixture
def prepared(model):
    engine, _tables = model
    with engine.begin() as connection:
        jobs.metadata.create_all(connection)
        for name in ('transfer_started_at', 'transferred_at', 'restore_expires_at'):
            connection.execute(text(f'ALTER TABLE objects ADD COLUMN "{name}" TIMESTAMPTZ'))
        connection.execute(text('UPDATE objects SET size_bytes=5'))
    return engine


def test_atomic_checkpoint_resume_and_unfenced_result(prepared):
    engine = prepared
    execution = 'b' * 32
    with root(engine) as (connection, current):
        savepoint = connection.begin_nested()
        jobs.start(connection, current, 1, 11, execution)
        savepoint.rollback()
        assert connection.execute(select(jobs.jobs)).first() is None
        start = jobs.start(connection, current, 1, 11, execution)
        assert start['cursor'] == 0 and not start['done']
    with root(engine) as (connection, current):
        savepoint = connection.begin_nested()
        first = jobs.advance(connection, current, 1, 11, execution, limit=1)
        assert first['cursor'] > 0
        savepoint.rollback()
        assert jobs.start(connection, current, 1, 11, execution)['cursor'] == 0
    engine.dispose()
    for _ in range(10):
        with root(engine) as (connection, current):
            state = jobs.advance(connection, current, 1, 11, execution, limit=1)
        if state['done']: break
    else: pytest.fail('Reference did not complete')
    assert reference.result(state)['total_objects'] == 1
    assert reference.result(state)['total_bytes'] == 5
    # A fold over the original PK pages remains deliberately unfenced.
    assert not any(key in state for key in ('verified', 'matches', 'readers_enabled'))


def test_conflicts_budgets_and_scope_do_not_replace_checkpoint(prepared):
    engine = prepared
    execution = 'c' * 32
    with root(engine) as (connection, current):
        with pytest.raises(originals.OriginalInputUnavailable, match='SCOPE_CHANGED'):
            jobs.start(connection, current, 2, 11, execution)
        jobs.start(connection, current, 1, 11, execution)
        before = connection.scalar(select(jobs.jobs.c.checkpoint_json))
        with pytest.raises(raw.Unavailable, match='CONFLICT_PRESERVED'):
            jobs.start(connection, current, 1, 11, 'd' * 32)
        with pytest.raises(originals.OriginalInputUnavailable, match='BYTE_ADMISSION'):
            jobs.advance(connection, current, 1, 11, execution, limit=2, max_bytes=originals.ROW_BYTES)
        assert connection.scalar(select(jobs.jobs.c.checkpoint_json)) == before
        savepoint = connection.begin_nested()
        connection.execute(update(jobs.jobs).values(tenant_id='other-tenant'))
        with pytest.raises(raw.Unavailable, match='CONFLICT_PRESERVED'):
            jobs.advance(connection, current, 1, 11, execution, limit=1)
        savepoint.rollback()
        connection.execute(update(jobs.jobs).values(checkpoint_json=before.replace('"protocol":2', '"protocol":2,"protocol":2')))
        with pytest.raises(raw.Unavailable, match='CHECKPOINT_INCOMPATIBLE'):
            jobs.advance(connection, current, 1, 11, execution, limit=1)


def test_other_root_cannot_advance_or_start_reference(prepared):
    from test_console_source_raw_epochs import admitted
    from app import console_read_models as rm
    engine = prepared
    with root(engine):
        with admitted(engine) as other:
            with pytest.raises(raw.Unavailable, match='ROOT_BUSY'):
                jobs.start(other, rm.state(other), 1, 11, 'e' * 32)


@pytest.fixture
def guarded(prepared):
    from app import console_flight_board_epoch as board, console_source_raw_closure as closure
    engine = prepared
    ack(engine)
    with root(engine) as (connection, _current):
        board.install(connection)
        board.prepare_anchor_storage(connection)
    closure.request(engine, 1)
    assert drive(engine, limit=10)['closure_complete']
    with root(engine) as (connection, current):
        receipt = closure.receipt(connection, current, 1)
    return engine, receipt


def test_guarded_reference_rejects_changed_closure_and_preserves_cursor(guarded):
    engine, receipt = guarded
    with root(engine) as (connection, current):
        jobs.guarded_start(connection, current, 1, 11, receipt)
        state = jobs.guarded_advance(connection, current, 1, 11, receipt, limit=1)
        assert state['cursor'] > 0
    engine.dispose()
    with engine.begin() as connection:
        connection.execute(text('UPDATE objects SET size_bytes=size_bytes+1 WHERE id=302'))
    with root(engine) as (connection, current):
        before = connection.scalar(select(jobs.jobs.c.checkpoint_json))
        with pytest.raises(raw.Unavailable, match='BOARD_REFERENCE_CLOSURE_CHANGED'):
            jobs.guarded_advance(connection, current, 1, 11, receipt, limit=1)
        assert connection.scalar(select(jobs.jobs.c.checkpoint_json)) == before
        with pytest.raises(raw.Unavailable, match='CLOSURE_INCOMPATIBLE'):
            jobs.guarded_advance(connection, current, 2, 11, receipt, limit=1)


def test_guarded_reference_rolls_back_page_if_change_arrives_during_unit(guarded, monkeypatch):
    engine, receipt = guarded
    with root(engine) as (connection, current):
        jobs.guarded_start(connection, current, 1, 11, receipt)
    original = reference.admitted_page
    def interleaved(connection, *args, **kwargs):
        rows = original(connection, *args, **kwargs)
        connection.execute(text('UPDATE objects SET size_bytes=size_bytes+1 WHERE id=302'))
        return rows
    monkeypatch.setattr(reference, 'admitted_page', interleaved)
    with root(engine) as (connection, current):
        before = connection.scalar(select(jobs.jobs.c.checkpoint_json))
        with pytest.raises(raw.Unavailable, match='BOARD_REFERENCE_CLOSURE_CHANGED'):
            jobs.guarded_advance(connection, current, 1, 11, receipt, limit=1)
        assert connection.scalar(select(jobs.jobs.c.checkpoint_json)) == before
        assert connection.scalar(text('SELECT size_bytes FROM objects WHERE id=302')) == 5


def test_guarded_reference_does_not_advance_over_committed_concurrent_write(guarded, monkeypatch):
    engine, receipt = guarded
    with root(engine) as (connection, current):
        jobs.guarded_start(connection, current, 1, 11, receipt)
    original = reference.admitted_page
    def interleaved(connection, *args, **kwargs):
        rows = original(connection, *args, **kwargs)
        with engine.begin() as writer:
            writer.execute(text("SET LOCAL lock_timeout='1s'"))
            writer.execute(text('UPDATE objects SET size_bytes=size_bytes+1 WHERE id=302'))
        return rows
    monkeypatch.setattr(reference, 'admitted_page', interleaved)
    with root(engine) as (connection, current):
        before = connection.scalar(select(jobs.jobs.c.checkpoint_json))
        with pytest.raises(raw.Unavailable, match='BOARD_REFERENCE_CLOSURE_CHANGED'):
            jobs.guarded_advance(connection, current, 1, 11, receipt, limit=1)
        assert connection.scalar(select(jobs.jobs.c.checkpoint_json)) == before
        assert connection.scalar(text('SELECT size_bytes FROM objects WHERE id=302')) == 6


@pytest.mark.parametrize('isolation', ['REPEATABLE READ', 'SERIALIZABLE'])
def test_guarded_reference_rejects_transaction_wide_snapshot(guarded, isolation):
    engine, receipt = guarded
    with root(engine) as (connection, current):
        jobs.guarded_start(connection, current, 1, 11, receipt)
        before = connection.scalar(select(jobs.jobs.c.checkpoint_json))
    with root(engine.execution_options(isolation_level=isolation)) as (connection, current):
        with pytest.raises(raw.Unavailable, match='BOARD_REFERENCE_ISOLATION_UNSUPPORTED'):
            jobs.guarded_advance(connection, current, 1, 11, receipt, limit=1)
        assert connection.scalar(select(jobs.jobs.c.checkpoint_json)) == before


def test_guarded_checkpoint_resumes_after_optional_index_disappears(guarded):
    """A saved guarded cursor is independent of the chosen physical path."""
    engine, receipt = guarded
    with engine.begin() as connection:
        connection.execute(text('CREATE INDEX lab_guarded_wave_id ON objects (wave_id, id)'))
        assert reference.wave_ordered_index_available(connection)
    with root(engine) as (connection, current):
        jobs.guarded_start(connection, current, 1, 11, receipt)
        savepoint = connection.begin_nested()
        first = jobs.guarded_advance(connection, current, 1, 11, receipt, limit=1,
                                     prefer_wave_index=True)
        assert first['cursor'] == 301 and not first['done']
        savepoint.rollback()
        assert jobs.guarded_start(connection, current, 1, 11, receipt)['cursor'] == 0
        assert jobs.guarded_advance(connection, current, 1, 11, receipt, limit=1,
                                    prefer_wave_index=True) == first
    engine.dispose()
    with engine.begin() as connection:
        connection.execute(text('DROP INDEX lab_guarded_wave_id'))
        assert not reference.wave_ordered_index_available(connection)
    for _ in range(4):
        with root(engine) as (connection, current):
            result = jobs.guarded_advance(connection, current, 1, 11, receipt, limit=1,
                                          prefer_wave_index=True)
        if result['done']:
            break
    else:
        pytest.fail('Fallback did not finish')
    assert reference.result(result)['total_objects'] == 1
    assert reference.result(result)['total_bytes'] == 5


def test_guarded_start_rolls_back_job_when_source_changes_during_frontier(guarded, monkeypatch):
    engine, receipt = guarded
    original = reference.admitted_start
    def interleaved(connection, *args, **kwargs):
        result = original(connection, *args, **kwargs)
        with engine.begin() as writer:
            writer.execute(text("SET LOCAL lock_timeout='1s'"))
            writer.execute(text('UPDATE objects SET size_bytes=size_bytes+1 WHERE id=302'))
        return result
    monkeypatch.setattr(reference, 'admitted_start', interleaved)
    with root(engine) as (connection, current):
        with pytest.raises(raw.Unavailable, match='BOARD_REFERENCE_CLOSURE_CHANGED'):
            jobs.guarded_start(connection, current, 1, 11, receipt)
        assert connection.execute(select(jobs.jobs)).first() is None
        assert connection.scalar(text('SELECT size_bytes FROM objects WHERE id=302')) == 6


def test_guarded_comparison_uses_receipt_execution_without_granting_approval(guarded, monkeypatch):
    engine, receipt = guarded
    observed = []
    def compare(_connection, _current, source, wave, execution, **kwargs):
        observed.append((source, wave, execution, kwargs['_guard_digest']))
        return {'scope': 'OBJECT_TIMES_UNFENCED', 'agreement': True,
                'coverage_verified': False, 'reader_approved': False}
    monkeypatch.setattr(jobs, 'compare_object_times', compare)
    with root(engine) as (connection, current):
        result = jobs.guarded_compare_object_times(connection, current, 1, 11, receipt)
        assert observed[0][:3] == (1, 11, receipt['execution_id']) and len(observed[0][3]) == 64
        assert result['agreement'] and not result['reader_approved'] and not result['coverage_verified']


def test_guarded_job_is_bound_to_full_receipt_and_cannot_be_read_unguarded(guarded, monkeypatch):
    from app import console_flight_board_epoch as board
    engine, receipt = guarded
    with root(engine) as (connection, current):
        jobs.guarded_start(connection, current, 1, 11, receipt)
        before = connection.scalar(select(jobs.jobs.c.checkpoint_json))
        stored_digest = connection.scalar(select(jobs.jobs.c.guard_digest))
        assert len(stored_digest) == 64
        reordered = dict(reversed(list(receipt.items())))
        reordered['stamp'] = dict(reversed(list(receipt['stamp'].items())))
        assert jobs.guarded_start(connection, current, 1, 11, reordered)['cursor'] == 0
        with pytest.raises(raw.Unavailable, match='CONFLICT_PRESERVED'):
            jobs.advance(connection, current, 1, 11, receipt['execution_id'], limit=1)
        forged = dict(receipt, stamp={**receipt['stamp'], 'source_cookie': '0' * 32})
        # Simulate an erroneously accepted changed receipt to test the stored
        # binding independently of the live closure check.
        monkeypatch.setattr(board, 'stored_candidate_matches_receipt', lambda *_args: True)
        with pytest.raises(raw.Unavailable, match='CONFLICT_PRESERVED'):
            jobs.guarded_advance(connection, current, 1, 11, forged, limit=1)
        assert connection.scalar(select(jobs.jobs.c.checkpoint_json)) == before
        assert connection.scalar(select(jobs.jobs.c.guard_digest)) == stored_digest


def test_unguarded_reference_is_never_silently_upgraded_to_guarded(guarded):
    engine, receipt = guarded
    with root(engine) as (connection, current):
        jobs.start(connection, current, 1, 11, receipt['execution_id'])
        with pytest.raises(raw.Unavailable, match='CONFLICT_PRESERVED'):
            jobs.guarded_start(connection, current, 1, 11, receipt)
        assert connection.scalar(select(jobs.jobs.c.guard_digest)) is None


def test_write_after_last_check_is_detected_only_on_next_unit(guarded):
    """The pair of checks is not an atomic commit-time fence."""
    engine, receipt = guarded
    with root(engine) as (connection, current):
        state = jobs.guarded_start(connection, current, 1, 11, receipt)
        assert not state['done']
        with engine.begin() as writer:
            writer.execute(text("SET LOCAL lock_timeout='1s'"))
            writer.execute(text('UPDATE objects SET size_bytes=size_bytes+1 WHERE id=302'))
    with root(engine) as (connection, current):
        assert connection.execute(select(jobs.jobs)).first() is not None
        with pytest.raises(raw.Unavailable, match='BOARD_REFERENCE_CLOSURE_CHANGED'):
            jobs.guarded_advance(connection, current, 1, 11, receipt, limit=1)


@pytest.mark.parametrize('enrolled', [False, True])
def test_changed_closure_atomically_restarts_full_private_preparation(guarded, monkeypatch, enrolled):
    import hashlib
    from app import console_flight_board_attempt_reference as attempt_reference
    from app import console_flight_board_attempt_jobs as attempts
    from app import console_flight_board_attempt_verify as verification
    from app import console_flight_board_task_reference as task_reference
    from app import console_flight_board_task_jobs as tasks
    from app import console_flight_board_task_verify as task_verification
    from app import console_source_raw_closure as closure
    engine, old_receipt = guarded
    with root(engine) as (connection, current):
        attempts.metadata.create_all(connection)
        verification.metadata.create_all(connection)
        tasks.metadata.create_all(connection)
        task_verification.metadata.create_all(connection)
        jobs.guarded_start(connection, current, 1, 11, old_receipt)
        checkpoint = attempt_reference.encode_checkpoint(
            attempt_reference.advance(attempt_reference.initial(11, 0), []),
            generation=current['generation'], execution_id=old_receipt['execution_id'])
        digest = hashlib.sha256(checkpoint.encode()).hexdigest()
        connection.execute(attempts.jobs.insert().values(source_id=1, wave_id=11,
            protocol=attempts.PROTOCOL, tenant_id=current['tenant_id'], generation=current['generation'],
            execution_id=old_receipt['execution_id'], enroll_attempts=enrolled, checkpoint_json=checkpoint))
        connection.execute(verification.verifications.insert().values(source_id=1, wave_id=11,
            protocol=verification.PROTOCOL, tenant_id=current['tenant_id'], generation=current['generation'],
            execution_id=old_receipt['execution_id'], first_digest=digest,
            stamp_json=json.dumps(old_receipt['stamp']), checkpoint_json=checkpoint))
        task_checkpoint = task_reference.encode_checkpoint(
            task_reference.advance(task_reference.initial(11, 0), []),
            generation=current['generation'], execution_id=old_receipt['execution_id'])
        connection.execute(tasks.jobs.insert().values(source_id=1, wave_id=11,
            protocol=tasks.PROTOCOL, tenant_id=current['tenant_id'], generation=current['generation'],
            execution_id=old_receipt['execution_id'], enroll_tasks=enrolled,
            checkpoint_json=task_checkpoint))
        task_digest = hashlib.sha256(task_checkpoint.encode()).hexdigest()
        connection.execute(task_verification.verifications.insert().values(source_id=1, wave_id=11,
            protocol=task_verification.PROTOCOL, tenant_id=current['tenant_id'],
            generation=current['generation'], execution_id=old_receipt['execution_id'],
            first_digest=task_digest, stamp_json=json.dumps(old_receipt['stamp']),
            checkpoint_json=task_checkpoint))
    engine.dispose()
    with engine.begin() as connection:
        connection.execute(text('UPDATE objects SET size_bytes=size_bytes+1 WHERE id=302'))
    closure.request(engine, 1)
    assert drive(engine, limit=10)['closure_complete']
    with root(engine) as (connection, current):
        new_receipt = closure.receipt(connection, current, 1)
        assert new_receipt['execution_id'] != old_receipt['execution_id']
        tables = (jobs.jobs, attempts.jobs, verification.verifications,
                  task_verification.verifications, tasks.jobs)
        def snapshot():
            return [connection.execute(select(table)).one() for table in tables]
        before = snapshot()
        for table, changes in (
                (attempts.jobs, dict(execution_id='0'*32)),
                (attempts.jobs, dict(checkpoint_json='{}')),
                (verification.verifications, dict(first_digest='0'*64)),
                (verification.verifications, dict(stamp_json='{}'))):
            savepoint = connection.begin_nested()
            connection.execute(update(table).values(**changes))
            conflict = snapshot()
            with pytest.raises(raw.Unavailable):
                jobs.guarded_restart_changed(connection, current, 1, 11, new_receipt)
            assert snapshot() == conflict
            savepoint.rollback()
        def fail(*args, **kwargs):
            assert all(connection.execute(select(table)).first() is None for table in tables)
            raise RuntimeError('after retirement')
        with monkeypatch.context() as patch:
            patch.setattr(reference, 'admitted_start', fail)
            with pytest.raises(RuntimeError, match='after retirement'):
                jobs.guarded_restart_changed(connection, current, 1, 11, new_receipt)
        assert snapshot() == before
        deferred = jobs.prepare_object_unit(connection, current, 1, 11, work_budget=6)
        assert deferred['phase'] == 'DEFERRED' and deferred['required'] == 7
        assert snapshot() == before
        from app import console_flight_board_composition as composition
        savepoint = connection.begin_nested()
        composition.metadata.create_all(connection)
        # Budget the extra dependency before attempting any retirement.
        connection.execute(composition.manifests.insert().values(source_id=1,
            wave_id=11, protocol=composition.PROTOCOL,
            tenant_id=current['tenant_id'], generation=current['generation'],
            execution_id=old_receipt['execution_id'], lane_generation='f' * 32,
            manifest_json='{}'))
        deferred = jobs.prepare_object_unit(connection, current, 1, 11, work_budget=7)
        assert deferred['phase'] == 'DEFERRED' and deferred['required'] == 8
        with pytest.raises(raw.Unavailable, match='COMPOSITION_CONFLICT_PRESERVED'):
            jobs.prepare_object_unit(connection, current, 1, 11, work_budget=8)
        assert snapshot() == before
        savepoint.rollback()
        result = jobs.prepare_object_unit(connection, current, 1, 11, work_budget=7)
        assert result['phase'] == 'RESTARTED' and result['used'] == 7
        assert result['restarted_from_execution'] == old_receipt['execution_id']
        assert result['retired_dependencies'] == ['verification', 'attempts',
                                                  'task-verification', 'tasks']
        assert not result['coverage_verified'] and not result['reader_approved']
        assert connection.scalar(select(jobs.jobs.c.execution_id)) == new_receipt['execution_id']
        assert connection.execute(select(attempts.jobs)).first() is None
        assert connection.execute(select(verification.verifications)).first() is None
        assert connection.execute(select(task_verification.verifications)).first() is None
        assert connection.execute(select(tasks.jobs)).first() is None
        with pytest.raises(raw.Unavailable, match='REQUIRES_CHANGED_CLOSURE'):
            jobs.guarded_restart_changed(connection, current, 1, 11, new_receipt)


def test_changed_closure_restart_rolls_back_retirement_on_failure(guarded, monkeypatch):
    from app import console_source_raw_closure as closure
    engine, old_receipt = guarded
    with root(engine) as (connection, current):
        jobs.guarded_start(connection, current, 1, 11, old_receipt)
        old_checkpoint = connection.scalar(select(jobs.jobs.c.checkpoint_json))
    engine.dispose()
    with engine.begin() as connection:
        connection.execute(text('UPDATE objects SET size_bytes=size_bytes+1 WHERE id=302'))
    closure.request(engine, 1)
    assert drive(engine, limit=10)['closure_complete']
    with root(engine) as (connection, current):
        new_receipt = closure.receipt(connection, current, 1)
        monkeypatch.setattr(reference, 'admitted_start',
            lambda *_args, **_kwargs: (_ for _ in ()).throw(RuntimeError('injected restart failure')))
        with pytest.raises(RuntimeError, match='injected restart failure'):
            jobs.guarded_restart_changed(connection, current, 1, 11, new_receipt)
        row = connection.execute(select(jobs.jobs.c.execution_id, jobs.jobs.c.checkpoint_json)).one()
        assert row.execution_id == old_receipt['execution_id']
        assert row.checkpoint_json == old_checkpoint


@pytest.mark.parametrize('enrolled', [False, True])
def test_obsolete_generation_retirement_is_bounded_atomic_and_preserves_unknown_dependencies(guarded, enrolled):
    import hashlib
    from app import console_flight_board_attempt_reference as attempt_reference
    from app import console_flight_board_attempt_jobs as attempts
    from app import console_flight_board_attempt_verify as verification
    from app import console_read_models as rm
    engine, receipt = guarded
    with root(engine) as (connection, current):
        attempts.metadata.create_all(connection)
        verification.metadata.create_all(connection)
        jobs.guarded_start(connection, current, 1, 11, receipt)
        checkpoint = attempt_reference.encode_checkpoint(
            attempt_reference.advance(attempt_reference.initial(11, 0), []),
            generation=current['generation'], execution_id=receipt['execution_id'])
        digest = hashlib.sha256(checkpoint.encode()).hexdigest()
        connection.execute(attempts.jobs.insert().values(source_id=1, wave_id=11,
            protocol=attempts.PROTOCOL, tenant_id=current['tenant_id'], generation=current['generation'],
            execution_id=receipt['execution_id'], enroll_attempts=enrolled, checkpoint_json=checkpoint))
        connection.execute(verification.verifications.insert().values(source_id=1, wave_id=11,
            protocol=verification.PROTOCOL, tenant_id=current['tenant_id'], generation=current['generation'],
            execution_id=receipt['execution_id'], first_digest=digest,
            stamp_json=json.dumps(receipt['stamp']), checkpoint_json=checkpoint))
        connection.execute(update(rm.control).where(rm.control.c.id == 1).values(generation='f' * 32))
    with root(engine) as (connection, current):
        row = jobs._read(connection, 1, 11, lock=True)
        deferred = jobs._retire_obsolete_generation(connection, current, 1, 11, row, work_budget=4)
        assert deferred == {'retired': False, 'required': 5, 'dependencies': ['verification', 'attempts']}
        assert all(connection.execute(select(table)).first() is not None
                   for table in (jobs.jobs, attempts.jobs, verification.verifications))
        savepoint = connection.begin_nested()
        connection.execute(update(verification.verifications).values(first_digest='0' * 64))
        with pytest.raises(raw.Unavailable, match='DEPENDENCY_CONFLICT_PRESERVED'):
            jobs._retire_obsolete_generation(connection, current, 1, 11, row, work_budget=5)
        assert all(connection.execute(select(table)).first() is not None
                   for table in (jobs.jobs, attempts.jobs, verification.verifications))
        savepoint.rollback()
        retired = jobs._retire_obsolete_generation(connection, current, 1, 11, row, work_budget=5)
        assert retired['retired'] and retired['required'] == 5
        assert retired['generation'] == 'a' * 32 and retired['execution_id'] == receipt['execution_id']
        assert retired['dependencies'] == ['verification', 'attempts']
        assert all(connection.execute(select(table)).first() is None
                   for table in (jobs.jobs, attempts.jobs, verification.verifications))


def test_obsolete_generation_retires_validated_composition_before_object_reference(guarded):
    from app import console_flight_board_composition as composition
    from app import console_read_models as rm
    engine, receipt = guarded
    evidence = {field: 'd' * 64 for field in (
        'object_checkpoint', 'object_guard', 'attempt_first', 'attempt_second',
        'attempt_stamp', 'task_first', 'task_second', 'task_stamp')}
    manifest = dict(protocol=composition.PROTOCOL,
        scope='BOARD_COMPOSITION_EXPERIMENTAL', source_id=1, wave_id=11,
        lane_digest='e' * 64, evidence=evidence, commit_fenced=False,
        coverage_verified=False,
        reader_approved=False)
    with root(engine) as (connection, current):
        composition.metadata.create_all(connection)
        jobs.guarded_start(connection, current, 1, 11, receipt)
        connection.execute(composition.manifests.insert().values(source_id=1,
            wave_id=11, protocol=composition.PROTOCOL,
            tenant_id=current['tenant_id'], generation=current['generation'],
            execution_id=receipt['execution_id'], lane_generation='f' * 32,
            manifest_json=composition._json(manifest)))
        connection.execute(update(rm.control).where(rm.control.c.id == 1)
            .values(generation='9' * 32))
    with root(engine) as (connection, current):
        row = jobs._read(connection, 1, 11, lock=True)
        deferred = jobs._retire_obsolete_generation(connection, current, 1, 11,
                                                     row, work_budget=3)
        assert deferred == {'retired': False, 'required': 4,
                            'dependencies': ['composition']}
        assert connection.execute(select(composition.manifests)).first() is not None
        retired = jobs._retire_obsolete_generation(connection, current, 1, 11,
                                                    row, work_budget=4)
        assert retired['retired'] and retired['dependencies'] == ['composition']
        assert connection.execute(select(composition.manifests)).first() is None
        assert connection.execute(select(jobs.jobs)).first() is None


def test_object_unit_preserves_future_checkpoint_schema_without_reading_or_writing_it(guarded):
    engine, receipt = guarded
    with root(engine) as (connection, current):
        jobs.guarded_start(connection, current, 1, 11, receipt)
        before = connection.execute(select(jobs.jobs)).one()
        connection.execute(text('ALTER TABLE console_board_reference_jobs ADD COLUMN future_contract TEXT'))
    with root(engine) as (connection, current):
        with pytest.raises(raw.Unavailable, match='SCHEMA_INCOMPATIBLE'):
            jobs.prepare_object_unit(connection, current, 1, 11, work_budget=5)
        assert connection.execute(select(jobs.jobs)).one() == before
        assert connection.scalar(text("SELECT count(*) FROM information_schema.columns "
            "WHERE table_schema=current_schema() AND table_name='console_board_reference_jobs' "
            "AND column_name='future_contract'")) == 1


def test_object_unit_holds_private_schema_stable_only_for_its_root_transaction(guarded):
    from sqlalchemy.exc import DBAPIError
    engine, _receipt = guarded
    ddl = text('ALTER TABLE console_board_reference_jobs ADD COLUMN concurrent_contract TEXT')
    with root(engine) as (connection, current):
        assert jobs.prepare_object_unit(connection, current, 1, 11, work_budget=1)['phase'] == 'DEFERRED'
        with engine.begin() as writer:
            writer.execute(text("SET LOCAL lock_timeout='250ms'"))
            with pytest.raises(DBAPIError) as error:
                with writer.begin_nested():
                    writer.execute(ddl)
            assert getattr(error.value.orig, 'sqlstate', None) == '55P03'
    with engine.begin() as writer:
        writer.execute(ddl)


def test_object_unit_resumes_one_paid_page_at_a_time(guarded):
    engine, receipt = guarded
    with root(engine) as (connection, current):
        for invalid in (True, 0, 1001):
            with pytest.raises(ValueError):
                jobs.prepare_object_unit(connection, current, 1, 11, work_budget=invalid)
        assert jobs.prepare_object_unit(connection, current, 1, 11, work_budget=1)['phase'] == 'DEFERRED'
        assert connection.execute(select(jobs.jobs)).first() is None
        start = jobs.prepare_object_unit(connection, current, 1, 11, work_budget=2)
        assert start['phase'] == 'STARTED' and start['state']['cursor'] == 0
        assert start['execution_id'] == receipt['execution_id']
    engine.dispose()
    cursors = []
    for _ in range(5):
        with root(engine) as (connection, current):
            step = jobs.prepare_object_unit(connection, current, 1, 11, work_budget=2)
            assert step['used'] == 2 and not step['reader_approved'] and not step['coverage_verified']
            if step['phase'] == 'OBJECTS_DONE':
                break
            assert step['phase'] == 'OBJECTS'
            cursors.append(step['state']['cursor'])
    assert cursors == [300, 301, 302]
    assert reference.result(step['state'])['total_bytes'] == 5
    with root(engine) as (connection, current):
        repeated = jobs.prepare_object_unit(connection, current, 1, 11, work_budget=100)
        assert repeated['phase'] == 'OBJECTS_DONE' and repeated['used'] == 1
        assert repeated['state'] == step['state']
        deferred = jobs.prepare_object_unit(connection, current, 1, 11,
                                            work_budget=1, compare_completed=True)
        assert deferred['phase'] == 'DEFERRED' and deferred['used'] == 1


@pytest.mark.parametrize('target', [(True,11), (1,0), (1,11,'unknown'), (1,), None])
def test_invalid_residual_target_rejected_before_queries(target):
    with pytest.raises(ValueError, match='Invalid board target'):
        jobs.residual_turn(None, {}, target, 5)


def test_task_turn_uses_live_receipt_and_guarded_task_unit(monkeypatch):
    from app import console_flight_board_task_jobs as tasks
    from app import console_source_raw_closure as closure
    receipt = {'execution_id': 'a' * 32}
    observed = []
    monkeypatch.setattr(raw, 'pending', lambda *_args: False)
    monkeypatch.setattr(jobs, 'inspect', lambda _connection: type('Catalog', (), {
        'has_table': lambda self, _name: False})())
    monkeypatch.setattr(closure, 'receipt', lambda *args: receipt)
    monkeypatch.setattr(tasks, 'guarded_prepare_unit',
        lambda *args, **kwargs: observed.append((args, kwargs)) or dict(
            phase='TASKS', used=3, coverage_verified=False, reader_approved=False))
    result = jobs._task_turn(object(), {'tenant_id': 'private'}, 1, 11, 7, 1.5)
    assert result['phase'] == 'TASKS' and result['used'] == 3
    args, options = observed[0]
    assert args[2:] == (1, 11, receipt)
    assert options == {'work_budget': 7, 'budget_seconds': 1.5, 'compare_completed': True}


def test_real_residual_root_reuses_covered_tasks_then_yields_to_live_change(guarded):
    from app import console_flight_board_task_epoch as task_epoch
    from app import console_flight_board_task_jobs as tasks
    from app import console_flight_board_task_verify as task_verification
    engine, _receipt = guarded
    with engine.begin() as connection:
        tasks.metadata.create_all(connection)
        task_verification.metadata.create_all(connection)
    with root(engine) as (connection, _current):
        task_epoch.install(connection)
    with engine.begin() as connection:
        connection.execute(text("INSERT INTO tasks VALUES (801,11,'RUNNING'),(802,22,'READY')"))
    from app import console_source_raw_closure as closure
    ack(engine)
    closure.request(engine, 1)
    assert drive(engine, limit=10)['closure_complete']
    for _ in range(8):
        with root(engine) as (connection, current):
            status = jobs.residual_turn(connection, current, (1, 11), 10)
        if status['phase'] == 'OBJECTS_DONE':
            break
        assert status['phase'] in ('STARTED', 'OBJECTS')
    else:
        pytest.fail('Object reference did not finish before task reference')
    with root(engine) as (connection, current):
        started = jobs.residual_turn(connection, current, (1, 11, 'tasks'), 10)
    # The guarded path already has task coverage from the source closure.
    assert started['phase'] == 'TASKS_STARTED' and started['used'] == 3
    with root(engine) as (connection, current):
        page = jobs.residual_turn(connection, current, (1, 11, 'tasks'), 10)
        assert not raw.pending(connection, 1)
    assert page['phase'] == 'TASKS_DRAIN' and 0 < page['used'] <= 10
    with engine.begin() as connection:
        connection.execute(text("UPDATE tasks SET state='READY' WHERE id=801"))
    with root(engine) as (connection, current):
        assert raw.pending(connection, 1)
        pending = jobs.residual_turn(connection, current, (1, 11, 'tasks'), 10)
    assert pending['phase'] == 'REPLAY_PENDING' and pending['used'] == 1
    assert not pending['reader_approved'] and not pending['coverage_verified']


def test_attempt_turn_shares_object_quota_and_never_advances_two_pages(monkeypatch):
    from app import console_flight_board_attempt_verify as verify
    args = None, {}, 1, 11
    calls = []
    monkeypatch.setattr(raw, 'pending', lambda *_: True)
    assert jobs._attempt_turn(*args, 2, 1.)['phase'] == 'DEFERRED'
    assert jobs._attempt_turn(*args, 6, 1.)['phase'] == 'REPLAY_PENDING'
    monkeypatch.setattr(raw, 'pending', lambda *_: False)
    status = dict(phase='OBJECTS_DONE', used=6, execution_id='a'*32)
    monkeypatch.setattr(jobs, 'prepare_object_unit', lambda *a, **kw: status)

    def step(*a, **kw):
        calls.append((a, kw['work_budget']))
        return dict(phase='ATTEMPTS_STARTED', used=5)

    monkeypatch.setattr(verify, 'prepare_unit', step)
    assert jobs._attempt_turn(*args, 6, 1.) == status
    assert not calls
    status['used'] = 1
    result = jobs._attempt_turn(*args, 6, 1.)
    assert calls == [((*args, 'a'*32), 5)]
    assert result['phase'] == 'ATTEMPTS_STARTED' and result['used'] == 6


def test_scope_receipt_reuses_selection_but_rechecks_live_anchor(guarded, monkeypatch):
    from app import console_source_raw_closure as closure
    engine, receipt = guarded
    original = closure.receipt
    reads = []

    def observe(*args):
        reads.append(1)
        return original(*args)

    monkeypatch.setattr(closure, 'receipt', observe)
    with root(engine) as (connection, current):
        result = jobs.residual_turn(connection, current, (1, 11), 10,
                                    _scope_receipt=receipt)
        assert result['phase'] == 'STARTED'
        assert len(reads) == 2  # before and after, no third receipt selection
        saved = connection.scalar(select(jobs.jobs.c.checkpoint_json))
    with engine.begin() as writer:
        writer.execute(text('UPDATE objects SET size_bytes = size_bytes+1 WHERE id=302'))
    with root(engine) as (connection, current):
        result = jobs.residual_turn(connection, current, (1, 11), 10,
                                    _scope_receipt=receipt)
        assert result['phase'] in ('CLOSURE_CHANGED', 'UNAVAILABLE')
        assert connection.scalar(select(jobs.jobs.c.checkpoint_json)) == saved


def test_residual_turn_preserves_root_and_restores_timeouts(guarded, monkeypatch):
    import time
    engine, _ = guarded
    settings = text("SELECT current_setting('statement_timeout'), current_setting('lock_timeout')")
    with root(engine) as (connection, current):
        connection.execute(text("SET LOCAL statement_timeout = '7s'"))
        connection.execute(text("SET LOCAL lock_timeout = '1s'"))
        before = connection.execute(settings).one()
        admission = connection.info['console_projection_budget']
        connection.info['console_projection_budget'] = (connection.get_transaction(), time.monotonic()+.005)
        assert jobs.residual_turn(connection, current, (1, 11), 40)['phase'] == 'UNAVAILABLE'
        connection.info['console_projection_budget'] = admission
        assert jobs.residual_turn(connection, current, (1, 11), 40)['phase'] == 'STARTED'
        assert connection.execute(settings).one() == before
        saved = connection.scalar(select(jobs.jobs.c.checkpoint_json))

        def moved(*args, **kwargs):
            raise originals.OriginalInputUnavailable('ORIGINAL_REFERENCE_SCOPE_CHANGED')

        monkeypatch.setattr(reference, 'admitted_page', moved)
        result = jobs.residual_turn(connection, current, (1, 11), 8)
        assert result['phase'] == 'UNAVAILABLE' and result['used'] == 8
        assert connection.execute(settings).one() == before
    with engine.begin() as writer:
        writer.execute(text('UPDATE objects SET size_bytes = size_bytes+1 WHERE id=302'))
    with root(engine) as (connection, current):
        result = jobs.residual_turn(connection, current, (1, 11), 8)
        assert result['phase'] == 'CLOSURE_CHANGED' and result['used'] == 1
    with engine.connect() as connection:
        assert connection.scalar(select(jobs.jobs.c.checkpoint_json)) == saved
