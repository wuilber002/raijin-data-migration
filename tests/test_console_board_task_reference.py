"""Independent task pages remain private and explicitly unfenced."""
import pytest
from sqlalchemy import select, text, update

from app import main
from app import console_flight_board_task_jobs as jobs
from app import console_flight_board_task_reference as reference
from app import console_source_completion_originals as originals
from app import console_source_raw_epochs as raw
from test_console_flight_board_inputs import seed
from test_console_pipeline_statistics import pipeline_postgres
from test_console_read_models import settle
from test_console_source_raw_preparation import root
from test_cost_pricing_reads_postgres import pricing_postgres


def _tasks(factory, waves):
    with factory.begin() as session:
        rows = [
            main.Task(wave_id=waves[0], kind='RESTORE', state='READY'),
            main.Task(wave_id=waves[1], kind='RESTORE', state='FAILED'),
            main.Task(wave_id=waves[0], kind='TRANSFER_CONTINUOUS', state='RUNNING'),
        ]
        session.add_all(rows)
        session.flush()
        return [row.id for row in rows]


def test_task_original_pages_resume_and_ignore_foreign_wave(pipeline_postgres):
    engine, factory, _project, source = pipeline_postgres
    waves, _objects, _at = seed(factory, source)
    identities = _tasks(factory, waves)
    generation, execution = 'a' * 32, 'b' * 32
    with engine.begin() as connection:
        state = reference.admitted_start(connection, source, waves[0])
        rows = reference.admitted_page(connection, source, waves[0], 0,
                                       ceiling=state['ceiling'], limit=2)
        state = reference.advance(state, rows, 2)
        checkpoint = reference.encode_checkpoint(state, generation=generation, execution_id=execution)
    engine.dispose()
    state = reference.decode_checkpoint(checkpoint, generation=generation,
                                        execution_id=execution, wave_id=waves[0])
    while not state['done']:
        with engine.begin() as connection:
            rows = reference.admitted_page(connection, source, waves[0], state['cursor'],
                                           ceiling=state['ceiling'], limit=2)
            state = reference.advance(state, rows, 2)
    assert reference.result(state) == {'latest_task_id': identities[-1], 'latest_task_state': 'RUNNING'}
    assert not any(key in state for key in ('verified', 'coverage_verified', 'reader_approved'))
    with pytest.raises(ValueError):
        reference.decode_checkpoint(checkpoint.replace('"protocol":1', '"protocol":1,"protocol":1'),
                                    generation=generation, execution_id=execution, wave_id=waves[0])


def test_task_checkpoint_is_atomic_bounded_and_detects_projection_change_without_approval(pipeline_postgres, monkeypatch):
    engine, factory, _project, source = pipeline_postgres
    waves, _objects, _at = seed(factory, source)
    identities = _tasks(factory, waves)
    settle(engine)
    with engine.begin() as connection:
        jobs.metadata.create_all(connection)
    execution = 'd' * 32
    with root(engine) as (connection, current):
        nested = connection.begin_nested()
        jobs.start(connection, current, source, waves[0], execution)
        nested.rollback()
        assert connection.execute(select(jobs.jobs)).first() is None
        started = jobs.prepare_unit(connection, current, source, waves[0], execution, work_budget=2)
        assert started['phase'] == 'TASKS_STARTED' and started['used'] == 2
        before = connection.scalar(select(jobs.jobs.c.checkpoint_json))
        with pytest.raises(raw.Unavailable, match='CONFLICT_PRESERVED'):
            jobs.start(connection, current, source, waves[0], 'e' * 32)
        with pytest.raises(originals.OriginalInputUnavailable, match='BYTE_ADMISSION'):
            jobs.advance(connection, current, source, waves[0], execution,
                         limit=2, max_bytes=originals.ROW_BYTES)
        assert connection.scalar(select(jobs.jobs.c.checkpoint_json)) == before
    phases = []
    for _ in range(10):
        with root(engine) as (connection, current):
            step = jobs.prepare_unit(connection, current, source, waves[0], execution, work_budget=3)
        phases.append(step['phase'])
        if step['phase'] == 'TASKS_DONE':
            break
    else:
        pytest.fail('Task reference did not finish')
    with root(engine) as (connection, current):
        matching = jobs.prepare_unit(connection, current, source, waves[0], execution,
                                     work_budget=2, compare_completed=True)
        assert matching['phase'] == 'TASKS_COMPARED' and matching['comparison']['agreement']
        assert not matching['reader_approved'] and not matching['coverage_verified']
        assert matching['comparison']['not_compared'] == ['objects', 'attempts', 'lane', 'forecast']
    with factory.begin() as session:
        session.get(main.Task, identities[-1]).state = 'SUCCEEDED'
    settle(engine)
    with root(engine) as (connection, current):
        changed = jobs.compare(connection, current, source, waves[0], execution)
        assert not changed['agreement'] and changed['different_fields'] == ['latest_task_state']
        assert not changed['reader_approved'] and not changed['coverage_verified']
        monkeypatch.setattr(jobs.board_jobs, '_guarded',
            lambda connection, current, source, receipt, operation:
                operation(receipt['execution_id'], '9' * 64))
        monkeypatch.setattr(jobs.board_jobs, '_read', lambda *args, **kwargs: object())
        monkeypatch.setattr(jobs.board_jobs, '_decode', lambda *args, **kwargs: {'done': True})
        receipt = {'execution_id': 'e' * 32}
        deferred = jobs.guarded_prepare_unit(connection, current, source, waves[0], receipt,
                                             work_budget=2)
        assert deferred['phase'] == 'DEFERRED' and deferred['required'] == 3
        assert connection.scalar(select(jobs.jobs.c.execution_id)) == execution
        restarted = jobs.guarded_prepare_unit(connection, current, source, waves[0], receipt,
                                              work_budget=3)
        assert restarted['phase'] == 'TASKS_RESTARTED' and restarted['used'] == 3
        assert restarted['restarted_from_execution'] == execution
        assert connection.scalar(select(jobs.jobs.c.execution_id)) == receipt['execution_id']


def test_task_storage_preserves_future_schema(pipeline_postgres):
    engine, factory, _project, source = pipeline_postgres
    waves, _objects, _at = seed(factory, source)
    _tasks(factory, waves)
    with engine.begin() as connection:
        jobs.metadata.create_all(connection)
        connection.execute(text('ALTER TABLE console_board_task_reference_jobs ADD COLUMN future_contract TEXT'))
    with root(engine) as (connection, current):
        with pytest.raises(raw.Unavailable, match='SCHEMA_INCOMPATIBLE'):
            jobs.prepare_unit(connection, current, source, waves[0], 'f' * 32, work_budget=2)
        assert connection.scalar(text("SELECT count(*) FROM information_schema.columns "
            "WHERE table_schema=current_schema() AND table_name='console_board_task_reference_jobs' "
            "AND column_name='future_contract'")) == 1
