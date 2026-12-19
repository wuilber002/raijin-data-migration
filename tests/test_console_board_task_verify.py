"""Enrolled task two-pass comparison remains private and unapproved."""
import pytest
from sqlalchemy import select, text

from app import console_flight_board_task_epoch as task_epoch
from app import console_flight_board_task_jobs as jobs
from app import console_flight_board_task_verify as verify
from app import console_source_raw_epochs as raw
from app import main
from test_console_board_task_reference import _tasks
from test_console_flight_board_inputs import seed
from test_console_pipeline_statistics import pipeline_postgres
from test_console_read_models import settle
from test_console_source_raw_preparation import root
from test_console_source_raw_replay import drain
from test_cost_pricing_reads_postgres import pricing_postgres


def test_task_two_pass_replays_changes_and_never_approves_reader(pipeline_postgres):
    engine, factory, _project, source = pipeline_postgres
    waves, _objects, _at = seed(factory, source)
    identities = _tasks(factory, waves)
    settle(engine)
    with engine.begin() as connection:
        jobs.metadata.create_all(connection)
        verify.metadata.create_all(connection)
    execution = '7' * 32
    with root(engine) as (connection, current):
        raw.prepare(connection)
        raw.prime_groups(connection, [('wave-objects', wave) for wave in waves])
        raw.install(connection)
        task_epoch.install(connection)
        assert verify.prepare_unit(connection, current, source, waves[0], execution,
                                   work_budget=4)['phase'] == 'DEFERRED'
        started = verify.prepare_unit(connection, current, source, waves[0], execution,
                                      work_budget=5)
        assert started['phase'] == 'TASKS_STARTED' and started['used'] == 5
    replay_seen = False
    for _ in range(20):
        with root(engine) as (connection, current):
            step = verify.prepare_unit(connection, current, source, waves[0], execution,
                                       work_budget=4)
            assert 0 < step['used'] <= 4
            if step['phase'] == 'REPLAY_PENDING':
                replay_seen = True
                assert any(row['kind'] == 'tasks'
                           for row in raw.change_page(connection, source, lock=False))
        if step['phase'] == 'REPLAY_PENDING':
            assert drain(engine, limit=12) >= 1
        elif step['phase'] == 'TASKS_DRAIN':
            break
    else:
        pytest.fail('First task pass did not finish')
    assert replay_seen
    drain(engine, limit=12)
    with root(engine) as (connection, current):
        second = verify.prepare_unit(connection, current, source, waves[0], execution,
                                     work_budget=3)
        assert second['phase'] == 'TASK_VERIFY_STARTED' and second['used'] == 3
    for _ in range(20):
        with root(engine) as (connection, current):
            result = verify.prepare_unit(connection, current, source, waves[0], execution,
                                         work_budget=3)
        if result['phase'] == 'TASKS_COMPARED':
            assert result['comparison']['agreement']
            assert result['projection']['agreement']
            assert not result['coverage_verified'] and not result['reader_approved']
            break
    else:
        pytest.fail('Second task pass did not finish')
    with factory.begin() as session:
        session.get(main.Task, identities[-1]).state = 'SUCCEEDED'
    with root(engine) as (connection, current):
        with pytest.raises(raw.Unavailable, match='VERIFY_CHANGED'):
            verify.compare(connection, current, source, waves[0], execution)
        assert raw.pending(connection, source)
    assert drain(engine, limit=12) >= 1
    with root(engine) as (connection, current):
        restarted = verify.restart_changed(connection, current, source, waves[0], execution,
                                           work_budget=2)
        assert restarted['used'] == 2
    for _ in range(20):
        with root(engine) as (connection, current):
            page = verify.advance(connection, current, source, waves[0], execution,
                                  work_budget=2)
        if page['state']['done']:
            break
    else:
        pytest.fail('Restarted task verification did not finish')
    with root(engine) as (connection, current):
        mismatch = verify.compare(connection, current, source, waves[0], execution)
        projection = jobs.compare(connection, current, source, waves[0], execution,
                                  enroll_tasks=True)
        assert not mismatch['agreement'] and not mismatch['reader_approved']
        assert not projection['agreement'] and projection['different_fields'] == ['latest_task_state']
        assert connection.scalar(select(jobs.jobs.c.enroll_tasks)) is True


def test_task_verifier_preserves_future_schema(pipeline_postgres):
    engine, factory, _project, source = pipeline_postgres
    waves, _objects, _at = seed(factory, source)
    _tasks(factory, waves)
    settle(engine)
    with engine.begin() as connection:
        jobs.metadata.create_all(connection)
        verify.metadata.create_all(connection)
        connection.execute(text(
            'ALTER TABLE console_board_task_verifications ADD COLUMN future_contract TEXT'))
    with root(engine) as (connection, current):
        with pytest.raises(raw.Unavailable, match='SCHEMA_INCOMPATIBLE'):
            verify.prepare_unit(connection, current, source, waves[0], '8' * 32,
                                work_budget=5)
        assert connection.scalar(text("SELECT count(*) FROM information_schema.columns "
            "WHERE table_schema=current_schema() AND table_name='console_board_task_verifications' "
            "AND column_name='future_contract'")) == 1
