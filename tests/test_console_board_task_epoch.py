"""Experimental task signal remains opt-in and cannot approve a reader."""
import pytest
from sqlalchemy import text

from app import console_flight_board_task_epoch as task
from app import console_source_raw_epochs as raw
from test_console_source_raw_epochs import admitted, acknowledge_fixture, model, stamp
from test_cost_pricing_reads_postgres import pricing_postgres


def _table(engine):
    with engine.begin() as connection:
        connection.execute(text('''CREATE TABLE tasks (
            id bigint PRIMARY KEY, wave_id bigint NOT NULL, state varchar(16) NOT NULL)'''))


def test_task_hook_signals_owner_group_and_reparented_wave(model):
    engine, _tables = model
    _table(engine)
    with admitted(engine) as connection:
        assert task.install(connection) == {'installed': True, 'coverage': False}
        assert task.install(connection) == {'installed': True, 'coverage': False}
        raw.enroll(connection, 3, [('wave-objects', 11)])
    before1, before2, before3 = stamp(engine, 1), stamp(engine, 2), stamp(engine, 3)
    with engine.begin() as connection:
        connection.execute(text("INSERT INTO tasks VALUES (1,11,'READY')"))
    with engine.connect() as connection:
        assert not raw.unchanged(connection, before1)
        assert raw.unchanged(connection, before2)
        assert not raw.unchanged(connection, before3)
    acknowledge_fixture(engine, 1); acknowledge_fixture(engine, 3)
    before1, before2, before3 = stamp(engine, 1), stamp(engine, 2), stamp(engine, 3)
    with engine.begin() as connection:
        connection.execute(text("UPDATE tasks SET state='RUNNING' WHERE id=1"))
    with engine.connect() as connection:
        assert not raw.unchanged(connection, before1)
        assert raw.unchanged(connection, before2)
        assert not raw.unchanged(connection, before3)
    acknowledge_fixture(engine, 1); acknowledge_fixture(engine, 3)
    before1, before2 = stamp(engine, 1), stamp(engine, 2)
    with engine.begin() as connection:
        connection.execute(text('UPDATE tasks SET wave_id=22 WHERE id=1'))
    with admitted(engine) as connection:
        assert not raw.unchanged(connection, before1)
        assert not raw.unchanged(connection, before2)
        for source in (1, 2):
            assert ('tasks', 1) in {(row['kind'], row['identity_id'])
                                    for row in raw.change_page(connection, source, lock=False)}


def test_task_hook_requires_admission_and_preserves_disabled_trigger(model):
    engine, _tables = model
    _table(engine)
    with engine.begin() as connection:
        assert not task.ready(connection)
        with pytest.raises(raw.Unavailable, match='ADMISSION_REQUIRED'):
            task.install(connection)
    with admitted(engine) as connection:
        task.install(connection)
    with engine.begin() as connection:
        connection.execute(text('ALTER TABLE tasks DISABLE TRIGGER console_board_task_epoch_v1'))
    with admitted(engine) as connection:
        assert not task.ready(connection)
        with pytest.raises(raw.Unavailable, match='UNKNOWN_HOOK_PRESERVED'):
            task.install(connection)
    with engine.connect() as connection:
        assert connection.scalar(text("SELECT tgenabled FROM pg_trigger WHERE tgrelid='tasks'::regclass "
            "AND tgname='console_board_task_epoch_v1'")) == 'D'


def test_task_replay_is_separate_opt_in_and_requires_live_hook(model):
    engine, _tables = model
    _table(engine)
    dependencies = [('waves', 11), ('wave-objects', 11)]
    identities = [('tasks', 91)]
    with admitted(engine) as connection:
        with pytest.raises(ValueError):
            raw.enroll_and_replay(connection, 1, dependencies, identities)
        with pytest.raises(ValueError):
            raw.enroll_and_replay(connection, 1, dependencies, identities,
                                  experimental_attempts=True)
        with pytest.raises(raw.Unavailable, match='TASK_HOOK_NOT_READY'):
            raw.enroll_and_replay(connection, 1, dependencies, identities,
                                  experimental_tasks=True)
        assert not raw.pending(connection, 1)
    with admitted(engine) as connection:
        task.install(connection)
        result = raw.enroll_and_replay(connection, 1, dependencies, identities,
                                       experimental_tasks=True)
        assert result['replayed'] == 1 and result['matches'] is False
        assert ('tasks', 91) in {(row['kind'], row['identity_id'])
                                 for row in raw.change_page(connection, 1)}


def test_task_receipt_cannot_be_acknowledged_after_hook_is_disabled(model):
    engine, _tables = model
    _table(engine)
    with admitted(engine) as connection:
        task.install(connection)
    with engine.begin() as connection:
        connection.execute(text("INSERT INTO tasks VALUES (1,11,'READY')"))
    with admitted(engine) as connection:
        receipt = next(row for row in raw.change_page(connection, 1, lock=False)
                       if row['kind'] == 'tasks')
    with engine.begin() as connection:
        connection.execute(text('ALTER TABLE tasks DISABLE TRIGGER console_board_task_epoch_v1'))
    with admitted(engine) as connection:
        with pytest.raises(raw.Unavailable, match='RECEIPT_INCOMPATIBLE'):
            raw.acknowledge(connection, [receipt])
        assert raw.pending(connection, 1)
