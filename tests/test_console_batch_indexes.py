"""Explicit online index preparation, with no activation or automatic repair."""

import importlib.util
from pathlib import Path
import sys
from uuid import uuid4

import pytest
from sqlalchemy import event, insert, select, text
from sqlalchemy.exc import DBAPIError

from app import main, maintenance, console_batch_indexes as policy
from app import console_read_models as rm, console_batch_recovery as recovery
from test_console_batch_driver import prepared, isolated_database_advisory_key
from test_restored_transfer_priority import session


@pytest.fixture(autouse=True)
def isolated_build_advisory_key(monkeypatch):
    # Disposable schemas do not isolate database-wide advisory locks when
    # this module runs beside other suites. Preserve the real lock semantics.
    monkeypatch.setattr(policy, 'BUILD_LOCK_ID', uuid4().int % 2**63)


@pytest.mark.parametrize('flag', ['valid','ready','live','full'])
def test_incomplete_or_invalid_indexes_never_pass_preflight(flag):
    entry = dict(column_names=['attempt_id','id'], **{flag:False})
    assert not policy.complete_index(entry, ['attempt_id','id'])


def test_catalog_inspection_is_read_only_and_does_not_install_or_activate(session):
    value = prepared(session)
    with value.engine.begin() as connection:
        before = dict(rm.state(connection))
    with value.engine.begin() as connection:
        if connection.dialect.name == 'postgresql':
            connection.execute(text('SET TRANSACTION READ ONLY'))
        assert policy.report(connection)['ready']
        assert dict(rm.state(connection)) == before


def postgres(session):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL concurrent DDL')
    return prepared(session)


def drop_test_indexes(connection):
    for name in ('batch_test_result_owner','batch_test_attempt_owner','batch_test_wave_owner','ix_console_batch_ref_object'):
        connection.execute(text('DROP INDEX '+name))


def test_online_prepare_builds_only_approved_indexes_is_repeatable_and_preserves_controls(session):
    value = postgres(session)
    with value.engine.begin() as connection:
        drop_test_indexes(connection)
        before = dict(rm.state(connection))
    commands = []
    def record(_c,_cu,sql,*_):
        commands.append(sql)
    event.listen(value.engine, 'before_cursor_execute', record)
    try:
        first = policy.prepare(value.engine, confirmed=True, timeout_seconds=60)
        again = policy.prepare(value.engine, confirmed=True, timeout_seconds=60)
    finally:
        event.remove(value.engine, 'before_cursor_execute', record)
    assert first['ready'] and again == first
    ddl = [sql for sql in commands if sql.startswith('CREATE INDEX')]
    assert len(ddl) == 4 and all(sql.startswith('CREATE INDEX CONCURRENTLY ') for sql in ddl)
    assert not any('DROP ' in sql.upper() or 'ALTER TABLE' in sql.upper() for sql in commands)
    with value.engine.connect() as connection:
        assert dict(rm.state(connection)) == before
        assert connection.execute(select(maintenance.operations).limit(1)).first() is None
        assert connection.execute(select(recovery.references).limit(1)).first() is None


def test_name_conflict_refuses_all_builds_and_does_not_drop_or_replace_user_index(session):
    value = postgres(session)
    with value.engine.begin() as connection:
        drop_test_indexes(connection)
        connection.execute(text('CREATE INDEX ix_console_batch_wave_owner ON waves(id)'))
    commands = []
    def record(_c,_cu,sql,*_):
        commands.append(sql.upper())
    event.listen(value.engine, 'before_cursor_execute', record)
    try:
        with pytest.raises(ValueError, match='name exists'):
            policy.prepare(value.engine, confirmed=True, timeout_seconds=60)
    finally:
        event.remove(value.engine, 'before_cursor_execute', record)
    assert not any('CREATE INDEX' in sql or 'DROP INDEX' in sql for sql in commands)
    with value.engine.connect() as connection:
        assert any(i['name']=='ix_console_batch_wave_owner' and i['column_names']==['id']
                   for i in policy.indexes(connection, 'waves'))


def test_invalid_interrupted_concurrent_index_is_not_accepted_or_automatically_removed(session):
    value = postgres(session)
    with value.engine.begin() as connection:
        connection.execute(text('DROP INDEX batch_test_result_owner'))
        connection.execute(insert(main.RestoreObjectResult), dict(
            id=100, attempt_id=1, object_id=1, task_status='PENDING', error_code='', error_message=''))
    with value.engine.begin() as held:
        held.execute(text("UPDATE restore_object_results SET error_code='held' WHERE id=100"))
        with value.engine.connect().execution_options(isolation_level='AUTOCOMMIT') as builder:
            builder.exec_driver_sql("SET lock_timeout='150ms'")
            with pytest.raises(DBAPIError):
                builder.exec_driver_sql('CREATE INDEX CONCURRENTLY ix_console_batch_result_owner ON restore_object_results(attempt_id,id)')
            builder.exec_driver_sql('RESET lock_timeout')
    with value.engine.begin() as connection:
        entry = next(i for i in policy.indexes(connection, 'restore_object_results') if i['name']=='ix_console_batch_result_owner')
        assert not entry['valid']
        with pytest.raises(ValueError, match='approved restore_object_results owner/ID index'):
            recovery.validate_indexes(connection)
        assert not policy.report(connection)['ready']
    with pytest.raises(ValueError, match='name exists'):
        policy.prepare(value.engine, confirmed=True, timeout_seconds=60)


def test_maintenance_and_second_builder_refuse_before_ddl(session):
    value = postgres(session)
    with value.engine.connect().execution_options(isolation_level='AUTOCOMMIT') as held:
        assert held.scalar(text('SELECT pg_try_advisory_lock(:key)'), {'key':policy.BUILD_LOCK_ID})
        try:
            with pytest.raises(RuntimeError, match='Another Batch index preparation'):
                policy.prepare(value.engine, confirmed=True, timeout_seconds=60)
        finally:
            held.execute(text('SELECT pg_advisory_unlock(:key)'), {'key':policy.BUILD_LOCK_ID})
    entered = maintenance.enter(value.engine, actor='local-test', reason='Index prepare barrier')
    with pytest.raises(rm.ProjectionUnavailable, match='manutenção'):
        policy.prepare(value.engine, confirmed=True, timeout_seconds=60)
    assert maintenance.status(value.engine)['execution_id'] == entered['execution_id']


@pytest.mark.parametrize('confirmed,timeout', [(False,60),(True,0),(True,7201),(True,True)])
def test_confirmation_and_budget_are_checked_before_connecting(session, confirmed, timeout):
    with pytest.raises(ValueError, match='confirmation and timeout'):
        policy.prepare(session.bind, confirmed=confirmed, timeout_seconds=timeout)


def test_cli_requires_explicit_confirmation_before_importing_engine(monkeypatch):
    spec = importlib.util.spec_from_file_location('batch_index_cli', Path('scripts/prepare-console-batch-indexes.py'))
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    monkeypatch.setattr(sys, 'argv', ['prepare-console-batch-indexes.py','prepare'])
    with pytest.raises(SystemExit) as error:
        module.main()
    assert error.value.code == 2
