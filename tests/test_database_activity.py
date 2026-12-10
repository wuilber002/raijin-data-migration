"""Database labels are bounded, private-data free and transaction-local."""
import json
import time
from concurrent.futures import ThreadPoolExecutor
import pytest
from sqlalchemy import create_engine,text
from sqlalchemy.orm import Session
from app import database_activity as activity,main
from test_maintenance_postgres import postgres


@pytest.mark.parametrize('role,expected',[
    (None,'web-api'),('raiju','raiju'),('transfer','raiju'),('all','worker-all'),
    ('raikou-shin','raikou-shin'),('raikou-kei','raikou-kei'),('private-secret','unknown'),
])
def test_startup_name_never_uses_free_form_worker_identity(role,expected):
    assert activity.startup_component(dict(RAIJIN_WORKER_ROLE=role,RAIJIN_WORKER_ID='private-secret'))==expected


def test_sqlite_is_inert_and_unknown_stage_is_rejected():
    with Session(create_engine('sqlite://')) as session:
        activity.mark(session,'raikou-shin','replan')
        assert not session.in_transaction() and not session.info
        with pytest.raises(ValueError):activity.mark(session,'raikou-shin','private-secret')


def test_labels_follow_commits_rollback_and_do_not_leak_through_pool(postgres):
    with postgres.connect() as connection:
        original=connection.scalar(text("SELECT current_setting('application_name')"));connection.rollback()
        with Session(bind=connection) as session:
            activity.mark(session,'raikou-shin','replan')
            assert session.scalar(text("SELECT current_setting('application_name')"))=='raikou-shin:replan'
            session.commit()
            assert connection.scalar(text("SELECT current_setting('application_name')"))==original
            connection.rollback()
            assert session.scalar(text("SELECT current_setting('application_name')"))=='raikou-shin:replan'
            activity.mark(session,'raikou-shin','materialize')
            assert session.scalar(text("SELECT current_setting('application_name')"))=='raikou-shin:materialize'
            session.rollback()
        assert connection.scalar(text("SELECT current_setting('application_name')"))==original


def test_real_blocker_graph_has_allowlisted_component_stage_not_arbitrary_names(postgres):
    with postgres.begin() as c:
        c.execute(text('CREATE TABLE activity_fixture(id integer PRIMARY KEY,value integer)'))
        c.execute(text('INSERT INTO activity_fixture VALUES (29,0)'))
    with Session(postgres) as blocker,postgres.connect() as waiter,postgres.connect() as unknown:
        activity.mark(blocker,'raikou-shin','replan')
        blocker.execute(text('SELECT id FROM activity_fixture WHERE id=29 FOR UPDATE'))
        blocker_pid=blocker.scalar(text('SELECT pg_backend_pid()'))
        waiter.execute(text("SELECT set_config('application_name','raikou-kei',true)"))
        waiter.execute(text("SET LOCAL statement_timeout='8s'"))
        waiter_pid=waiter.scalar(text('SELECT pg_backend_pid()'))
        unknown.execute(text("SELECT set_config('application_name','raikou-shin:replan:private-secret',true)"))
        unknown_pid=unknown.scalar(text('SELECT pg_backend_pid()'))
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending=pool.submit(waiter.execute,text('UPDATE activity_fixture SET value=1 WHERE id=29'))
            try:
                deadline=time.monotonic()+4
                while time.monotonic()<deadline:
                    with postgres.connect() as check:
                        if blocker_pid in check.scalar(text('SELECT pg_blocking_pids(:pid)'),dict(pid=waiter_pid)):break
                    time.sleep(.02)
                else:pytest.fail('Waiter did not block')
                with Session(postgres) as capture:result=main.postgres_diagnostic_snapshot(capture)
                rows={r['pid']:r for r in result['queries']['blocking_sessions']}
                assert rows[blocker_pid]['component']=='raikou-shin'
                assert rows[blocker_pid]['stage']=='replan'
                assert rows[waiter_pid]['component']=='raikou-kei'
                assert rows[waiter_pid]['stage'] is None
                assert blocker_pid in rows[waiter_pid]['blocked_by']
                assert rows[unknown_pid]['component'] is None and rows[unknown_pid]['stage'] is None
                assert 'private-secret' not in json.dumps(result,default=str)
                assert 'application_name' not in rows[unknown_pid]
            finally:
                blocker.rollback();pending.result(timeout=8);waiter.rollback()
