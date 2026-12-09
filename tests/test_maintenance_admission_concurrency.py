"""Ordinary work coexists, but maintenance still fences every admission."""
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier, Event
from types import SimpleNamespace

import pytest
from sqlalchemy import event, select
from sqlalchemy.exc import DBAPIError, OperationalError

from app import maintenance as m
from test_maintenance_postgres import postgres, acknowledge
from test_console_read_models_postgres import postgres as projection_postgres
from test_console_read_models import obj


def test_slow_shared_claim_does_not_serialize_other_admissions_or_acknowledgements(postgres):
    token = m.admit(postgres, 'previous-unit')
    with ThreadPoolExecutor(max_workers=2) as pool:
        with postgres.begin() as claim:
            assert not m.locked_control(claim, shared=True)['active']
            new = pool.submit(m.admit, postgres, 'console-consolidator')
            finished = pool.submit(m.finish, postgres, token, 'previous-unit')
            # Holding the claim's transaction open used to block BOTH calls.
            admitted = new.result(timeout=3)
            assert admitted
            finished.result(timeout=3)
            with postgres.connect() as c:
                assert list(c.scalars(select(m.operations.c.id))) == [admitted]
    m.finish(postgres, admitted, 'console-consolidator')


def test_shared_fence_blocks_even_non_key_maintenance_control_updates(postgres):
    with postgres.begin() as claim:
        m.locked_control(claim, shared=True)
        with pytest.raises(OperationalError) as error:
            with postgres.begin() as writer:
                writer.exec_driver_sql("SET LOCAL lock_timeout='100ms'")
                writer.execute(m.control.update().where(m.control.c.id == 1).values(active=True))
        assert error.value.orig.sqlstate == '55P03'
    assert not m.is_active(postgres)


def test_old_repeatable_read_snapshot_cannot_admit_using_stale_normal_state(postgres):
    with postgres.connect().execution_options(isolation_level='REPEATABLE READ') as c:
        with c.begin():
            assert c.scalar(select(m.control.c.active).where(m.control.c.id == 1)) is False
            m.enter(postgres, actor='test', reason='snapshot predates barrier')
            with pytest.raises(DBAPIError) as error:
                m.locked_control(c, shared=True)
            assert error.value.orig.sqlstate == '40001'
    assert m.admit(postgres, 'late-unit') is None


def test_missing_durable_history_never_permits_a_shared_admission(postgres):
    with postgres.begin() as c:
        m.runs.drop(c)
    with pytest.raises(DBAPIError) as error:
        m.admit(postgres, 'must-stay-blocked')
    assert error.value.orig.sqlstate == '42P01'
    with postgres.connect() as c:
        assert not list(c.scalars(select(m.operations.c.id)))


def test_existing_normal_status_is_observational_without_row_lock_or_writes(postgres):
    statements = []

    def collect(_connection, _cursor, sql, *_args):
        statements.append(' '.join(sql.lower().split()))

    event.listen(postgres, 'before_cursor_execute', collect)
    try:
        value = m.status(postgres, inspect_work=False)
    finally:
        event.remove(postgres, 'before_cursor_execute', collect)
    assert value['state'] == 'NORMAL' and not value['quiescent']
    assert statements and all(sql.startswith('select ') and 'for update' not in sql and 'for share' not in sql
                              for sql in statements)


def test_normal_status_domain_inspection_does_not_hold_the_maintenance_barrier(postgres):
    reading, release = Event(), Event()
    token = m.admit(postgres, 'previous-unit')

    def delayed_status(_connection, _cursor, sql, *_args):
        if ' '.join(sql.lower().split()).startswith('select 1 from tasks '):
            reading.set()
            assert release.wait(8)

    def progress_and_enter():
        new = m.admit(postgres, 'console-consolidator')
        assert new
        m.finish(postgres, token, 'previous-unit')
        m.finish(postgres, new, 'console-consolidator')
        return m.enter(postgres, actor='test', reason='enter during slow normal status')

    event.listen(postgres, 'before_cursor_execute', delayed_status)
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            status = pool.submit(m.status, postgres, inspect_work=False)
            try:
                assert reading.wait(5)
                entered = pool.submit(progress_and_enter).result(timeout=3)
                assert entered['active']
            finally:
                release.set()
            old_view = status.result(timeout=3)
    finally:
        release.set()
        event.remove(postgres, 'before_cursor_execute', delayed_status)
    # A response started before enter may be stale, but cannot attest quiescence
    # or release the actual barrier. Its next refresh reads the active state.
    assert not old_view['active'] and not old_view['quiescent']
    assert m.admit(postgres, 'late-unit') is None
    acknowledge(postgres)
    assert m.status(postgres, inspect_work=False)['quiescent']


@pytest.mark.parametrize('seeded', [False, True])
def test_concurrent_first_worker_admissions_atomically_initialize_participant(postgres, seeded):
    if not seeded:
        with postgres.begin() as c:
            c.execute(m.control.delete())
    start = Barrier(4)

    def admit(_n):
        start.wait(timeout=5)
        return m.admit(postgres, 'raikou-ko', worker=True)

    with ThreadPoolExecutor(max_workers=4) as pool:
        tokens = list(pool.map(admit, range(4)))
    assert len(set(tokens)) == 4 and all(tokens)
    with postgres.connect() as c:
        assert list(c.scalars(select(m.participants.c.component))) == ['raikou-ko']
        assert set(c.scalars(select(m.operations.c.id))) == set(tokens)
    m.enter(postgres, actor='test', reason='concurrent workers')
    acknowledge(postgres)
    assert not m.status(postgres, inspect_work=False)['quiescent']
    for token in tokens:
        m.finish(postgres, token, 'raikou-ko', worker=True)
    assert m.status(postgres, inspect_work=False)['quiescent']


def test_actual_root_commits_and_acknowledges_while_unrelated_shared_claim_remains_open(projection_postgres):
    from app import console_read_models as rm
    db = projection_postgres
    with db.begin() as c:
        obj(c, identity=1)
    rm.start_bootstrap(db)

    def prepare_object():
        # Initial empty metadata catalogs may consume turns before objects.
        for _ in range(100):
            result = rm.consume(db, batch_size=20)
            with db.connect() as c:
                if c.execute(select(rm.ledger.c.entity_id).where(rm.ledger.c.entity_type == 'objects')).first():
                    return result
        pytest.fail('Real Root never reached the object catalog')

    with ThreadPoolExecutor(max_workers=1) as pool:
        with db.begin() as slow_claim:
            m.locked_control(slow_claim, shared=True)
            result = pool.submit(prepare_object).result(timeout=15)
            assert result['processed'] > 0
            with db.connect() as c:
                assert not list(c.scalars(select(m.operations.c.id)))
                assert c.execute(select(rm.ledger.c.entity_id).where(rm.ledger.c.entity_type == 'objects')).first()
    # Same Root, no extra writer or token bypass; once active it does no work.
    with db.begin() as c:
        c.execute(m.control.update().where(m.control.c.id == 1).values(active=True, state='DRAINING'))
        before = list(c.execute(select(rm.ledger)))
    assert rm.consume(db, batch_size=20)['state'] == 'PAUSED'
    with db.connect() as c:
        assert list(c.execute(select(rm.ledger))) == before
        assert not list(c.scalars(select(m.operations.c.id)))


@pytest.mark.parametrize('claim', ['task', 'discovery', 'continuous', 'http-task'])
def test_real_claim_entrypoints_request_shared_fence_and_refuse_active_maintenance(monkeypatch, claim):
    from app import main, real_worker
    connection, calls = object(), []

    def fence(c, *, shared=False):
        assert c is connection
        calls.append(shared)
        return {'active': True}

    monkeypatch.setattr(m, 'locked_control', fence)
    session = SimpleNamespace(connection=lambda: connection, rollback=lambda: None)
    if claim == 'task':
        assert real_worker.claim_task(session, 300) is None
    elif claim == 'discovery':
        assert real_worker.claim_discovery_job(session, 300) is None
    elif claim == 'continuous':
        assert real_worker.claim_continuous_transfer_batch(session, None, None, None) == []
    else:
        assert main.claim_task(None, session) is None
    assert calls == [True]
