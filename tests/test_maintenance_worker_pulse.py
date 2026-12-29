"""Cooperative maintenance liveness without provider calls or full inventories."""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine, delete, event, select, text, update
from sqlalchemy.orm import Session, sessionmaker

from app import maintenance as m
from test_maintenance_postgres import postgres


@pytest.fixture(params=['sqlite', 'postgres'])
def database(request):
    if request.param == 'postgres':
        return request.getfixturevalue('postgres')
    engine = create_engine('sqlite+pysqlite:///:memory:')
    m.metadata.create_all(engine)
    with engine.begin() as connection:
        for sql in (
            'CREATE TABLE runtime_settings (id INTEGER PRIMARY KEY, continuous_transfer_drain_requested BOOLEAN, deep_audit_queue_paused BOOLEAN)',
            'INSERT INTO runtime_settings VALUES (1, false, false)',
            'CREATE TABLE tasks (id BIGINT PRIMARY KEY, state TEXT)',
            'CREATE TABLE transfer_queue_items (id BIGINT PRIMARY KEY, state TEXT)',
            'CREATE TABLE discovery_jobs (id BIGINT PRIMARY KEY, state TEXT)',
        ):
            connection.execute(text(sql))
        m.locked_control(connection)
    request.addfinalizer(engine.dispose)
    return engine


@pytest.fixture
def clock(monkeypatch):
    value = SimpleNamespace(tick=0)
    start = datetime(2026, 12, 29, tzinfo=timezone.utc)
    monkeypatch.setattr(m, '_pulse_clock', lambda: value.tick)
    monkeypatch.setattr(m, 'now', lambda: start+timedelta(seconds=value.tick))
    return value


def participant(engine, component='raiju'):
    with engine.connect() as connection:
        row = dict(connection.execute(select(m.participants).where(
            m.participants.c.component == component)).mappings().one())
    row['last_seen_at'] = row['last_seen_at'].replace(tzinfo=timezone.utc)
    return row


def run_body(engine, monkeypatch, body, role='raiju'):
    monkeypatch.setitem(globals(), 'SessionLocal', sessionmaker(bind=engine))
    def work(role='raiju'):
        return body()
    return m.guarded_worker(work)(role)


@pytest.mark.parametrize('role', ['raiju', 'transfer', 'all'])
def test_pulse_is_throttled_and_never_claims_a_safe_boundary(database, clock, monkeypatch, role):
    def body():
        before = participant(database)
        with Session(database) as current:
            assert not m.worker_pulse(current)
            clock.tick = 14
            assert not m.worker_pulse(current)
            clock.tick = 15
            assert m.worker_pulse(current)
            current.commit()
            clock.tick = 16
            assert not m.worker_pulse(current)
        after = participant(database)
        assert after['last_seen_at'] == before['last_seen_at']+timedelta(seconds=15)
        assert {k: v for k, v in after.items() if k != 'last_seen_at'} == {
            k: v for k, v in before.items() if k != 'last_seen_at'}
        with database.connect() as connection:
            assert len(connection.execute(select(m.operations)).all()) == 1
        assert after['state'] == 'BUSY'
        with ThreadPoolExecutor(max_workers=1) as executor:
            assert not executor.submit(m.worker_pulse, None).result(timeout=2)
    run_body(database, monkeypatch, body, role)
    assert participant(database)['state'] == 'IDLE'
    assert m._worker_execution.get() is None
    with Session(database) as current:
        assert not m.worker_pulse(current)


def test_active_maintenance_keeps_old_generation_busy_until_real_finish(database, clock, monkeypatch):
    def body():
        old = participant(database)
        entered = m.enter(database, actor='test-only', reason='barrier proof')
        for component in m.COMPONENTS:
            if component != 'raiju':
                assert m.admit(database, component, worker=True) is None
        clock.tick = 15
        with Session(database) as current:
            assert m.worker_pulse(current)
            current.commit()
        actual = participant(database)
        assert actual['generation'] == old['generation'] < entered['generation']
        assert actual['state'] == 'BUSY'
        status = m.status(database, inspect_work=False)
        assert not status['quiescent']
        assert next(r['state'] for r in status['checkpoints'] if r['component'] == 'raiju') == 'WORKING'
    run_body(database, monkeypatch, body)
    assert participant(database)['state'] == 'HELD'
    assert m.status(database, inspect_work=False)['quiescent']


@pytest.mark.parametrize('damage', ['process', 'generation', 'held', 'idle', 'protocol', 'token', 'operation_owner'])
def test_pulse_cannot_relabel_missing_or_replaced_ownership(database, clock, monkeypatch, damage):
    def body():
        before = participant(database)
        with database.begin() as connection:
            if damage == 'token':
                connection.execute(delete(m.operations))
            elif damage == 'operation_owner':
                connection.execute(update(m.operations).values(process_id='another-process'))
            else:
                change = {
                    'process': dict(process_id='another-process'),
                    'generation': dict(generation=99),
                    'held': dict(state='HELD'),
                    'idle': dict(state='IDLE'),
                    'protocol': dict(protocol=0),
                }[damage]
                connection.execute(update(m.participants).values(**change))
        clock.tick = 15
        with Session(database) as current:
            assert not m.worker_pulse(current)
            current.commit()
        assert participant(database)['last_seen_at'] == before['last_seen_at']
    run_body(database, monkeypatch, body)


def test_pulse_commits_with_the_lane_turn_not_independently(database, clock, monkeypatch):
    def body():
        before = participant(database)['last_seen_at']
        with Session(database) as current:
            clock.tick = 15
            assert m.worker_pulse(current)
            current.rollback()
            assert participant(database)['last_seen_at'] == before
            clock.tick = 30
            assert m.worker_pulse(current)
            current.commit()
        assert participant(database)['last_seen_at'] == before+timedelta(seconds=30)
    run_body(database, monkeypatch, body)


def test_locked_participant_does_not_block_the_lane(postgres, clock, monkeypatch):
    def body():
        before = participant(postgres)['last_seen_at']
        with postgres.connect() as holder:
            holder.execute(select(m.participants).with_for_update())
            clock.tick = 15
            with Session(postgres) as current:
                current.execute(text("SET LOCAL statement_timeout='500ms'"))
                statements = []
                def observe(_c, _cursor, sql, *_args):
                    statements.append(sql.lower())
                event.listen(current.connection(), 'before_cursor_execute', observe)
                assert not m.worker_pulse(current)
                assert any('skip locked' in sql for sql in statements)
                assert current.scalar(text('SELECT 1')) == 1
                current.commit()
            holder.rollback()
        assert participant(postgres)['last_seen_at'] == before
    run_body(postgres, monkeypatch, body)


def test_guard_clears_pulse_context_on_exception(database, clock, monkeypatch):
    def body():
        clock.tick = 15
        with Session(database) as current:
            assert m.worker_pulse(current)
            current.commit()
        raise RuntimeError('test-only worker failure')
    with pytest.raises(RuntimeError, match='test-only'):
        run_body(database, monkeypatch, body)
    assert m._worker_execution.get() is None
    assert participant(database)['state'] == 'IDLE'
    with database.connect() as connection:
        assert not connection.execute(select(m.operations)).first()


def test_heartbeat_timeout_uses_savepoint_without_poisoning_domain_transaction(postgres, clock, monkeypatch):
    def body():
        with postgres.connect() as holder:
            holder.execute(text('LOCK TABLE maintenance_participants IN ACCESS EXCLUSIVE MODE'))
            clock.tick = 15
            with Session(postgres) as current:
                current.execute(text("SET LOCAL statement_timeout='20ms'"))
                assert not m.worker_pulse(current)
                assert current.scalar(text('SELECT 1')) == 1
                current.commit()
            holder.rollback()
    run_body(postgres, monkeypatch, body)
