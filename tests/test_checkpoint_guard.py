import pytest
from sqlalchemy import text
from app import checkpoint_guard as guard
from test_restored_transfer_priority import session


def test_lock_retry_is_local_and_atomic(session, monkeypatch):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL locking')
    with session.bind.begin() as db:
        db.execute(text('CREATE TABLE receipts (id int PRIMARY KEY, n int)'))
        db.execute(text('INSERT INTO receipts VALUES (1,0),(2,0)'))
    with session.bind.connect() as blocker:
        blocker.execute(text('SELECT * FROM receipts WHERE id=2 FOR UPDATE'))
        session.execute(text("SET LOCAL lock_timeout='50ms'"))
        attempts = []
        def write():
            attempts.append(1)
            session.execute(text('UPDATE receipts SET n=n+1 WHERE id=1'))
            session.execute(text('UPDATE receipts SET n=n+1 WHERE id=2'))
        monkeypatch.setattr(guard, 'sleep', lambda _: blocker.rollback())
        guard.persist(session, write)
        assert len(attempts) == 2
        assert session.scalar(text('SELECT sum(n) FROM receipts')) == 2
        assert session.scalar(text('SHOW lock_timeout')) == '0'
