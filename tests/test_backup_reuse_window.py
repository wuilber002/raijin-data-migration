from datetime import datetime, timezone

import pytest
from sqlalchemy import create_engine, text
from sqlalchemy.exc import OperationalError
from test_maintenance_postgres import postgres

from app import backup_reuse_window as window, maintenance


@pytest.fixture
def engine():
    db = create_engine('sqlite://')
    maintenance.metadata.create_all(db)
    now = datetime.now(timezone.utc)
    with db.begin() as connection:
        connection.execute(maintenance.control.insert().values(id=1, active=True, state='UPDATING',
            generation=3, execution_id='a'*32, updated_at=now))
        connection.execute(maintenance.runs.insert().values(id='a'*32, generation=3, state='UPDATING', actor='test', reason='update',
            previous_policy_json='{}', created_at=now))
    yield db
    db.dispose()


def test_requires_same_active_window_and_generation(engine):
    with engine.begin() as connection:
        receipt=window.current_window(connection)
        assert receipt == {'execution_id':'a'*32, 'generation':3}
        assert window.same_window(connection, receipt)
        assert not window.same_window(connection, {**receipt, 'generation':2})
        assert not window.same_window(connection, {**receipt, 'execution_id':'b'*32})
        connection.execute(maintenance.control.update().values(active=False, state='NORMAL'))
        assert not window.same_window(connection, receipt)


def test_rejects_missing_ended_or_malformed_window(engine):
    with engine.begin() as connection:
        assert not window.same_window(connection, None)
        assert not window.same_window(connection, {'execution_id':'a'*32, 'generation':True})
        connection.execute(maintenance.runs.update().values(ended_at=datetime.now(timezone.utc)))
        assert window.current_window(connection) is None


def test_postgres_shared_barrier_prevents_window_change_until_commit(postgres):
    now = datetime.now(timezone.utc)
    with postgres.begin() as connection:
        connection.execute(maintenance.control.update().where(maintenance.control.c.id==1).values(
            active=True, state='UPDATING', generation=3, execution_id='a'*32, updated_at=now))
        connection.execute(maintenance.runs.insert().values(id='a'*32, generation=3, state='UPDATING',
            actor='test', reason='update', previous_policy_json='{}', created_at=now))
    with postgres.connect() as held:
        tx=held.begin()
        try:
            assert window.current_window(held)=={'execution_id':'a'*32, 'generation':3}
            with pytest.raises(OperationalError):
                with postgres.begin() as other:
                    other.execute(text("SET LOCAL lock_timeout='100ms'"))
                    other.execute(maintenance.control.update().where(maintenance.control.c.id==1).values(active=False))
        finally:
            tx.rollback()
    with postgres.begin() as connection:
        connection.execute(maintenance.control.update().where(maintenance.control.c.id==1).values(active=False))
        assert not window.same_window(connection, {'execution_id':'a'*32, 'generation':3})
