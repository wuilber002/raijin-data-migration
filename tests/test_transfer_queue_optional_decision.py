"""The optional next-item lookup must not poison the panel transaction."""
import pytest
import os
from pathlib import Path
from sqlalchemy import select, text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session

_password = Path('/tmp/raijin-test-password-transfer-optional')
_password.write_text('test-password', encoding='utf-8')
os.environ.setdefault('DATABASE_URL', 'sqlite+pysqlite:///:memory:')
os.environ.setdefault('POSTGRES_PASSWORD_FILE', str(_password))

from app import main
from test_cost_pricing_reads_postgres import pricing_postgres


def test_postgres_timeout_isolated_and_previous_timeout_restored(pricing_postgres):
    with Session(pricing_postgres) as session:
        session.execute(text("SET LOCAL statement_timeout='8s'"))
        item, unavailable = main._optional_transfer_next_item(session, select(text('pg_sleep(3)')))
        assert item is None and unavailable
        assert session.scalar(select(42)) == 42
        assert session.execute(text('SHOW statement_timeout')).scalar_one() == '8s'
        item, unavailable = main._optional_transfer_next_item(session, select(123))
        assert (item, unavailable) == (123, False)
        assert session.execute(text('SHOW statement_timeout')).scalar_one() == '8s'


def test_postgres_panel_continues_after_real_statement_timeout(pricing_postgres, monkeypatch):
    main.Base.metadata.create_all(pricing_postgres)
    actual_lookup = main._optional_transfer_next_item
    monkeypatch.setattr(main, '_optional_transfer_next_item',
                        lambda session, _statement: actual_lookup(session, select(text('pg_sleep(3)'))))
    with Session(pricing_postgres) as session:
        result = main.transfer_queue(session=session)
        assert result['continuous_lane']['next_decision'] == {'state': 'UNAVAILABLE'}
        assert 'items' in result['continuous_lane'] and 'waves' in result
        assert session.scalar(select(42)) == 42


def test_sqlite_preserves_normal_lookup():
    from sqlalchemy import create_engine
    with Session(create_engine('sqlite://')) as session:
        assert main._optional_transfer_next_item(session, select(123)) == (123, False)


def test_panel_returns_remaining_data_when_next_item_unavailable(monkeypatch):
    from sqlalchemy import create_engine
    engine = create_engine('sqlite://')
    main.Base.metadata.create_all(engine)
    monkeypatch.setattr(main, '_optional_transfer_next_item', lambda *_: (None, True))
    with Session(engine) as session:
        result = main.transfer_queue(session=session)
        assert result['continuous_lane']['next_decision'] == {'state': 'UNAVAILABLE'}
        assert 'items' in result['continuous_lane']
        assert 'waves' in result


@pytest.mark.parametrize('message', ['canceling statement due to user request', 'other error'])
def test_other_cancellations_are_not_suppressed(message):
    class Cancelled(Exception):
        sqlstate = '57014'
    class Nested:
        def __enter__(self): return self
        def __exit__(self, *args): return False
    class Result:
        def scalar_one(self): return '12s'
    class Connection:
        def begin_nested(self): return Nested()
        def exec_driver_sql(self, *_): return Result()
    class SessionStub:
        def get_bind(self):
            return type('Bind', (), {'dialect': type('Dialect', (), {'name': 'postgresql'})()})()
        def connection(self): return Connection()
        def scalar(self, _): raise DBAPIError('SELECT', {}, Cancelled(message))
    with pytest.raises(DBAPIError):
        main._optional_transfer_next_item(SessionStub(), select(1))
