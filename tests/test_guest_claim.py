import pytest
from sqlalchemy import text
from sqlalchemy.orm import Session
from sqlalchemy.exc import DBAPIError

from app import guest_claim
from test_cost_pricing_reads_postgres import pricing_postgres


def test_slow_guest_preserves_owner_and_stricter_timeout(pricing_postgres):
    with Session(pricing_postgres) as db:
        db.execute(text("CREATE TEMP TABLE work (slot integer)"))
        db.execute(text("INSERT INTO work VALUES (1)"))
        db.execute(text("SET LOCAL statement_timeout = '150ms'"))

        def slow():
            db.execute(text("INSERT INTO work VALUES (2)"))
            db.execute(text("SELECT pg_sleep(1)"))

        with pytest.raises(guest_claim.GuestClaimTimeout):
            guest_claim.bounded(db, slow)
        assert db.execute(text("SHOW statement_timeout")).scalar() == '150ms'
        assert db.execute(text("SELECT slot FROM work")).scalars().all() == [1]
        db.execute(text("INSERT INTO work VALUES (3)"))
        db.commit()
        assert db.execute(text("SELECT slot FROM work ORDER BY slot")).scalars().all() == [1, 3]


@pytest.mark.parametrize('initial', ['0', '1min', '200ms'])
def test_success_restores_limit_and_unrelated_failure_propagates(pricing_postgres, initial):
    with Session(pricing_postgres) as db:
        db.execute(text("SELECT set_config('statement_timeout', :t, true)"), {'t': initial})
        current = lambda: db.execute(text('SHOW statement_timeout')).scalar()
        assert guest_claim.bounded(db, current) == ('200ms' if initial == '200ms' else '8s')
        assert current() == initial
        with pytest.raises(DBAPIError):
            guest_claim.bounded(db, lambda: db.execute(text('SELECT 1/0')))
        assert current() == initial
