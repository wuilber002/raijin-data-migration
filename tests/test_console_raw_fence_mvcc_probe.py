"""Isolated MVCC experiment, NOT a delivered/installed operational fence.

This only tests the proposed registration/notification primitive. It does not
establish closure, pending-event coverage, budgets, fanout or rollout safety.
All tables are scratch data in a UUID schema of the asserted local test DB.
"""
from concurrent.futures import ThreadPoolExecutor
from queue import Queue
import time
from uuid import uuid4

import pytest
from sqlalchemy import text
from sqlalchemy.exc import DBAPIError

from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.fixture
def probe(pricing_postgres):
    with pricing_postgres.begin() as connection:
        connection.execute(text('CREATE TABLE raw_fence_mvcc_probe ('
            'id bigint PRIMARY KEY, subscribers bigint[] NOT NULL, cookie varchar(32) NOT NULL)'))
    return pricing_postgres


UPSERT = text("INSERT INTO raw_fence_mvcc_probe(id,subscribers,cookie) VALUES(1,ARRAY[]::bigint[],:cookie) "
    "ON CONFLICT(id) DO UPDATE SET cookie=excluded.cookie RETURNING subscribers")


@pytest.mark.parametrize('preexisting',[False,True])
def test_rc_conflicting_old_statement_returns_newly_registered_subscribers(probe,preexisting):
    if preexisting:
        with probe.begin() as connection:
            connection.execute(text("INSERT INTO raw_fence_mvcc_probe VALUES(1,ARRAY[]::bigint[],:cookie)"),dict(cookie=uuid4().hex))
    pid_queue=Queue()
    def notify():
        with probe.begin() as connection:
            connection.execute(text("SET LOCAL statement_timeout='8s'"))
            pid_queue.put(connection.scalar(text('SELECT pg_backend_pid()')))
            # This statement begins BEFORE registration commits. A separate
            # SELECT of subscribers after waiting is deliberately NOT used.
            return connection.scalar(UPSERT,dict(cookie=uuid4().hex))
    with ThreadPoolExecutor(max_workers=1) as pool, probe.connect() as enrollment:
        transaction=enrollment.begin()
        try:
            if preexisting:
                enrollment.execute(text('UPDATE raw_fence_mvcc_probe SET subscribers=ARRAY[7]::bigint[] WHERE id=1'))
            else:
                enrollment.execute(text('INSERT INTO raw_fence_mvcc_probe VALUES(1,ARRAY[7]::bigint[],:cookie)'),dict(cookie=uuid4().hex))
            future=pool.submit(notify)
            pid=pid_queue.get(timeout=3)
            observed=False;deadline=time.monotonic()+5
            with probe.connect() as observer:
                while time.monotonic()<deadline:
                    waiting=observer.scalar(text('SELECT wait_event_type FROM pg_stat_activity WHERE pid=:pid'),dict(pid=pid))
                    observer.rollback()
                    if waiting=='Lock':observed=True;break
                    if future.done():break
                    time.sleep(.01)
            assert observed,'The notification statement must actually wait on the uncommitted enrollment'
            transaction.commit()
            assert future.result(timeout=5)==[7]
        finally:
            if transaction.is_active:transaction.rollback()
    with probe.connect() as connection:
        assert connection.scalar(text('SELECT subscribers FROM raw_fence_mvcc_probe WHERE id=1'))==[7]


@pytest.mark.parametrize('preexisting',[False,True])
def test_rr_predating_registration_must_abort_instead_of_returning_empty_subscribers(probe,preexisting):
    if preexisting:
        with probe.begin() as connection:
            connection.execute(text('INSERT INTO raw_fence_mvcc_probe VALUES(1,ARRAY[]::bigint[],:cookie)'),dict(cookie=uuid4().hex))
    with probe.connect().execution_options(isolation_level='REPEATABLE READ') as old:
        transaction=old.begin()
        old.execute(text('SELECT subscribers FROM raw_fence_mvcc_probe WHERE id=1')).all()  # freeze snapshot, including absence
        with probe.begin() as enrollment:
            if preexisting:enrollment.execute(text('UPDATE raw_fence_mvcc_probe SET subscribers=ARRAY[7]::bigint[] WHERE id=1'))
            else:enrollment.execute(text('INSERT INTO raw_fence_mvcc_probe VALUES(1,ARRAY[7]::bigint[],:cookie)'),dict(cookie=uuid4().hex))
        with pytest.raises(DBAPIError) as failure:
            old.execute(UPSERT,dict(cookie=uuid4().hex)).scalar_one()
        assert getattr(failure.value.orig,'sqlstate',None)=='40001'
        transaction.rollback()
    with probe.connect() as connection:
        assert connection.scalar(text('SELECT subscribers FROM raw_fence_mvcc_probe WHERE id=1'))==[7]
