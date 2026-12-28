"""Isolation primitive for the forthcoming full replacement-generation lane.

These tests do not claim online rebuild/mirroring/cutover is implemented.
The candidate is constructed explicitly in the fixture, never by HTTP/startup.
"""

import asyncio
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import uuid

import pytest
from sqlalchemy import event, insert, select, text, update

from app import console_generation_context as context, console_read_models as rm
from app import console_read_scope as scopes, console_read_facts as facts
from app import console_inventory_generations as inventory, console_membership_barrier as membership
from app import console_read_panels as panels
from test_console_read_models import engine, obj, settle
from test_console_read_models_postgres import postgres


@pytest.fixture(autouse=True)
def stable_clock(monkeypatch):
    # Comparing stored/publication state must not compare two wall-clock ages.
    instant = datetime.now(timezone.utc)
    monkeypatch.setattr(rm, 'now', lambda: instant)


def prepare_candidate(engine):
    with engine.begin() as connection:
        active = rm.state(connection)
        tenant = 'candidate-'+uuid.uuid4().hex
        connection.execute(insert(rm.control).values({**active, 'id': 2, 'tenant_id': tenant,
            'generation': uuid.uuid4().hex, 'baseline_complete': False, 'state': 'BUILDING', 'version': 0}))
        scopes.configure(connection, tenant)
        names = connection.scalars(select(rm.bootstrap.c.entity_type).where(
            rm.bootstrap.c.tenant_id == active['tenant_id'])).all()
        connection.execute(insert(rm.bootstrap), [dict(tenant_id=tenant, entity_type=name,
            cursor_id=0, enumerated=False) for name in names])
        inventory.prepare_initial_capture(connection, tenant)
        facts.prepare(connection, tenant, fresh=True)
        membership.prepare(connection, tenant)
    return tenant


def initial(engine):
    with engine.begin() as connection:
        obj(connection, size=1234)
    rm.start_bootstrap(engine)
    settle(engine)
    with engine.connect() as connection:
        return rm.state(connection), rm.read_snapshot(connection, 'source', 1)


def test_candidate_scope_is_nested_exception_safe_and_does_not_leak_to_threads_or_tasks():
    assert context.slot() == 1
    with pytest.raises(RuntimeError):
        with context.candidate():
            assert context.slot() == 2
            with context.candidate():
                assert context.slot() == 2
            with ThreadPoolExecutor(max_workers=1) as executor:
                assert executor.submit(context.slot).result() == 1
            raise RuntimeError('exit')
    assert context.slot() == 1
    async def candidate_task():
        with context.candidate():
            await asyncio.sleep(0)
            return context.slot()
    async def active_task():
        await asyncio.sleep(0)
        return context.slot()
    async def run():
        return await asyncio.gather(candidate_task(), active_task())
    assert asyncio.run(run()) == [2, 1]
    assert context.slot() == 1


@pytest.mark.parametrize('backend', ['engine', 'postgres'])
def test_candidate_consumption_keeps_active_control_snapshot_and_scope_unchanged(request, backend):
    engine = request.getfixturevalue(backend)
    before, snapshot = initial(engine)
    tenant = prepare_candidate(engine)
    with context.candidate():
        settle(engine)
        with engine.connect() as connection:
            candidate = rm.state(connection)
            assert candidate['tenant_id'] == tenant and candidate['baseline_complete']
            replacement = rm.read_snapshot(connection, 'source', 1)
            assert replacement['payload']['totals'] == snapshot['payload']['totals']
            assert replacement['generation'] != snapshot['generation']
    with engine.connect() as connection:
        assert rm.state(connection) == before
        assert rm.read_snapshot(connection, 'source', 1) == snapshot


@pytest.mark.parametrize('backend', ['engine', 'postgres'])
def test_candidate_failure_records_only_candidate_diagnostic_and_releases_context(request, backend, monkeypatch):
    engine = request.getfixturevalue(backend)
    before, snapshot = initial(engine)
    prepare_candidate(engine)
    with monkeypatch.context() as patch:
        def fail(_connection, _work):
            raise RuntimeError('sensitive payload is not persisted')
        patch.setattr(rm, '_payloads', fail)
        with context.candidate(), pytest.raises(RuntimeError):
            rm.consume(engine)
    assert context.slot() == 1
    with engine.connect() as connection:
        assert rm.state(connection) == before
        assert rm.read_snapshot(connection, 'source', 1) == snapshot
        candidate = connection.execute(select(rm.control).where(rm.control.c.id == 2)).mappings().one()
        assert candidate['last_error_code'] == 'RuntimeError' and candidate['consecutive_failures'] == 1
        assert 'sensitive' not in str(candidate)


@pytest.mark.parametrize('backend', ['engine', 'postgres'])
def test_cohort_and_members_share_one_read_per_transaction_and_slot(request, backend):
    db = request.getfixturevalue(backend)
    active, _ = initial(db)
    tenant = prepare_candidate(db)
    with db.begin() as connection:
        connection.execute(update(scopes.activation).where(scopes.activation.c.tenant_id == tenant)
                           .values(kind='PROJECT', identity=24))
        connection.execute(insert(scopes.members), [
            dict(tenant_id=tenant, source_id=source) for source in (1, 7, 24)])
    with db.connect() as connection:
        reads = []
        event.listen(connection, 'before_cursor_execute',
                     lambda _conn, _cursor, sql, *_args: reads.append(sql))
        current = scopes.configuration(connection)
        assert current['tenant_id'] == active['tenant_id'] and current['source_ids'] is None
        assert not current['retained_source_ids']
        assert scopes.configuration(connection) == current
        assert len(reads) == 1
        with context.candidate():
            cohort = scopes.configuration(connection)
            assert cohort['identity'] == 24 and cohort['source_ids'] == {1, 7, 24}
            assert not cohort['retained_source_ids']
        assert scopes.configuration(connection) == current
        assert len(reads) == 3
        connection.rollback()
        assert scopes.configuration(connection) == current
        assert len(reads) == 4


def test_cohort_cache_is_bound_to_generation_as_well_as_transaction(engine):
    initial(engine)
    tenant = prepare_candidate(engine)
    with engine.begin() as connection:
        connection.execute(update(scopes.activation).where(scopes.activation.c.tenant_id == tenant)
            .values(kind='SOURCE', identity=1))
        connection.execute(insert(scopes.members).values(tenant_id=tenant, source_id=1))
        assert scopes.configuration(connection)['source_ids'] is None
        with context.candidate():
            assert scopes.configuration(connection)['source_ids'] == {1}
        assert scopes.configuration(connection)['source_ids'] is None


def test_candidate_cannot_reinstall_capture_or_change_public_administrative_flags(engine):
    before, _snapshot = initial(engine)
    operations = [lambda: rm.start_bootstrap(engine), lambda: rm.expand_bootstrap(engine),
        lambda: rm.promote_executive(engine, 1), lambda: rm.demote_executive(engine, 1),
        lambda: rm.suspend(engine), lambda: panels.configure_reader(engine, 'operations', 0, promote=True)]
    with context.candidate():
        for operation in operations:
            with pytest.raises(ValueError, match='active projection context'):
                operation()
        with engine.begin() as connection, pytest.raises(ValueError, match='active projection context'):
            rm.install(connection)
    with engine.connect() as connection:
        assert rm.state(connection) == before


def test_candidate_publication_cannot_emit_a_public_sse_notification():
    class ForbiddenConnection:
        @property
        def dialect(self):
            raise AssertionError('A private publication reached the public notification path')
    with context.candidate():
        rm._notify_publication(ForbiddenConnection(), 'ui/operations', 0, 1)


def test_postgres_candidate_shares_the_active_global_consolidator_lock(postgres):
    before, _snapshot = initial(postgres)
    prepare_candidate(postgres)
    with postgres.begin() as connection:
        connection.execute(text('SELECT pg_advisory_xact_lock(:key)'), {'key': rm.LOCK_ID})
        with context.candidate():
            assert rm.consume(postgres)['state'] == 'BUSY'
    with postgres.connect() as connection:
        assert rm.state(connection) == before
        assert connection.scalar(select(rm.control.c.version).where(rm.control.c.id == 2)) == 0
