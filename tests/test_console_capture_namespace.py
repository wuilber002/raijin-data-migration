"""Stable inbox routing after a synthetic replacement (not a rebuild API).

Fixtures explicitly prepare/swap a second namespace solely to exercise capture
and ack. Production cutover, retained-history copying and validation are separate.
"""

from datetime import timedelta
from concurrent.futures import ThreadPoolExecutor
from threading import Event
import time

import pytest
from sqlalchemy import delete, event, select, text, update
from sqlalchemy.exc import IntegrityError

from app import console_capture_namespace as capture, console_read_models as rm
from app import console_generation_context as context, console_membership_barrier as membership
from test_console_generation_context import initial, prepare_candidate
from test_console_read_models import engine, obj, settle
from test_console_read_models_postgres import postgres


def replace_for_test(engine, before_candidate=None):
    active, _snapshot = initial(engine)
    if before_candidate is not None:
        before_candidate(active)
    tenant = prepare_candidate(engine)
    with context.candidate():
        settle(engine)
    with engine.begin() as connection:
        candidate = dict(connection.execute(select(rm.control).where(rm.control.c.id == 2)).mappings().one())
        connection.execute(update(rm.control).where(rm.control.c.id == 1)
            .values(**{name: value for name, value in candidate.items() if name != 'id'}))
        connection.execute(delete(rm.control).where(rm.control.c.id == 2))
        assert rm.state(connection)['tenant_id'] == tenant
    return active['capture_tenant_id'], tenant


@pytest.mark.parametrize('backend', ['engine', 'postgres'])
def test_raw_producer_stays_in_canonical_inbox_after_physical_namespace_switch(request, backend):
    db = request.getfixturevalue(backend)
    canonical, physical = replace_for_test(db)
    assert canonical != physical
    with db.begin() as connection:
        obj(connection, identity=2, size=2000)
        assert connection.scalar(select(rm.changes.c.tenant_id).where(rm.changes.c.entity_id == 2)) == canonical
        assert connection.scalar(select(membership.pending.c.tenant_id).where(membership.pending.c.entity_id == 2)) == canonical
        assert membership.blocked(connection, physical, [1])
    rm.consume(db)
    with db.connect() as connection:
        payload = rm.read_snapshot(connection, 'source', 1)['payload']
        assert payload['totals']['objects'] == 2 and payload['totals']['bytes'] == 3234
        assert not capture.pending(connection, physical)
        assert not membership.blocked(connection, physical, [1])
        assert rm.state(connection)['capture_tenant_id'] == canonical


@pytest.mark.parametrize('backend', ['engine', 'postgres'])
def test_same_identity_in_two_inboxes_is_compensated_once(request, backend):
    db = request.getfixturevalue(backend)
    canonical, physical = replace_for_test(db)
    with db.begin() as connection:
        connection.execute(text('UPDATE objects SET size_bytes=5000 WHERE id=1'))
        rm.enqueue(connection, rm.state(connection), 'objects', 1)
    result = rm.consume(db, batch_size=10)
    assert result['processed'] == 1
    with db.connect() as connection:
        totals = rm.read_snapshot(connection, 'source', 1)['payload']['totals']
        assert totals['objects'] == 1 and totals['bytes'] == 5000
        assert connection.execute(select(rm.changes)).first() is None


def test_ack_never_deletes_unselected_same_identity_from_other_inbox(engine):
    canonical, physical = replace_for_test(engine)
    with engine.begin() as connection:
        connection.execute(text('UPDATE objects SET size_bytes=5000 WHERE id=1'))
        rm.enqueue(connection, rm.state(connection), 'objects', 1)
        version = rm.state(connection)['version']
        connection.execute(update(rm.control).where(rm.control.c.id == 1).values(version=(version+3)//4*4))
    assert rm.consume(engine, batch_size=1)['processed'] == 1
    with engine.connect() as connection:
        assert connection.execute(select(rm.changes.c.entity_id).where(rm.changes.c.tenant_id == canonical)).first() is None
        assert connection.scalar(select(rm.changes.c.entity_id).where(rm.changes.c.tenant_id == physical)) == 1
    rm.consume(engine, batch_size=1)
    with engine.connect() as connection:
        assert rm.read_snapshot(connection, 'source', 1)['payload']['totals']['bytes'] == 5000
        assert not capture.pending(connection, physical)


@pytest.mark.parametrize('backend', ['engine', 'postgres'])
def test_snapshot_checks_both_inboxes_and_health_in_one_statement(request, backend):
    db = request.getfixturevalue(backend)
    canonical, physical = replace_for_test(db)
    with db.begin() as connection:
        obj(connection, identity=2)
        rm.enqueue(connection, rm.state(connection), 'objects', 2)
        statements = []
        event.listen(connection, 'before_cursor_execute',
                     lambda _conn, _cursor, sql, *_args: statements.append(sql.lower()))
        for owner in (canonical, physical):
            connection.execute(update(rm.changes).values(queued_at=rm.now()))
            connection.execute(update(rm.changes).where(rm.changes.c.tenant_id == owner)
                               .values(queued_at=rm.now() - timedelta(minutes=2)))
            statements.clear()
            point = rm.read_snapshot(connection, 'source', 1)
            assert 'CHANGE_LAG' in point['reason_codes']
            assert point['lag_seconds'] >= 100
            probes = [sql for sql in statements if 'console_read_changes' in sql]
            assert len(probes) == 1
            assert probes[0].count('from console_read_changes') == 2
            assert 'console_membership_bootstrap' in probes[0]
        connection.execute(delete(rm.changes))
        assert 'CHANGE_LAG' not in rm.read_snapshot(connection, 'source', 1)['reason_codes']


def test_lag_diagnostics_and_source_barrier_include_stable_inbox(engine):
    canonical, physical = replace_for_test(engine)
    with engine.begin() as connection:
        obj(connection, identity=2)
        connection.execute(update(rm.changes).where(rm.changes.c.tenant_id == canonical)
            .values(queued_at=rm.now()-timedelta(minutes=2)))
    with engine.connect() as connection:
        snapshot = rm.read_snapshot(connection, 'source', 1)
        assert snapshot['availability'] == 'STALE' and 'CHANGE_LAG' in snapshot['reason_codes']
        report = rm.status_report(connection)
        assert report['pending']['items'][0]['entity_id'] == 2
        assert report['lag_seconds'] >= 100
        assert capture.pending(connection, physical, source_id=1)


def test_small_budget_eventually_services_internal_work_despite_older_capture_backlog(engine):
    canonical, physical = replace_for_test(engine)
    with engine.begin() as connection:
        for identity in range(2, 20):
            obj(connection, identity=identity)
        rm.enqueue(connection, rm.state(connection), 'objects', 19)
    for _ in range(4):
        rm.consume(engine, batch_size=1)
    with engine.connect() as connection:
        assert connection.execute(select(rm.changes.c.entity_id).where(rm.changes.c.tenant_id == physical)).first() is None
        assert connection.execute(select(rm.changes.c.entity_id).where(rm.changes.c.tenant_id == canonical)).first() is not None


def test_namespace_initialization_never_retargets_an_existing_capture_owner(engine):
    canonical, _physical = replace_for_test(engine)
    with engine.begin() as connection:
        capture.ensure_column(connection)
        assert rm.state(connection)['capture_tenant_id'] == canonical


@pytest.mark.parametrize('missing_column', [False, True])
def test_old_repeatable_read_snapshot_keeps_its_stable_inbox_after_initialization_and_switch(postgres, missing_column):
    held = {}
    def begin_old_snapshot(_active):
        with postgres.begin() as connection:
            # Emulate a snapshot predating schema 34's initial backfill.
            connection.execute(text('DROP TRIGGER console_capture_identity_guard ON console_read_control'))
            if missing_column:
                connection.execute(text('ALTER TABLE console_read_control DROP COLUMN capture_tenant_id'))
            else:
                connection.execute(update(rm.control).where(rm.control.c.id == 1).values(capture_tenant_id=None))
        held['writer'] = postgres.connect().execution_options(isolation_level='REPEATABLE READ')
        held['transaction'] = held['writer'].begin()
        held['writer'].execute(text('SELECT count(*) FROM objects')).scalar_one()
        with postgres.begin() as connection:
            capture.ensure_column(connection)
            capture.install_guard(connection)
    try:
        canonical, physical = replace_for_test(postgres, begin_old_snapshot)
        obj(held['writer'], identity=2)
        held['transaction'].commit()
        with postgres.begin() as connection:
            obj(connection, identity=3)
            assert set(connection.scalars(select(rm.changes.c.tenant_id))) == {canonical}
        rm.consume(postgres)
        with postgres.connect() as connection:
            assert rm.state(connection)['tenant_id'] == physical
            assert rm.read_snapshot(connection, 'source', 1)['payload']['totals']['objects'] == 3
    finally:
        if 'writer' in held:
            held['writer'].close()


def test_busy_publication_yields_before_consuming_inbox(postgres):
    initial(postgres)
    with postgres.begin() as writer:
        writer.execute(text("UPDATE objects SET size_bytes=5000 WHERE id=1"))
    with postgres.begin() as holder:
        holder.execute(select(rm.control.c.id).where(rm.control.c.id == 1).with_for_update())
        assert rm.consume(postgres)['state'] == 'BUSY'
        assert holder.scalar(select(rm.changes.c.entity_id).where(rm.changes.c.entity_type == 'objects')) == 1
    assert rm.consume(postgres)['processed'] >= 1


def test_blocked_producer_requeues_canonical_identity_after_replacement_consumer_ack(postgres, monkeypatch):
    canonical, physical = replace_for_test(postgres)
    with postgres.begin() as connection:
        connection.execute(text("UPDATE objects SET state='TRANSFERRED' WHERE id=1"))
    applied, release, writer_started = Event(), Event(), Event()
    writer_pid = []
    original = rm._apply
    def pause(connection, current, kind, identity, payload, batch=None):
        result = original(connection, current, kind, identity, payload, batch)
        applied.set()
        assert release.wait(10)
        return result
    def writer():
        with postgres.begin() as connection:
            writer_pid.append(connection.scalar(text('SELECT pg_backend_pid()')))
            writer_started.set()
            connection.execute(text("UPDATE objects SET state='VERIFIED' WHERE id=1"))
    with monkeypatch.context() as patch:
        patch.setattr(rm, '_apply', pause)
        with ThreadPoolExecutor(max_workers=2) as executor:
            consumer = executor.submit(rm.consume, postgres)
            try:
                assert applied.wait(10)
                producer = executor.submit(writer)
                assert writer_started.wait(5)
                deadline, blocked = time.monotonic()+3, False
                with postgres.connect() as observer:
                    while time.monotonic() < deadline:
                        blocked = observer.scalar(text('SELECT EXISTS(SELECT 1 FROM pg_locks WHERE pid=:pid AND NOT granted)'),
                            {'pid': writer_pid[0]})
                        if blocked:
                            break
                        time.sleep(.01)
                assert blocked, 'Producer did not reach the canonical inbox lock'
                assert not producer.done()
            finally:
                release.set()
            consumer.result(timeout=15)
            producer.result(timeout=15)
    with postgres.connect() as connection:
        assert connection.scalar(select(rm.changes.c.tenant_id).where(rm.changes.c.entity_type == 'objects')) == canonical
    rm.consume(postgres)
    with postgres.connect() as connection:
        totals = rm.read_snapshot(connection, 'source', 1)['payload']['totals']
        assert totals['objects'] == 1 and totals['verified_objects'] == 1
        assert not capture.pending(connection, physical)


def test_failure_after_cross_namespace_ack_rolls_back_both_queues_and_publication(engine, monkeypatch):
    canonical, physical = replace_for_test(engine)
    with engine.connect() as connection:
        before = rm.read_snapshot(connection, 'source', 1)['payload']
    with engine.begin() as connection:
        obj(connection, identity=2)
    def fail(*_args, **_kwargs):
        raise RuntimeError('Failure after ack')
    with monkeypatch.context() as patch:
        patch.setattr(rm, '_store', fail)
        with pytest.raises(RuntimeError):
            rm.consume(engine)
    with engine.connect() as connection:
        assert rm.read_snapshot(connection, 'source', 1)['payload'] == before
        assert connection.scalar(select(rm.changes.c.tenant_id).where(rm.changes.c.entity_id == 2)) == canonical
        assert membership.blocked(connection, physical, [1])
    rm.consume(engine)
    with engine.connect() as connection:
        assert rm.read_snapshot(connection, 'source', 1)['payload']['totals']['objects'] == 2
        assert not capture.pending(connection, physical)


def test_private_candidate_does_not_drain_active_canonical_inbox(engine):
    active, _snapshot = initial(engine)
    candidate = prepare_candidate(engine)
    with engine.begin() as connection:
        obj(connection, identity=2)
    with context.candidate():
        for _ in range(50):
            result = rm.consume(engine, batch_size=10)
            with engine.connect() as connection:
                queued = connection.execute(select(rm.changes.c.entity_id).where(rm.changes.c.tenant_id == candidate)).first()
            if result['state'] == 'SHADOW' and not queued and not any(result.get(name) for name in
                    ('inventory_pending', 'facts_pending', 'panels_pending')):
                break
        else:
            pytest.fail('Private candidate did not settle independently')
    with engine.connect() as connection:
        assert connection.scalar(select(rm.changes.c.tenant_id)) == active['capture_tenant_id']
        assert rm.read_snapshot(connection, 'source', 1)['payload']['totals']['objects'] == 1


def test_event_recovery_and_inventory_guards_see_canonical_pending_after_switch(engine):
    from app import console_event_recovery as recovery, console_inventory_generations as inventory
    canonical, physical = replace_for_test(engine)
    with engine.begin() as connection:
        producer = {**rm.state(connection), 'tenant_id': canonical}
        rm.enqueue(connection, producer, 'tasks', 44)
        rm.enqueue(connection, producer, 'objects', 99)
    with engine.connect() as connection:
        assert recovery.pending(connection, physical)
        assert recovery.diagnostics(connection, physical)['task_cutoffs']['items'][0]['entity_id'] == 44
        assert inventory._pending(connection, physical, 1)  # unknown historic object owner is conservative


@pytest.mark.parametrize('backend', ['engine', 'postgres'])
def test_database_rejects_accidental_capture_retarget_or_null_after_replacement(request, backend):
    db = request.getfixturevalue(backend)
    canonical, physical = replace_for_test(db)
    for value in (physical, None):
        with pytest.raises(IntegrityError):
            with db.begin() as connection:
                connection.execute(update(rm.control).where(rm.control.c.id == 1).values(capture_tenant_id=value))
        with db.connect() as connection:
            assert rm.state(connection)['capture_tenant_id'] == canonical
