"""Membership readiness is durable, scoped and never scans the inventory."""

from datetime import timedelta

import pytest
from sqlalchemy import event, select, text, update

from app import console_membership_barrier as barrier, console_read_models as rm, console_read_panels as panels
from test_console_read_models import engine
from test_console_read_models import settle
from test_console_read_models_integration import fixture
from test_console_pipeline_statistics import pipeline_postgres, pricing_postgres


@pytest.mark.parametrize('backend', ['fixture', 'pipeline_postgres'])
def test_panel_membership_is_one_read_even_with_foreign_backlog(request, backend):
    engine, _, project, source = request.getfixturevalue(backend)
    with engine.begin() as connection:
        tenant = rm.state(connection)['tenant_id']
        other = project + 50
        statements = []
        def capture(_conn, _cur, sql, *_args):
            statements.append(' '.join(sql.lower().split()))
        event.listen(connection, 'before_cursor_execute', capture)
        def check(family, scope, expected):
            statements.clear()
            assert barrier.panel_blocked(connection, tenant, family, scope) is expected
            assert len(statements) == 1 and 'from objects' not in statements[0]
            assert not statements[0].startswith('select id from sources')
        for family in ('operations', 'deep-audits', 'transfer-queue', 'observability'):
            check(family, 0, False)
        connection.execute(barrier.pending.insert(), [
            dict(tenant_id=tenant, entity_id=i, source_id=source+100, queued_at=rm.now())
            for i in range(1, 1001)])
        for family in ('operations', 'deep-audits', 'transfer-queue', 'observability'):
            check(family, 0, family == 'transfer-queue')
            check(family, project, False)
        connection.execute(update(barrier.pending).where(barrier.pending.c.entity_id == 1)
                           .values(previous_source_id=source))
        for family in ('operations', 'deep-audits', 'transfer-queue'):
            check(family, project, True)
            check(family, other, False)
        connection.execute(update(barrier.pending).where(barrier.pending.c.entity_id == 1)
                           .values(previous_source_id=None, source_id=source))
        check('observability', 0, True)
        check('operations', project, True)
        check('operations', other, False)
        connection.execute(update(barrier.pending).where(barrier.pending.c.entity_id == 1)
                           .values(source_id=None))
        check('operations', other, True)
        connection.execute(barrier.pending.delete())
        connection.execute(update(barrier.checkpoint).values(ready=False))
        check('deep-audits', project, True)


def test_upgrade_enrollment_resumes_and_ack_is_transactional_and_scoped(engine):
    stamp = rm.now()
    with engine.begin() as connection:
        barrier.metadata.create_all(connection)
        tenant = rm.state(connection)["tenant_id"]
        connection.execute(rm.changes.insert(), [dict(tenant_id=tenant, entity_type="objects", entity_id=identity,
            bootstrap=False, queued_at=stamp, changed_at=stamp, source_id=identity)
            for identity in (1, 2, 3)])
        assert barrier.blocked(connection, tenant, [999])  # upgrade not enrolled
        assert barrier.advance(connection, tenant, 1) == 1
        assert not barrier.ready(connection, tenant)
    with engine.begin() as connection:
        assert barrier.advance(connection, tenant, 10) == 2
        assert barrier.ready(connection, tenant)
        assert not barrier.blocked(connection, tenant, [999])
        assert barrier.blocked(connection, tenant, [2])
        barrier.acknowledge(connection, tenant, [("tasks", 2)])
        assert barrier.blocked(connection, tenant, [2])
    transaction = engine.connect()
    work = transaction.begin()
    barrier.acknowledge(transaction, tenant, [("objects", 2)])
    assert not barrier.blocked(transaction, tenant, [2])
    work.rollback(); transaction.close()
    with engine.begin() as connection:
        assert barrier.blocked(connection, tenant, [2])
        barrier.acknowledge(connection, tenant, [("objects", 2)])
        assert not barrier.blocked(connection, tenant, [2])


def test_enrollment_keeps_prior_owner_and_unknown_owner_blocks_until_applied(engine):
    stamp = rm.now()
    with engine.begin() as connection:
        barrier.metadata.create_all(connection)
        tenant = rm.state(connection)["tenant_id"]
        connection.execute(rm.changes.insert().values(tenant_id=tenant, entity_type="objects", entity_id=1,
            bootstrap=False, queued_at=stamp, changed_at=stamp, source_id=3, previous_source_id=2))
        connection.execute(barrier.pending.insert().values(tenant_id=tenant, entity_id=1,
            source_id=3, previous_source_id=1, queued_at=stamp))
        barrier.advance(connection, tenant, 10)
        assert barrier.blocked(connection, tenant, [1])
        assert not barrier.blocked(connection, tenant, [2])
        connection.execute(barrier.pending.insert().values(tenant_id=tenant, entity_id=2, queued_at=stamp))
        assert barrier.blocked(connection, tenant, [999])
        barrier.acknowledge(connection, tenant, [("objects", 2)])
        assert not barrier.blocked(connection, tenant, [999])


def test_structural_marks_survive_progress_coalescing_and_rollback(fixture):
    from app import main
    engine, factory, _, source = fixture
    with factory() as session:
        wave = main.Wave(source_id=source, name="structural", max_bytes=10000,
            restore_days=3, restore_tier="BULK", status="TRANSFERRING")
        session.add(wave); session.flush()
        obj = session.scalar(select(main.ObjectRecord).where(main.ObjectRecord.object_key == "copied"))
        obj.wave_id = wave.id; identity = obj.id
        session.commit()
    settle(engine)
    with engine.begin() as connection:
        tenant = rm.state(connection)["tenant_id"]
        connection.execute(text("UPDATE objects SET transfer_progress_bytes=99 WHERE id=:id"), {"id": identity})
        assert not barrier.blocked(connection, tenant, [source])
        connection.execute(text("UPDATE objects SET size_bytes=1100 WHERE id=:id"), {"id": identity})
        connection.execute(text("UPDATE objects SET transfer_progress_bytes=100 WHERE id=:id"), {"id": identity})
        assert barrier.blocked(connection, tenant, [source])
        diagnostic = rm.status_report(connection)
        assert diagnostic["membership_bootstrap"]["ready"] is True
        assert diagnostic["structural_objects_pending"]["count_lower_bound"] == 1
    settle(engine)
    connection = engine.connect()
    transaction = connection.begin()
    connection.execute(text("DELETE FROM objects WHERE id=:id"), {"id": identity})
    assert barrier.blocked(connection, tenant, [source])
    transaction.rollback(); connection.close()
    with engine.connect() as connection:
        assert not barrier.blocked(connection, tenant, [source])
        assert connection.execute(select(barrier.pending)).first() is None


def test_partial_wave_assignment_keeps_last_denominator_until_final_ack(fixture, monkeypatch):
    from app import main, console_read_facts as facts
    engine, factory, _, source = fixture
    with factory() as session:
        wave = main.Wave(source_id=source, name="materializing", max_bytes=10000,
            restore_days=3, restore_tier="BULK", status="TRANSFERRING")
        session.add(wave); session.flush(); wave_id = wave.id
        for obj in session.scalars(select(main.ObjectRecord).where(main.ObjectRecord.source_id == source)):
            obj.wave_id = wave.id
        session.commit()
    settle(engine)
    panels.configure_reader(engine, "waves", source, promote=True)
    with factory() as session:
        before = panels.read(session, "waves", source)
        assert before["items"][0]["objects"] == 3
        session.add_all([main.ObjectRecord(source_id=source, wave_id=wave_id, object_key="new-"+str(number),
            size_bytes=1, storage_class="STANDARD", state="WAVE_ASSIGNED") for number in range(20)])
        session.commit()
    for _ in range(3):
        rm.consume(engine, batch_size=1)
    with engine.begin() as connection:
        tenant = rm.state(connection)["tenant_id"]
        # Make this existing publication the oldest runnable job to exercise
        # the actual savepoint/backoff path while membership is still partial.
        connection.execute(update(facts.panel_jobs).where(facts.panel_jobs.c.family == "waves",
            facts.panel_jobs.c.scope_id == source).values(queued_at=rm.now()-timedelta(days=1), due_at=rm.now()))
        panels.tick(connection, rm.state(connection), rm.state(connection)["version"]+1)
        assert barrier.blocked(connection, tenant, [source])
        assert connection.execute(select(facts.panel_jobs.c.error_code).where(
            facts.panel_jobs.c.family == "waves", facts.panel_jobs.c.scope_id == source)).scalar_one() == "MEMBERSHIP_PENDING"
    with factory() as session:
        during = panels.read(session, "waves", source)
    assert during["items"] == before["items"]
    assert during["read_model"]["availability"] == "STALE"
    assert "MEMBERSHIP_CHANGES_PENDING" in during["read_model"]["reason_codes"]
    fixed = rm.now()+timedelta(seconds=2)
    monkeypatch.setattr(rm, "now", lambda: fixed)
    settle(engine)
    with factory() as session:
        after = panels.read(session, "waves", source)
    assert after["items"][0]["objects"] == 23
    assert after["items"][0]["bytes"] == 2020
    assert after["read_model"]["availability"] == "AVAILABLE"


def test_v26_upgrade_enrols_existing_outbox_without_startup_inventory_queries(fixture):
    from app import console_flight_live_inputs, main, production_migrations as migrations
    engine, factory, _, source = fixture
    with factory() as session:
        wave = main.Wave(source_id=source, name="upgrading", max_bytes=10000,
            restore_days=3, restore_tier="BULK", status="TRANSFERRING")
        session.add(wave); session.flush(); wave_id = wave.id
        for obj in session.scalars(select(main.ObjectRecord).where(main.ObjectRecord.source_id == source)):
            obj.wave_id = wave.id
        session.commit()
    settle(engine)
    panels.configure_reader(engine, "waves", source, promote=True)
    with factory() as session:
        session.add_all([main.ObjectRecord(source_id=source, wave_id=wave_id, object_key="upgrade-"+str(number),
            size_bytes=1, storage_class="STANDARD", state="WAVE_ASSIGNED") for number in range(20)])
        session.commit()
    with engine.begin() as connection:
        # A legacy database cannot contain the modern fixture's v148 live evidence.
        console_flight_live_inputs.metadata.drop_all(connection)
        connection.execute(text("CREATE TABLE raijin_schema_revisions (version INTEGER PRIMARY KEY,description TEXT NOT NULL,checksum TEXT)"))
        for version in range(1, 29):
            description = migrations.MIGRATION_DESCRIPTIONS[version]
            connection.execute(text("INSERT INTO raijin_schema_revisions VALUES (:v,:d,:c)"),
                {"v": version, "d": description, "c": migrations.migration_checksum(version, description)})
        # v26 had the ordinary outbox but neither membership marks nor an
        # enrollment checkpoint. Do not erase its operational changes.
        connection.execute(barrier.pending.delete())
        connection.execute(barrier.checkpoint.delete())
    statements = []
    def capture(_c, _cur, sql, *_args):
        statements.append(sql.lower())
    from sqlalchemy import event
    event.listen(engine, "before_cursor_execute", capture)
    try:
        assert migrations.migrate(engine, main.Base.metadata) == migrations.PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert not any(sql.startswith("select") and marker in sql for sql in statements
                   for marker in ("from objects", "from transfer_queue_items"))
    with factory() as session:
        before = panels.read(session, "waves", source)
    assert before["items"][0]["objects"] == 3
    assert "MEMBERSHIP_UPGRADE_PENDING" in before["read_model"]["reason_codes"]
    rm.consume(engine, batch_size=1)
    with engine.begin() as connection:
        tenant = rm.state(connection)["tenant_id"]
        assert barrier.advance(connection, tenant, 1) == 1
        assert not barrier.ready(connection, tenant)
        barrier.advance(connection, tenant, 100)
        assert barrier.ready(connection, tenant) and barrier.blocked(connection, tenant, [source])
    with factory() as session:
        assert panels.read(session, "waves", source)["items"][0]["objects"] == 3
    settle(engine)
    with factory() as session:
        assert panels.read(session, "waves", source)["items"][0]["objects"] == 23
