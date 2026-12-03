"""Real transaction boundaries for last-complete generation publication."""

from concurrent.futures import ThreadPoolExecutor
from threading import Event

import pytest
from sqlalchemy import select, text
from sqlalchemy.exc import DBAPIError

from app import console_read_models as rm
from app import console_inventory_generations as inv
from test_console_read_models import obj, settle
from test_console_read_models_postgres import postgres


@pytest.fixture
def inventory_postgres(postgres):
    with postgres.begin() as connection:
        connection.execute(text("ALTER TABLE sources ADD COLUMN status TEXT, ADD COLUMN discovery_completed_at TIMESTAMPTZ, "
            "ADD COLUMN discovery_requested_at TIMESTAMPTZ, ADD COLUMN discovery_generation INTEGER, "
            "ADD COLUMN migration_project_id BIGINT"))
        connection.execute(text("CREATE TABLE migration_projects(id BIGINT PRIMARY KEY, name TEXT)"))
        connection.execute(text("INSERT INTO migration_projects VALUES(1,'Test project')"))
        connection.execute(text("INSERT INTO sources VALUES(1,'DISCOVERED',now(),now(),1,1)"))
        for identity in (1, 2, 3, 9):
            obj(connection, identity=identity, state="TRANSFERRED", size=10)
        rm.install(connection)
    rm.start_bootstrap(postgres)
    settle(postgres)
    yield postgres


def begin_rebuild(engine):
    with engine.begin() as connection:
        connection.execute(text("UPDATE sources SET discovery_generation=2,discovery_completed_at=clock_timestamp() WHERE id=1"))
    rm.consume(engine, batch_size=1)  # Apply source change, with no member budget.
    rm.consume(engine, batch_size=1)  # Begin candidate and copy first member.
    with engine.connect() as connection:
        head = connection.execute(select(inv.heads)).mappings().one()
        assert head["building_generation"]
        return dict(head)


def executive(engine):
    with engine.connect() as connection:
        return rm.published_payload(connection, "executive", 1)


def test_generation_source_and_project_become_visible_only_after_commit(inventory_postgres, monkeypatch):
    engine = inventory_postgres
    before = executive(engine)
    head = begin_rebuild(engine)
    original = rm._publish_projects
    entered, release = Event(), Event()
    def paused(*args, **kwargs):
        original(*args, **kwargs)
        entered.set()
        assert release.wait(8)
    monkeypatch.setattr(rm, "_publish_projects", paused)
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(rm.consume, engine)
        try:
            assert entered.wait(5)
            during = executive(engine)
            assert during["sources"][0]["inventory_generation"] == before["sources"][0]["inventory_generation"]
            with engine.connect() as connection:
                source = rm.published_payload(connection, "source", 1)
                assert source["managerial"]["inventory_generation"] == head["active_generation"]
        finally:
            release.set()
        future.result(timeout=5)
    after = executive(engine)
    assert after["sources"][0]["inventory_generation"] == head["building_generation"]
    assert after["total_size_bytes"] == 40


def test_new_discovery_writer_lock_rolls_back_builder_instead_of_crossing_boundary(inventory_postgres):
    engine = inventory_postgres
    before = executive(engine)
    head = begin_rebuild(engine)
    writer = engine.connect()
    transaction = writer.begin()
    try:
        writer.execute(text("UPDATE sources SET status='DISCOVERING',discovery_completed_at=NULL WHERE id=1"))
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(rm.consume, engine)
            with pytest.raises(DBAPIError):
                future.result(timeout=5)
        assert executive(engine)["sources"][0]["inventory_generation"] == before["sources"][0]["inventory_generation"]
        transaction.commit()
    finally:
        if transaction.is_active:
            transaction.rollback()
        writer.close()
    settle(engine)
    with engine.connect() as connection:
        current = connection.execute(select(inv.heads)).mappings().one()
        assert current["active_generation"] == head["active_generation"]
        assert current["building_generation"] is None


def test_late_committed_identity_below_candidate_cursor_is_included(inventory_postgres):
    engine = inventory_postgres
    head = begin_rebuild(engine)
    rm.consume(engine, batch_size=3)  # Cursor reaches 9, but EOF not published yet.
    writer = engine.connect()
    transaction = writer.begin()
    try:
        obj(writer, identity=4, state="TRANSFERRED", size=7)
        # A not-yet-committed change is not visible; commit before the next
        # admitted unit. The outbox, not cursor position, carries this update.
        transaction.commit()
    finally:
        if transaction.is_active:
            transaction.rollback()
        writer.close()
    settle(engine)
    payload = executive(engine)
    assert payload["sources"][0]["inventory_generation"] == head["building_generation"]
    assert payload["total_files"] == 5 and payload["total_size_bytes"] == 47


def test_source_lock_is_held_through_atomic_publication(inventory_postgres, monkeypatch):
    engine = inventory_postgres
    begin_rebuild(engine)
    original = rm._publish_projects
    entered, release = Event(), Event()
    def paused(*args, **kwargs):
        original(*args, **kwargs)
        entered.set()
        assert release.wait(8)
    monkeypatch.setattr(rm, "_publish_projects", paused)
    with ThreadPoolExecutor(max_workers=2) as pool:
        future = pool.submit(rm.consume, engine)
        try:
            assert entered.wait(5)
            def attempt():
                with engine.begin() as connection:
                    connection.execute(text("SET LOCAL lock_timeout='100ms'"))
                    connection.execute(text("UPDATE sources SET status='DISCOVERING',discovery_completed_at=NULL WHERE id=1"))
            writer = pool.submit(attempt)
            with pytest.raises(DBAPIError):
                writer.result(timeout=5)
        finally:
            release.set()
        future.result(timeout=5)


def test_complete_10k_inventory_keeps_last_summary_until_bounded_publication(inventory_postgres):
    engine = inventory_postgres
    before = executive(engine)
    with engine.begin() as connection:
        connection.execute(text("""INSERT INTO objects
          (id,source_id,wave_id,size_bytes,state,is_current_revision,storage_class)
          SELECT value,1,10,123,'TRANSFERRED',true,'STANDARD'
          FROM generate_series(10,10009) AS value"""))
        connection.execute(text("UPDATE sources SET discovery_generation=2,discovery_completed_at=clock_timestamp() WHERE id=1"))
    switched = False
    for _ in range(200):
        result = rm.consume(engine, batch_size=400)
        assert result["processed"] + result.get("inventory_processed", 0) <= 400
        payload = executive(engine)
        if payload["sources"][0]["inventory_generation"] == before["sources"][0]["inventory_generation"]:
            assert not switched
            assert payload["total_files"] == 4 and payload["total_size_bytes"] == 40
        else:
            switched = True
            assert payload["total_files"] == 10004
            assert payload["total_size_bytes"] == payload["total_oci_size_bytes"] == 1230040
        if result["state"] == "SHADOW" and not result.get("inventory_pending"):
            with engine.connect() as connection:
                if connection.execute(select(rm.changes.c.entity_id).limit(1)).first() is None:
                    break
    else:
        pytest.fail("Bounded complete inventory did not settle")
    assert switched
