"""Scoped pilot capture/traversal never enrols another project's inventory."""

from datetime import datetime, timezone
import json
import runpy

import pytest
from sqlalchemy import create_engine, delete, event, select, text
from sqlalchemy.orm import sessionmaker

from app import main, maintenance, console_read_models as rm, console_read_scope as scopes
from test_console_read_models import settle
from test_console_read_models_integration import integer_primary_key  # SQLite BIGINT PK compilation


@pytest.fixture
def pilot():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        maintenance.locked_control(connection)
        rm.install(connection)
    with factory() as session:
        session.add(main.RuntimeSettings(id=1))
        projects, sources, waves = [], [], []
        for index in range(2):
            project = main.MigrationProject(name=f"project-{index}")
            session.add(project); session.flush(); projects.append(project.id)
            source = main.Source(name=f"source-{index}", s3_bucket=f"bucket-{index}",
                aws_region="sa-east-1", destination_bucket=f"oci-{index}", migration_project_id=project.id,
                status="DISCOVERED", discovery_completed_at=datetime.now(timezone.utc))
            session.add(source); session.flush(); sources.append(source.id)
            wave = main.Wave(source_id=source.id, name=f"wave-{index}", max_bytes=10**9,
                restore_days=3, restore_tier="BULK", status="TRANSFERRING")
            session.add(wave); session.flush(); waves.append(wave.id)
            for number in range(12):
                # Keys deliberately disagree with identity order and repeat.
                obj = main.ObjectRecord(source_id=source.id, wave_id=wave.id,
                    object_key=str(12-number//2), version_id=str(number), size_bytes=10,
                    storage_class="STANDARD", state="RESTORED")
                session.add(obj); session.flush()
                session.add(main.TransferQueueItem(source_id=source.id, wave_id=wave.id,
                    object_id=obj.id, project_id=project.id, size_bytes=10,
                    state=["READY", "LEASED", "RETRY_WAIT"][number % 3]))
        session.commit()
    yield engine, factory, projects, sources, waves
    engine.dispose()


@pytest.mark.parametrize("kind", ["project", "source"])
def test_pilot_indexes_only_its_frozen_inventory_and_durable_queue(pilot, kind):
    engine, factory, projects, sources, waves = pilot
    options = {kind + "_id": projects[0] if kind == "project" else sources[0]}
    rm.start_bootstrap(engine, **options)
    settle(engine)
    with engine.connect() as connection:
        control = rm.state(connection)
        assert scopes.configuration(connection)["source_ids"] == {sources[0]}
        ledger_sources = {json.loads(raw)["s"] for raw in connection.execute(
            select(rm.ledger.c.payload_json).where(rm.ledger.c.entity_type.in_(["objects", "transfer_queue_items"]))).scalars()}
        assert ledger_sources == {sources[0]}
        snapshot = rm.published_payload(connection, "source", sources[0])
        assert snapshot["all_totals"]["objects"] == 12
        assert sum(entry["objects"] for entry in snapshot["queue"].values()) == 12
        assert rm.status_report(connection)["activation_scope"] == {"kind": kind.upper(),
            "identity": projects[0] if kind == "project" else sources[0], "source_count": 1}
        assert connection.execute(select(scopes.cursors.c.owner_id).where(scopes.cursors.c.done.is_(False))).first() is None
        for family, identity in (("source", sources[1]), ("executive", projects[1]), ("ui/sources", 0)):
            with pytest.raises(rm.ProjectionUnavailable, match="cobertura"):
                rm.published_payload(connection, family, identity)
    # Repeating the same explicit cohort is idempotent; accidental global
    # activation is rejected rather than silently resetting or expanding it.
    assert rm.start_bootstrap(engine, **options)["generation"] == control["generation"]
    with pytest.raises(ValueError, match="different bootstrap cohort"):
        rm.start_bootstrap(engine)


def test_source_pilot_cannot_publish_queue_drain_counts_for_uncaptured_durable_project_owners(pilot):
    engine, _, projects, _, _ = pilot
    rm.start_bootstrap(engine, project_id=projects[0]); settle(engine)
    with engine.connect() as connection:
        assert not scopes.covers_reader(connection, "transfer-queue", projects[0])
        assert not scopes.covers_reader(connection, "operations", projects[0])
        with pytest.raises(rm.ProjectionUnavailable, match="cobertura"):
            rm.published_payload(connection, "ui/transfer-queue", projects[0])
    rm.expand_bootstrap(engine)
    settle(engine)
    with engine.connect() as connection:
        assert scopes.covers_reader(connection, "transfer-queue", projects[0])
        assert scopes.covers_reader(connection, "operations", projects[0])
        assert rm.published_payload(connection, "ui/transfer-queue", projects[0])["project_id"] == projects[0]
        assert rm.published_payload(connection, "ui/operations", projects[0])["objects"] == 12


def test_capture_excludes_foreign_objects_but_compensates_cross_source_moves(pilot):
    engine, factory, projects, sources, waves = pilot
    rm.start_bootstrap(engine, project_id=projects[0]); settle(engine)
    with engine.begin() as connection:
        connection.execute(text("UPDATE objects SET size_bytes=20 WHERE source_id=:id"), {"id": sources[1]})
        assert connection.execute(select(rm.changes.c.entity_id)).first() is None
        moving = connection.execute(text("SELECT id FROM objects WHERE source_id=:id ORDER BY id LIMIT 1"), {"id": sources[0]}).scalar_one()
        connection.execute(text("UPDATE objects SET source_id=:source,wave_id=:wave WHERE id=:id"),
            {"source": sources[1], "wave": waves[1], "id": moving})
        assert connection.execute(select(rm.changes.c.entity_id).where(rm.changes.c.entity_type == "objects")).scalar_one() == moving
    settle(engine)
    with engine.connect() as connection:
        assert rm.published_payload(connection, "source", sources[0])["all_totals"]["objects"] == 11
        assert connection.execute(select(rm.ledger.c.entity_id).where(
            rm.ledger.c.entity_type == "objects", rm.ledger.c.entity_id == moving)).first() is None
    with engine.begin() as connection:
        connection.execute(text("UPDATE objects SET source_id=:source,wave_id=:wave WHERE id=:id"),
            {"source": sources[0], "wave": waves[0], "id": moving})
    settle(engine)
    with engine.connect() as connection:
        assert rm.published_payload(connection, "source", sources[0])["all_totals"]["objects"] == 12


def test_pilot_and_expansion_check_at_most_one_more_source_than_the_cohort(pilot):
    engine, _, projects, sources, _ = pilot
    rm.start_bootstrap(engine, project_id=projects[0])
    settle(engine)
    with engine.connect() as connection:
        assert scopes.covers_project(connection, projects[0])
        assert not scopes.covers_project(connection, projects[1])
        assert not scopes.covers_project(connection, 12345)
        assert not scopes.covers_reader(connection, 'discovery-queue', 0)
    rm.expand_bootstrap(engine)
    with engine.begin() as connection:
        assert scopes.retain_during_expansion(connection, 'ui/deep-audits', projects[0])
        connection.execute(text('UPDATE sources SET migration_project_id=:project WHERE id=:source'),
                           dict(project=projects[0], source=sources[1]))
        statements = []
        event.listen(connection, 'before_cursor_execute',
                     lambda _, cursor, sql, params, *args: statements.append((sql, params)))
        assert not scopes.retain_during_expansion(connection, 'ui/deep-audits', projects[0])
        assert not scopes.retain_during_expansion(connection, 'ui/active-operations', 0)
        assert len(statements) == 2
        assert all('LIMIT' in sql and params[-1] == 2 for sql, params in statements)


def test_a_new_source_is_not_silently_added_to_pilot_or_reported_as_zero(pilot):
    engine, factory, projects, sources, waves = pilot
    rm.start_bootstrap(engine, project_id=projects[0]); settle(engine)
    rm.panels.configure_reader(engine, "project-summary", projects[0], promote=True)
    with factory() as session:
        session.add(main.Source(name="new source", s3_bucket="new", aws_region="sa-east-1",
            destination_bucket="new", migration_project_id=projects[0]))
        session.commit()
    with engine.connect() as connection:
        with pytest.raises(rm.ProjectionUnavailable, match="cobertura"):
            rm.published_payload(connection, "ui/project-summary", projects[0])
    with pytest.raises(rm.ProjectionUnavailable, match="cobertura"):
        rm.inventory.configure_rebuild(engine, sources[1])


@pytest.mark.parametrize("options", [{"project_id": 0}, {"source_id": -1},
    {"project_id": 1, "source_id": 1}, {"project_id": 999}, {"source_id": 999}])
def test_invalid_scope_does_not_enable_capture(pilot, options):
    engine = pilot[0]
    with pytest.raises(ValueError):
        rm.start_bootstrap(engine, **options)
    with engine.connect() as connection:
        assert rm.state(connection)["capture_enabled"] is False
        assert connection.execute(select(scopes.activation)).first() is None


def test_missing_cursor_index_is_not_built_implicitly(pilot):
    engine, _, projects, _, _ = pilot
    with engine.begin() as connection:
        connection.execute(text("DROP INDEX ix_objects_source_key_id"))
    with pytest.raises(ValueError, match="cursor index"):
        rm.start_bootstrap(engine, project_id=projects[0])
    with engine.connect() as connection:
        assert rm.state(connection)["capture_enabled"] is False


def test_scope_configuration_cannot_read_another_tenants_cohort(pilot):
    engine = pilot[0]
    with engine.begin() as connection:
        connection.execute(scopes.activation.insert().values(tenant_id="other-tenant", kind="SOURCE", identity=999))
        connection.execute(scopes.members.insert().values(tenant_id="other-tenant", source_id=999))
        assert scopes.configuration(connection)["kind"] == "ALL"
    rm.start_bootstrap(engine, project_id=pilot[2][0])
    with engine.connect() as connection:
        assert scopes.configuration(connection)["source_ids"] == {pilot[3][0]}


def test_explicit_global_expansion_preserves_pilot_and_captures_other_source(pilot):
    engine, _, projects, sources, _ = pilot
    rm.start_bootstrap(engine, project_id=projects[0]); settle(engine)
    with engine.connect() as connection:
        before = rm.published_payload(connection, "source", sources[0])
    state = rm.expand_bootstrap(engine)
    assert state["state"] == "BUILDING" and state["baseline_complete"] is False
    with engine.connect() as connection:
        assert scopes.configuration(connection)["kind"] == "ALL"
        assert rm.published_payload(connection, "source", sources[0])["totals"] == before["totals"]
        assert rm.published_payload(connection, "source", sources[0])["read_model"]["availability"] == "STALE"
        with pytest.raises(rm.ProjectionUnavailable, match="Preparando"):
            rm.published_payload(connection, "source", sources[1])
    settle(engine)
    with engine.connect() as connection:
        for source in sources:
            assert rm.published_payload(connection, "source", source)["all_totals"]["objects"] == 12
        assert rm.published_payload(connection, "source", sources[0])["totals"] == before["totals"]
        version = rm.state(connection)["version"]
    assert rm.expand_bootstrap(engine)["version"] == version  # no repeated rebuild
    with engine.begin() as connection:
        connection.execute(text("UPDATE objects SET size_bytes=20 WHERE source_id=:id"), {"id": sources[1]})
        assert connection.execute(select(rm.changes.c.entity_id).where(rm.changes.c.entity_type == "objects")).first() is not None
    settle(engine)
    with engine.connect() as connection:
        assert rm.published_payload(connection, "source", sources[1])["totals"]["bytes"] == 240


@pytest.mark.parametrize("arguments,expected", [(["--project-id", "11"], {"project_id": 11, "source_id": None}),
    (["--source-id", "34"], {"project_id": None, "source_id": 34}),
    (["--all"], {"project_id": None, "source_id": None})])
def test_cli_passes_the_explicit_bootstrap_scope_without_loading_inventory(monkeypatch, capsys, arguments, expected):
    cli = runpy.run_path("scripts/console-read-models.py")["main"]
    observed = []
    def start(_engine, **options):
        observed.append(options)
        return {"inventory_scanned": False}
    monkeypatch.setattr(rm, "start_bootstrap", start)
    monkeypatch.setattr("sys.argv", ["console-read-models.py", "start-bootstrap", *arguments, "--confirm"])
    assert cli() == 0 and observed == [expected]
    assert '"inventory_scanned": false' in capsys.readouterr().out


@pytest.mark.parametrize("action,arguments", [("expand-bootstrap", []), ("expand-bootstrap", ["--all", "--source-id", "1"]),
    ("start-bootstrap", ["--project-id", "1", "--source-id", "2"]), ("start-bootstrap", ["--all", "--project-id", "1"]),
    ("start-bootstrap", ["--source-id", "0"])])
def test_cli_rejects_ambiguous_or_implicit_expansion(monkeypatch, action, arguments):
    cli = runpy.run_path("scripts/console-read-models.py")["main"]
    monkeypatch.setattr(rm, "start_bootstrap", lambda *_a, **_kw: pytest.fail("Invalid scope reached database"))
    monkeypatch.setattr(rm, "expand_bootstrap", lambda *_a, **_kw: pytest.fail("Invalid expansion reached database"))
    monkeypatch.setattr("sys.argv", ["console-read-models.py", action, *arguments, "--confirm"])
    with pytest.raises(SystemExit) as error:
        cli()
    assert error.value.code == 2
