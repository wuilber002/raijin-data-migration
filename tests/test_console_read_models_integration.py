"""Full-model shadow comparison and automatic executive HTTP-reader contract."""

from datetime import datetime, timedelta, timezone
import os
from pathlib import Path
import runpy

os.environ.setdefault("DATABASE_URL", "sqlite+pysqlite:///:memory:")
os.environ.setdefault("POSTGRES_PASSWORD_FILE", "/tmp/raijin-test-password")

import pytest
from fastapi import HTTPException
from sqlalchemy import BigInteger, create_engine, delete, event, select, text
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker

from app import main, maintenance, console_read_models as rm
from app import executive_export_policy
from app import console_flight_dto_inputs as flight_inputs
from app import console_flight_private_comparisons as flight_comparisons
from app import console_flight_private_publications as flight_publications
from app import console_flight_scope_builds as flight_scopes
from app import console_flight_scope_labels as flight_labels
from app import console_flight_scope_waves as flight_scope_waves
from test_console_read_models import settle


@compiles(BigInteger, "sqlite")
def integer_primary_key(_type, _compiler, **_kwargs):
    return "INTEGER"


@pytest.fixture
def fixture():
    engine = create_engine("sqlite+pysqlite:///:memory:")
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        maintenance.locked_control(connection)
        rm.install(connection)
        executive_export_policy.install(connection)
    with factory() as session:
        session.add(main.RuntimeSettings(id=1))
        project = main.MigrationProject(name="Executive fixture")
        session.add(project); session.flush()
        source = main.Source(name="source", s3_bucket="aws-source", aws_region="sa-east-1",
            destination_bucket="oci-dest", migration_project_id=project.id,
            status="DISCOVERED", discovery_completed_at=datetime.now(timezone.utc))
        session.add(source); session.flush()
        session.add_all([
            main.ObjectRecord(source_id=source.id,object_key="copied",size_bytes=1000,
                storage_class="STANDARD",state="TRANSFERRED",transferred_at=datetime.now(timezone.utc)),
            main.ObjectRecord(source_id=source.id,object_key="adopted",size_bytes=500,
                storage_class="GLACIER",state="PRESENT_IN_DESTINATION"),
            main.ObjectRecord(source_id=source.id,object_key="waiting",size_bytes=500,
                storage_class="GLACIER",state="DISCOVERED"),
        ])
        session.commit()
        project_id, source_id = project.id, source.id
    rm.start_bootstrap(engine)
    settle(engine)
    yield engine, factory, project_id, source_id
    engine.dispose()


def test_automatic_executive_reader_reuses_published_totals_and_confirmed_coverage(fixture):
    engine, factory, project_id, source_id = fixture
    with factory() as session:
        original = main.migration_project_executive_summary(project_id, session=session)
    with engine.connect() as connection:
        projected = rm.published_payload(connection, "executive", project_id)
        assert rm.validate_executive(connection, project_id)["matches"]
    assert projected["total_files"] == original["total_files"] == 3
    assert projected["total_oci_files"] == original["total_oci_files"] == 2
    assert projected["total_copied_percentage"] == original["total_copied_percentage"] == 75
    assert projected["sources"][0]["aws"] == original["sources"][0]["aws"]
    aws = projected["sources"][0]["aws"]
    assert sum(t["objects"] for t in aws["tier_totals"].values()) == aws["bucket_files"]
    assert sum(t["bytes"] for t in aws["tier_totals"].values()) == aws["bucket_size_bytes"]
    assert projected["sources"][0]["source_last_transfer_unix_timestamp"] > 0


def test_private_empty_flight_candidate_repeatedly_matches_real_legacy_compositor(
        fixture, monkeypatch):
    """Exercise the inactive rollout gate against the actual public composer."""
    engine, factory, _project_id, source_id = fixture
    with engine.begin() as connection:
        flight_scope_waves.install(connection)
        flight_labels.install(connection)
        flight_scopes.install(connection)
        flight_comparisons.install(connection)
        flight_publications.install(connection)
        current = rm.state(connection)
        flight_scope_waves.request(connection, current)
        flight_inputs.prepare_upgrade(connection)
    for _ in range(100):
        rm.consume(engine, batch_size=10)
        with engine.connect() as connection:
            current = rm.state(connection)
            if flight_scope_waves.ready(connection, current):
                break
    else:
        pytest.fail('Flight scope replay did not settle')

    with engine.begin() as connection:
        current = rm.state(connection)
        assert flight_scope_waves.ready(connection, current)
        owner = flight_scopes.begin(connection, current, source_id=source_id)
        generation = owner['generation']
        assert flight_scopes.reference_turn(
            connection, current, generation, 8)['phase'] == 'CAPACITY'
        assert flight_scopes.capacity_turn(
            connection, current, generation, 8)['phase'] == 'LANE'
        assert flight_scopes.lane_turn(
            connection, current, generation, 8)['phase'] == 'DTO'
        assert flight_scopes.dto_turn(
            connection, current, generation)['phase'] == 'VERIFY'
        assert flight_scopes.verify_turn(
            connection, current, generation)['phase'] == 'DONE'

    base = rm.now().replace(microsecond=0) - timedelta(seconds=60)
    expected = None
    for offset in (0, 30, 60):
        observed_at = base + timedelta(seconds=offset)
        monkeypatch.setattr(main, 'utcnow', lambda value=observed_at: value)
        with factory() as session:
            legacy = main.flight_board(source_id=source_id, run_id=None,
                                       project_id=None, session=session)
        with engine.begin() as connection:
            current = rm.state(connection)
            receipt = flight_comparisons.compare(connection, current,
                legacy=legacy, now=observed_at, source_id=source_id)
            assert receipt['state'] == 'MATCH'
            # SQLite's clock cannot be advanced by monkeypatch. Preserve the
            # real collection cadence explicitly; production stores DB time.
            connection.execute(flight_comparisons.receipts.update().where(
                flight_comparisons.receipts.c.tenant_id
                    == current['tenant_id'],
                flight_comparisons.receipts.c.receipt_id
                    == receipt['receipt_id']).values(compared_at=observed_at))
        expected = legacy

    statements = []

    def capture(_connection, _cursor, statement, _params, _context, _many):
        statements.append(statement.lower())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        with engine.begin() as connection:
            current = rm.state(connection)
            pointer = flight_publications.promote(
                connection, current, source_id=source_id)
            published = flight_publications.load(connection, current,
                now=base + timedelta(seconds=60), source_id=source_id)
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert pointer['match_count'] == 3
    assert published == expected
    assert not any((' from waves ' in statement
                    or ' from objects ' in statement
                    or ' from transfer_queue_items ' in statement)
                   for statement in statements)


def test_copy_delta_does_not_recompose_or_republish_inactive_project(fixture,monkeypatch):
    engine,factory,project_id,source_id=fixture
    with factory.begin() as session:
        other=main.MigrationProject(name='Inactive project');session.add(other);session.flush()
        source=main.Source(name='inactive',s3_bucket='idle',aws_region='sa-east-1',destination_bucket='dest',
            migration_project_id=other.id,status='DISCOVERED',discovery_completed_at=rm.now())
        session.add(source);session.flush()
        session.add(main.ObjectRecord(source_id=source.id,object_key='old-copy',size_bytes=73,
            storage_class='STANDARD',state='TRANSFERRED',transferred_at=rm.now()))
        other_id=other.id
    settle(engine)
    def saved():
        with engine.connect() as c:
            return dict(c.execute(select(rm.snapshots).where(rm.snapshots.c.scope_type=='executive',
                rm.snapshots.c.scope_id==other_id)).mappings().one())
    before=saved()
    calls=[]
    original=rm.executive_contract
    def compose(project,rows):
        calls.append(project['id']);return original(project,rows)
    monkeypatch.setattr(rm,'executive_contract',compose)
    with factory.begin() as session:
        record=session.scalar(select(main.ObjectRecord).where(main.ObjectRecord.source_id==source_id,
            main.ObjectRecord.object_key=='waiting'))
        record.state='TRANSFERRED';record.transferred_at=rm.now()
    settle(engine)
    assert calls and set(calls)=={project_id}
    assert saved()==before
    with engine.connect() as c:
        point=rm.published_payload(c,'executive',project_id)
    assert point['total_files']==3 and point['total_oci_files']==3
    assert point['total_size_bytes']==2000 and point['total_oci_size_bytes']==2000


def test_promoted_reader_and_existing_csv_do_not_query_object_inventory(fixture):
    engine, factory, project_id, source_id = fixture
    assert rm.promote_executive(engine, project_id)["matches"]
    queries = []
    def capture(_connection, _cursor, sql, *_args):
        queries.append(sql.lower())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        with factory() as session:
            payload = main.migration_project_executive_summary(project_id, session=session)
            csv = main.export_migration_project_executive_summary(project_id, session=session)
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert payload["read_model"]["availability"] == "AVAILABLE"
    assert csv.status_code == 303  # CSV automation now owns the manual lifecycle.
    assert csv.headers['location'] == f'/?executive_csv_project={project_id}'
    assert not any("from objects" in sql or "join objects" in sql or "from transfer_queue_items" in sql for sql in queries)


def test_missing_projection_reports_preparation_without_fallback(fixture):
    engine, factory, project_id, source_id = fixture
    rm.promote_executive(engine, project_id)
    with engine.begin() as connection:
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type == "executive"))
    with factory() as session:
        payload = main.migration_project_executive_summary(project_id, session=session)
    assert payload["state"] == "PREPARING"
    assert payload["read_model"]["availability"] == "PREPARING"


def test_promoted_incompatible_projection_fails_without_legacy_inventory_query(fixture):
    engine, factory, project_id, _ = fixture
    rm.promote_executive(engine, project_id)
    with engine.begin() as connection:
        connection.execute(rm.snapshots.update().where(rm.snapshots.c.scope_type == "executive").values(contract_version=999))
    observed = []
    def capture(_c, _cur, sql, *_args):
        observed.append(sql.lower())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        with factory() as session, pytest.raises(HTTPException) as failure:
            main.migration_project_executive_summary(project_id, session=session)
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert failure.value.status_code == 503
    assert not any("from objects" in sql or "from transfer_queue_items" in sql for sql in observed)


def test_published_metadata_does_not_change_each_second_and_invalidate_etags(fixture, monkeypatch):
    engine, _, project_id, _ = fixture
    with engine.connect() as connection:
        first = rm.published_payload(connection, "executive", project_id)
    clock = rm.now()
    monkeypatch.setattr(rm, "now", lambda: clock + timedelta(seconds=5))
    with engine.connect() as connection:
        second = rm.published_payload(connection, "executive", project_id)
    assert rm.dumps(first) == rm.dumps(second)
    assert "lag_seconds" not in second["read_model"]


def test_cli_status_does_not_start_bootstrap_and_tick_passes_explicit_budget(fixture, monkeypatch, capsys):
    engine, _, _, _ = fixture
    cli = runpy.run_path("scripts/console-read-models.py")["main"]
    monkeypatch.setitem(cli.__globals__, "engine", engine)
    monkeypatch.setattr("sys.argv", ["console-read-models.py", "status"])
    assert cli() == 0
    assert '"count_lower_bound": 0' in capsys.readouterr().out
    observed = []
    monkeypatch.setattr(rm, "consume", lambda _e, **kw: observed.append(kw) or {"state": "SHADOW"})
    monkeypatch.setattr("sys.argv", ["console-read-models.py", "tick", "--confirm", "--batch-size", "31", "--budget-seconds", ".5"])
    assert cli() == 0
    assert observed == [{"batch_size": 31, "budget_seconds": .5}]


@pytest.mark.parametrize("args", [["--batch-size", "1001"], ["--budget-seconds", "nan"], ["--budget-seconds", "inf"]])
def test_cli_invalid_budget_never_admits_a_unit(monkeypatch, args):
    cli = runpy.run_path("scripts/console-read-models.py")["main"]
    monkeypatch.setattr(rm, "consume", lambda *_a, **_k: pytest.fail("Invalid input admitted work"))
    monkeypatch.setattr("sys.argv", ["console-read-models.py", "tick", "--confirm", *args])
    with pytest.raises(SystemExit) as failure:
        cli()
    assert failure.value.code == 2


def test_demote_is_explicit_and_keeps_projection_and_capture(fixture):
    engine, factory, project_id, source_id = fixture
    rm.promote_executive(engine, project_id)
    rm.demote_executive(engine, project_id)
    with engine.connect() as connection:
        assert rm.route_enabled(connection, "executive", project_id) is False
        assert rm.state(connection)["capture_enabled"] is True
        assert rm.published_payload(connection, "executive", project_id)["total_files"] == 3


def test_project_reassociation_refreshes_both_owners_without_object_rescan(fixture):
    engine, factory, old_project, source_id = fixture
    with factory() as session:
        project = main.MigrationProject(name="New owner")
        session.add(project); session.flush()
        session.get(main.Source, source_id).migration_project_id = project.id
        session.commit()
        new_project = project.id
    settle(engine)
    with engine.connect() as connection:
        assert rm.published_payload(connection, "executive", old_project)["source_count"] == 0
        assert rm.published_payload(connection, "executive", new_project)["total_files"] == 3


def test_unknown_inventory_does_not_turn_into_confirmed_empty_source(fixture):
    engine, factory, project_id, source_id = fixture
    with factory() as session:
        source = main.Source(name="not-discovered",s3_bucket="pending",aws_region="sa-east-1",
            destination_bucket="oci-pending",migration_project_id=project_id,status="CONFIGURED")
        session.add(source);session.commit()
    settle(engine)
    with engine.connect() as connection:
        payload = rm.published_payload(connection, "executive", project_id)
    assert payload["inventory_available"] is False
    assert payload["total_files"] is None
    assert payload["sources"][0]["aws"]["bucket_files"] is None
    with pytest.raises(rm.ProjectionUnavailable, match="inventários completos"):
        rm.promote_executive(engine, project_id)


def test_source_rename_and_metadata_do_not_require_second_contribution_ledger(fixture):
    engine, factory, project_id, source_id = fixture
    with factory() as session:
        session.get(main.Source, source_id).name="Renamed"
        session.commit()
    settle(engine)
    with engine.connect() as connection:
        payload = rm.published_payload(connection, "executive", project_id)
    assert payload["sources"][0]["source_name"] == "Renamed"
    assert payload["total_files"] == 3


@pytest.mark.parametrize("action,cancel", [("rebuild-source", False), ("cancel-source-rebuild", True)])
def test_cli_rebuild_configuration_is_explicit_and_never_runs_the_builder(monkeypatch, capsys, action, cancel):
    cli = runpy.run_path("scripts/console-read-models.py")["main"]
    observed = []
    def configure(_engine, source, **options):
        observed.append((source, options))
        return {"source_id": source, "inventory_scanned": False}
    monkeypatch.setattr(rm.inventory, "configure_rebuild", configure)
    monkeypatch.setattr("sys.argv", ["console-read-models.py", action, "--source-id", "34", "--confirm"])
    assert cli() == 0
    assert observed == [(34, {"cancel": cancel})]
    assert '"inventory_scanned": false' in capsys.readouterr().out


@pytest.mark.parametrize("arguments", [[], ["--source-id", "0", "--confirm"],
                                       ["--source-id", "34"], ["--confirm"]])
def test_cli_rebuild_requires_confirmation_and_positive_source(monkeypatch, arguments):
    cli = runpy.run_path("scripts/console-read-models.py")["main"]
    monkeypatch.setattr(rm.inventory, "configure_rebuild", lambda *_a, **_kw: pytest.fail("Unsafe request reached database"))
    monkeypatch.setattr("sys.argv", ["console-read-models.py", "rebuild-source", *arguments])
    with pytest.raises(SystemExit) as failure:
        cli()
    assert failure.value.code == 2
