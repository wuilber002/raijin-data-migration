"""Legacy/rollback readers must not hydrate unrelated immutable archive bodies.

This is a column-selection regression, not a representative-scale benchmark.
Promoted readers have their own bounded archive index and comparison coverage.
"""
import asyncio
from datetime import datetime, timezone
import json

import pytest
from fastapi import HTTPException
from sqlalchemy import event, select, text

from app import main
from test_restored_transfer_priority import session


@pytest.fixture
def archived(session):
    project = main.MigrationProject(name="archive-projection")
    source = main.Source(name="archive-projection", s3_bucket="dummy", aws_region="us-east-1",
                         destination_bucket="dummy", migration_project=project)
    outside = main.Source(name="outside", s3_bucket="outside", aws_region="us-east-1",
                          destination_bucket="outside")
    session.add_all([source, outside, main.RuntimeSettings(id=1)])
    session.flush()
    run = main.DynamicPipelineRun(source_id=source.id)
    saved = main.Wave(source_id=source.id, name="archived", status="PAUSED",
                      max_bytes=1024, restore_days=3, restore_tier="BULK")
    live = main.Wave(source_id=source.id, name="live", status="RESTORING",
                     max_bytes=1024, restore_days=3, restore_tier="BULK")
    unrelated = main.Wave(source_id=outside.id, name="outside", status="SUPERSEDED",
                          max_bytes=1024, restore_days=3, restore_tier="BULK")
    session.add_all([run, saved, live, unrelated])
    session.flush()
    items = [dict(id=n + 1, key=f"files/{n:04d}/" + "x" * 990, size_bytes=722,
                  state="WAVE_ASSIGNED", storage_class="DEEP_ARCHIVE", etag="dummy")
             for n in range(1024)]
    report = {"objects": len(items), "bytes": len(items) * 722, "status": "PAUSED",
              "summary": {"transferred_files": 37, "transferred_bytes": 12345},
              "evidence": {"preserve": ["all", "saved", "fields"]}}
    bodies = dict(report_json=json.dumps(report), objects_json=json.dumps(items),
                  manifest_csv="".join("dummy," + item["key"] + "\n" for item in items))
    created_at = datetime(2026, 12, 1, 12, tzinfo=timezone.utc)
    session.add_all([
        main.WaveRecoverySnapshot(wave_id=saved.id, successor_run_id=run.id,
                                  created_at=created_at, **bodies),
        # A different source's malformed body must never be read by a list.
        main.WaveRecoverySnapshot(wave_id=unrelated.id, successor_run_id=run.id,
                                  report_json="not-json", objects_json="not-json", manifest_csv="outside"),
        main.ObjectRecord(source_id=source.id, wave_id=live.id, object_key="live-object",
                          size_bytes=123, state=main.ObjectState.WAVE_ASSIGNED),
    ])
    session.commit()
    result = dict(project=project.id, source=source.id, saved=saved.id, live=live.id,
                  run=run.id, items=items, report=report, bodies=bodies)
    # No ORM identity-cache entry may hide a wide SELECT in the read under test.
    session.expunge_all()
    return result


async def streamed(response):
    return "".join([part.decode() if isinstance(part, bytes) else part
                    async for part in response.body_iterator])


@pytest.mark.parametrize("consumer", ["source", "project", "report", "delete-guard", "objects", "manifest"])
def test_each_reader_selects_only_the_archive_fields_it_uses(session, archived, consumer):
    statements = []
    fields = {
        "source": {"wave_id", "report_json"},
        "project": {"wave_id", "report_json"},
        "report": {"report_json", "successor_run_id", "created_at"},
        "delete-guard": {"wave_id"},
        "objects": {"objects_json"},
        "manifest": {"manifest_csv"},
    }[consumer]
    all_fields = set(main.WaveRecoverySnapshot.__table__.columns.keys())

    def guard(_connection, _cursor, statement, *_args):
        sql = " ".join(statement.lower().split())
        statements.append(sql)
        assert not sql.startswith(("insert ", "update ", "delete ")), sql
        if sql.startswith("select ") and " from wave_recovery_snapshots " in sql:
            projection = sql.split(" from ", 1)[0]
            for field in all_fields - fields:
                assert "wave_recovery_snapshots." + field not in projection, (
                    f"{consumer} fetched unused archive column {field}: {projection}"
                )

    if session.bind.dialect.name == "postgresql":
        session.execute(text("SET TRANSACTION READ ONLY"))
    connection = session.connection()
    event.listen(connection, "before_cursor_execute", guard)
    try:
        if consumer in {"source", "project"}:
            result = (main.list_waves(archived["source"], session=session) if consumer == "source" else
                      main.list_project_waves(archived["project"], source_id=None,
                                              operational=False, session=session)["waves"])
            assert [row["id"] for row in result] == [archived["saved"], archived["live"]]
            saved, live = result
            assert saved["status"] == "SUPERSEDED" and saved["can_delete"] is False
            assert (saved["objects"], saved["bytes"], saved["transferred_objects"], saved["transferred_bytes"]) == (
                1024, 1024 * 722, 37, 12345)
            assert (live["status"], live["objects"], live["bytes"]) == ("RESTORING", 1, 123)
        elif consumer == "report":
            result = main._calculate_wave_report(archived["saved"], session)
            expected = dict(archived["report"], status="SUPERSEDED", recovery={
                "successor_run_id": archived["run"],
                "reassimilated_at": ("2026-12-01T12:00:00+00:00" if session.bind.dialect.name == "postgresql"
                                     else "2026-12-01T12:00:00"),
            })
            assert result == expected
        elif consumer == "delete-guard":
            with pytest.raises(HTTPException) as error:
                main.delete_wave(archived["saved"], session=session)
            assert error.value.status_code == 409
            assert error.value.detail == "Reassimilated wave history cannot be deleted"
        elif consumer == "objects":
            assert main.wave_objects(archived["saved"], limit=2, offset=1, session=session) == {
                "items": archived["items"][1:3], "total": 1024, "limit": 2, "offset": 1,
            }
        else:
            response = main.wave_manifest(archived["saved"], session=session)
            assert asyncio.run(streamed(response)) == archived["bodies"]["manifest_csv"]
            assert response.headers["content-disposition"] == (
                f'attachment; filename="wave-{archived["saved"]}-manifest.csv"')
        assert any(" from wave_recovery_snapshots " in sql for sql in statements)
        assert not any(isinstance(value, main.WaveRecoverySnapshot) for value in session.identity_map.values())
    finally:
        event.remove(connection, "before_cursor_execute", guard)
    # Read-only and denied-delete paths preserve every byte of the evidence.
    actual = session.execute(select(main.WaveRecoverySnapshot.report_json,
                                    main.WaveRecoverySnapshot.objects_json,
                                    main.WaveRecoverySnapshot.manifest_csv).where(
        main.WaveRecoverySnapshot.wave_id == archived["saved"])).one()._asdict()
    assert actual == archived["bodies"]


def test_empty_saved_manifest_is_still_an_archive_not_a_live_regeneration(session, archived):
    session.execute(main.WaveRecoverySnapshot.__table__.update().where(
        main.WaveRecoverySnapshot.wave_id == archived["saved"]).values(manifest_csv=""))
    session.commit()
    response = main.wave_manifest(archived["saved"], session=session)
    assert asyncio.run(streamed(response)) == ""


def test_live_manifest_and_queue_probes_keep_intermediate_rows_small(session, archived):
    session.add(main.ObjectRecord(source_id=archived["source"], wave_id=archived["live"],
                                  object_key="a b", version_id="v1", size_bytes=5,
                                  state=main.ObjectState.WAVE_ASSIGNED))
    session.commit()
    statements = []

    def capture(conn, cursor, statement, *args):
        statements.append(" ".join(statement.lower().split()))

    event.listen(session.get_bind(), "before_cursor_execute", capture)
    try:
        main.list_waves(archived["source"], session=session)
        probes = [sql for sql in statements if "from transfer_queue_items" in sql]
        assert any(sql.count("from transfer_queue_items") == 2 and sql.count("limit") >= 2
                   and "distinct" not in sql for sql in probes)
        statements.clear()
        response = main.wave_manifest(archived["live"], session=session)
        assert asyncio.run(streamed(response)) == "dummy,a%20b,v1\ndummy,live-object\n"
        assert any(sql.startswith("select objects.object_key, objects.version_id from objects")
                   for sql in statements)
    finally:
        event.remove(session.get_bind(), "before_cursor_execute", capture)
