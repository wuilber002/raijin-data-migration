import os
import json
from datetime import datetime, timezone
from pathlib import Path

import pytest
from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker


_password = Path("/tmp/raijin-test-password-tiering-probe")
_password.write_text("test-password", encoding="utf-8")
os.environ.setdefault("DATABASE_URL", "sqlite+pysqlite:///:memory:")
os.environ.setdefault("POSTGRES_PASSWORD_FILE", str(_password))
os.environ.setdefault("OCI_RUNTIME_CONFIG_FILE", "/tmp/raijin-test-oci-runtime.json")

import app.main as main


def test_archive_probe_rejects_worker_without_capability(tmp_path, monkeypatch):
    monkeypatch.setattr(main, "RAIJIN_BUILD_REVISION", "a" * 40)
    monkeypatch.setattr(main, "platform_status_file", str(tmp_path / "status.json"))
    heartbeat = tmp_path / "raikou-ko.json"
    heartbeat.write_text(json.dumps({
        "component": "raikou-ko", "state": "READY",
        "revision": "b" * 40, "updated_at": datetime.now(timezone.utc).isoformat(),
    }), encoding="utf-8")
    with pytest.raises(main.HTTPException, match="versão anterior") as error:
        main.require_intelligent_tiering_probe_worker()
    assert error.value.status_code == 409
    heartbeat.write_text(json.dumps({
        "component": "raikou-ko", "state": "READY",
        "revision": "a" * 40, "updated_at": datetime.now(timezone.utc).isoformat(),
        "capabilities": ["INTELLIGENT_TIERING_ARCHIVE_PROBE"],
    }), encoding="utf-8")
    main.require_intelligent_tiering_probe_worker()


def test_archive_probe_rejects_missing_worker_heartbeat(tmp_path, monkeypatch):
    monkeypatch.setattr(main, "RAIJIN_BUILD_REVISION", "a" * 40)
    monkeypatch.setattr(main, "platform_status_file", str(tmp_path / "status.json"))
    with pytest.raises(main.HTTPException, match="Não foi possível confirmar") as error:
        main.require_intelligent_tiering_probe_worker()
    assert error.value.status_code == 503


def test_archive_probe_is_durable_visible_and_reused(tmp_path, monkeypatch):
    mode = "INTELLIGENT_TIERING_ARCHIVE_PROBE"
    assert main.DiscoveryJob.__table__.c.mode.type.length >= len(mode)

    engine = create_engine(f"sqlite+pysqlite:///{tmp_path / 'probe.db'}")
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    monkeypatch.setattr(main, "record_event", lambda *_args, **_kwargs: None)

    @event.listens_for(Session, "before_flush")
    def assign_sqlite_job_id(session, _context, _instances):
        for item in session.new:
            if isinstance(item, main.DiscoveryJob) and item.id is None:
                item.id = 101

    with Session() as session:
        connection = main.AwsConnection(
            id=1, label="Test", secret_ocid="ocid1.vaultsecret.oc1..probe",
            aws_account_id="123456789012", default_region="us-east-1", control_bucket="control-bucket",
        )
        project = main.MigrationProject(id=1, name="Archive search")
        source = main.Source(
            id=1, name="Source", s3_bucket="source-bucket", aws_region="us-east-1",
            destination_bucket="destination-bucket", aws_connection=connection, migration_project=project,
        )
        candidate = main.ObjectRecord(
            id=1, source_id=1, object_key="small-object", size_bytes=1,
            storage_class="INTELLIGENT_TIERING", state=main.ObjectState.DISCOVERED,
        )
        session.add_all([connection, project, source, candidate])
        session.commit()

        request = main.IntelligentTieringArchiveProbeRequest(confirmed=True)
        created = main.start_intelligent_tiering_archive_probe(1, 1, request, session)
        assert created["job_id"] == 101
        assert created["reused"] is False
        assert main.intelligent_tiering_archive_probe_summary(session, project, 1)["job_id"] == 101
        assert main.start_intelligent_tiering_archive_probe(1, 1, request, session)["reused"] is True
        assert main.discovery_queue(focus_job_id=101, session=session)[0]["id"] == 101
        session.add(main.DiscoveryJob(id=102, source_id=source.id, mode="REMOTE_LIST"))
        session.commit()
        assert main.discovery_queue(session=session)[0]["id"] == 102
        assert main.discovery_queue(focus_job_id=101, session=session)[0]["id"] == 101

        job = session.get(main.DiscoveryJob, 101)
        job.state = main.TaskState.FAILED
        job.error = "Source is no longer eligible for remote discovery"
        session.commit()
        summary = main.intelligent_tiering_archive_probe_summary(session, project, 1)
        assert summary["available"] is True
        assert summary["job_id"] == 101
        assert summary["error"] == job.error
