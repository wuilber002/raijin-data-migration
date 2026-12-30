import os
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest
from botocore.exceptions import ClientError, ParamValidationError
from sqlalchemy import create_engine, event
from sqlalchemy.orm import sessionmaker


_password = Path("/tmp/raijin-test-password-tiering-probe")
_password.write_text("test-password", encoding="utf-8")
os.environ.setdefault("DATABASE_URL", "sqlite+pysqlite:///:memory:")
os.environ.setdefault("POSTGRES_PASSWORD_FILE", str(_password))
os.environ.setdefault("OCI_RUNTIME_CONFIG_FILE", "/tmp/raijin-test-oci-runtime.json")

import app.main as main
from app import aws_permission_jobs
import app.discovery_execution as discovery_execution
import app.real_worker as real_worker
from test_restored_transfer_priority import session


def align_source(source, connection=None):
    connection = connection or main.AwsConnection(id=1, label='test-connection', secret_ocid='test-secret',
        aws_account_id='123456789012', default_region='', control_bucket='')
    source.aws_connection = connection
    source.aws_connection_region = main.AwsConnectionRegion(id=1, aws_connection=connection,
        aws_region=source.aws_region, control_bucket='control-bucket', active=True, s3_addressing_style='auto')
    source.aws_bucket_region = source.aws_region
    main.freeze_source_endpoint_configuration(source, connection)


def test_enrichment_skips_source_whose_profile_changed_after_batch_selection(session, monkeypatch):
    Session = sessionmaker(bind=session.bind, expire_on_commit=False)
    with Session.begin() as session:
        account = main.AwsConnection(id=1, label='account', secret_ocid='secret',
            aws_account_id='123456789012', default_region='us-east-1', control_bucket='legacy')
        east = main.AwsConnectionRegion(id=1, aws_connection=account, aws_region='us-east-1',
            control_bucket='east', active=True, s3_addressing_style='auto')
        south = main.AwsConnectionRegion(id=2, aws_connection=account, aws_region='sa-east-1',
            control_bucket='south', active=True, s3_addressing_style='auto')
        project = main.MigrationProject(id=1, name='project')
        first = main.Source(id=1, name='first', s3_bucket='first', aws_region='us-east-1',
            aws_bucket_region='us-east-1', aws_connection=account, aws_connection_region=east,
            migration_project=project, destination_bucket='dest')
        second = main.Source(id=2, name='second', s3_bucket='second', aws_region='sa-east-1',
            aws_bucket_region='sa-east-1', aws_connection=account, aws_connection_region=south,
            migration_project=project, destination_bucket='dest')
        main.freeze_source_endpoint_configuration(first, account)
        main.freeze_source_endpoint_configuration(second, account)
        session.add_all([first, second,
            main.ObjectRecord(id=1, source=first, object_key='first', size_bytes=1,
                storage_class='INTELLIGENT_TIERING', state=main.ObjectState.DISCOVERED),
            main.ObjectRecord(id=2, source=second, object_key='second', size_bytes=2,
                storage_class='INTELLIGENT_TIERING', state=main.ObjectState.DISCOVERED),
            main.DiscoveryJob(id=1, source_id=1, state=main.TaskState.RUNNING,
                mode='INTELLIGENT_TIERING_ARCHIVE_PROBE')])
    calls=[]
    class S3:
        def head_object(self, **kwargs):
            calls.append(kwargs['Bucket'])
            with Session.begin() as other:
                other.get(main.AwsConnectionRegion, 2).active=False
            return {}
    monkeypatch.setattr(real_worker, 'aws_clients', lambda *_a, **_kw: (S3(), None, None))
    monkeypatch.setattr(real_worker, 'ensure_discovery_job_active', lambda *_a, **_kw: None)
    monkeypatch.setattr(real_worker, 'event', lambda *_a, **_kw: None)
    with Session() as session:
        real_worker.enrich_intelligent_tiering_archive_status(session, session.get(main.Source, 1),
            None, session.get(main.DiscoveryJob, 1))
        assert calls == ['first']
        assert session.get(main.ObjectRecord, 1).archive_status == 'DIRECT_ACCESS'
        assert session.get(main.ObjectRecord, 2).archive_status is None
        assert session.get(main.DiscoveryJob, 1).state == main.TaskState.READY


@pytest.mark.parametrize("probe_fails", [False, True])
def test_real_discovery_entrypoint_runs_archive_probe_for_discovered_source(
    tmp_path, monkeypatch, probe_fails,
):
    """The deployed Raikou::Ko entrypoint must not require a rediscovery state."""
    engine = create_engine(f"sqlite+pysqlite:///{tmp_path / 'worker-probe.db'}")
    main.Base.metadata.create_all(engine)
    aws_permission_jobs.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    monkeypatch.setattr(discovery_execution, "SessionLocal", Session)
    monkeypatch.setattr(discovery_execution, "runtime_settings", lambda _session: SimpleNamespace(task_lease_seconds=300))
    monkeypatch.setattr(real_worker, "event", lambda *_args, **_kwargs: None)
    recorded_events = []
    monkeypatch.setattr(discovery_execution, "event", lambda _session, kind, *_args, **_kwargs: recorded_events.append(kind))

    def perform_probe(session, source, _settings, job):
        assert source.status == "DISCOVERED"
        if probe_fails:
            raise ClientError({"Error": {"Code": "AccessDenied", "Message": "synthetic HeadObject failure"},
                               "ResponseMetadata": {"HTTPStatusCode": 403}}, "HeadObject")
        job.state = main.TaskState.SUCCEEDED
        job.completed_at = main.utcnow()
        job.lease_expires_at = None
        session.commit()

    monkeypatch.setattr(discovery_execution, "enrich_intelligent_tiering_archive_status", perform_probe)
    with Session() as session:
        source = main.Source(id=1, name="discovered-source", s3_bucket="source-bucket",
                             aws_region="us-east-1", destination_bucket="destination-bucket", status="DISCOVERED")
        align_source(source)
        session.add(source)
        session.add(main.DiscoveryJob(id=86, source_id=1, mode="INTELLIGENT_TIERING_ARCHIVE_PROBE"))
        session.commit()

    discovery_execution.run_once()

    with Session() as session:
        source = session.get(main.Source, 1)
        job = session.get(main.DiscoveryJob, 86)
        assert source.status == "DISCOVERED"
        assert job.state == (main.TaskState.FAILED if probe_fails else main.TaskState.SUCCEEDED)
        if probe_fails:
            assert "synthetic HeadObject failure" in job.error
        else:
            assert job.error is None
        assert ("INTELLIGENT_TIERING_ARCHIVE_PROBE_FAILED" in recorded_events) == probe_fails


def test_real_discovery_entrypoint_still_rejects_unqueued_remote_list(tmp_path, monkeypatch):
    engine = create_engine(f"sqlite+pysqlite:///{tmp_path / 'worker-remote.db'}")
    main.Base.metadata.create_all(engine)
    aws_permission_jobs.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    monkeypatch.setattr(discovery_execution, "SessionLocal", Session)
    monkeypatch.setattr(discovery_execution, "runtime_settings", lambda _session: SimpleNamespace(task_lease_seconds=300))
    monkeypatch.setattr(real_worker, "event", lambda *_args, **_kwargs: None)
    with Session() as session:
        source = main.Source(id=1, name="discovered-source", s3_bucket="source-bucket",
                             aws_region="us-east-1", destination_bucket="destination-bucket", status="DISCOVERED")
        align_source(source)
        session.add(source)
        session.add(main.DiscoveryJob(id=87, source_id=1, mode="REMOTE_LIST"))
        session.commit()

    discovery_execution.run_once()

    with Session() as session:
        job = session.get(main.DiscoveryJob, 87)
        assert job.state == main.TaskState.FAILED
        assert job.error == "Source is no longer eligible for remote discovery"


def test_real_discovery_entrypoint_persists_headobject_archive_evidence(tmp_path, monkeypatch):
    engine = create_engine(f"sqlite+pysqlite:///{tmp_path / 'worker-head-object.db'}")
    main.Base.metadata.create_all(engine)
    aws_permission_jobs.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    monkeypatch.setattr(discovery_execution, "SessionLocal", Session)
    monkeypatch.setattr(discovery_execution, "runtime_settings", lambda _session: SimpleNamespace(task_lease_seconds=300))
    monkeypatch.setattr(real_worker, "event", lambda *_args, **_kwargs: None)
    calls = []

    class S3:
        def head_object(self, **arguments):
            calls.append(arguments)
            return {"ArchiveStatus": "ARCHIVE_ACCESS"}

    monkeypatch.setattr(real_worker, "aws_clients", lambda *_args: (S3(), None, None))
    with Session() as session:
        project = main.MigrationProject(id=1, name="Archive search")
        connection = main.AwsConnection(id=1, label="AWS", secret_ocid="ocid1.vaultsecret.oc1..probe",
                                        aws_account_id="123456789012", default_region="us-east-1",
                                        control_bucket="control-bucket")
        source = main.Source(id=5, name="general-prd-misc", s3_bucket="general-prd-misc",
                             aws_region="us-east-1", destination_bucket="destination-bucket",
                             migration_project=project, aws_connection=connection, status="DISCOVERED")
        align_source(source, connection)
        session.add_all([source, main.ObjectRecord(
            id=1, source=source, object_key="archived-object", size_bytes=42,
            storage_class="INTELLIGENT_TIERING", state=main.ObjectState.DISCOVERED,
            is_current_revision=True,
        ), main.DiscoveryJob(id=86, source=source, mode="INTELLIGENT_TIERING_ARCHIVE_PROBE")])
        session.commit()

    discovery_execution.run_once()

    with Session() as session:
        assert session.get(main.Source, 5).status == "DISCOVERED"
        assert session.get(main.ObjectRecord, 1).archive_status == "ARCHIVE_ACCESS"
        job = session.get(main.DiscoveryJob, 86)
        assert job.state == main.TaskState.SUCCEEDED
        assert job.checkpoint_objects_observed == 1
        assert job.checkpoint_bytes_observed == 42
        assert calls == [{"Bucket": "general-prd-misc", "Key": "archived-object"}]


def test_probe_reports_missing_migration_role_before_calling_sts(tmp_path, monkeypatch):
    engine = create_engine(f"sqlite+pysqlite:///{tmp_path / 'worker-missing-role.db'}")
    main.Base.metadata.create_all(engine)
    aws_permission_jobs.metadata.create_all(engine)
    Session = sessionmaker(bind=engine, expire_on_commit=False)
    monkeypatch.setattr(discovery_execution, "SessionLocal", Session)
    monkeypatch.setattr(discovery_execution, "runtime_settings", lambda _session: SimpleNamespace(task_lease_seconds=300))
    monkeypatch.setattr(discovery_execution, "event", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(real_worker, "event", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(real_worker, "connection_values", lambda _connection: {
        "aws_account_id": "123456789012",
        "bootstrap_access_key_id": "test-access-key",
        "bootstrap_secret_access_key": "test-secret-key",
    })
    with Session() as session:
        project = main.MigrationProject(id=1, name="Archive search")
        connection = main.AwsConnection(id=1, label="Bioinfo", secret_ocid="ocid1.vaultsecret.oc1..probe",
                                        aws_account_id="123456789012", default_region="us-east-1",
                                        control_bucket="control-bucket")
        source = main.Source(id=5, name="general-prd-misc", s3_bucket="general-prd-misc",
                             aws_region="us-east-1", destination_bucket="destination-bucket",
                             migration_project=project, aws_connection=connection, status="DISCOVERED")
        align_source(source, connection)
        session.add_all([source, main.ObjectRecord(
            id=1, source=source, object_key="archived-object", size_bytes=42,
            storage_class="INTELLIGENT_TIERING", state=main.ObjectState.DISCOVERED,
            is_current_revision=True,
        ), main.DiscoveryJob(id=87, source=source, mode="INTELLIGENT_TIERING_ARCHIVE_PROBE")])
        session.commit()

    discovery_execution.run_once()

    with Session() as session:
        job = session.get(main.DiscoveryJob, 87)
        assert job.state == main.TaskState.FAILED
        assert "migration_role_arn is not configured" in job.error
        assert session.get(main.Source, 5).status == "DISCOVERED"


@pytest.mark.parametrize("report,expected", [
    ('Invalid length for parameter RoleArn, value: 0, valid min length: 20', 'Invalid length for parameter RoleArn'),
    ('Invalid type for parameter Key, value: secret-object-key, type: str', 'Invalid type for parameter Key'),
    ('Missing required parameter in input: "Bucket"', 'Missing required parameter Bucket'),
])
def test_botocore_parameter_error_reports_field_without_values(report, expected):
    summary = real_worker.actionable_aws_error_summary(ParamValidationError(report=report))
    assert expected in summary
    assert "secret-object-key" not in summary
    assert "value:" not in summary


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
        align_source(source, connection)
        candidate = main.ObjectRecord(
            id=1, source_id=1, object_key="small-object", size_bytes=1,
            storage_class="INTELLIGENT_TIERING", state=main.ObjectState.DISCOVERED,
        )
        session.add_all([connection, project, source, candidate])
        session.commit()

        no_rate = main.intelligent_tiering_archive_probe_summary(session, project, 1)["request_cost"]
        assert no_rate["requests_remaining"] == 1
        assert no_rate["full_scan_estimate_usd"] is None
        session.add(main.CostPricing(aws_connection_id=1, aws_s3_get_usd_per_1000=0.0004))
        session.commit()
        priced = main.intelligent_tiering_archive_probe_summary(session, project, 1)["request_cost"]
        assert priced["full_scan_estimate_usd"] == pytest.approx(0.0000004)
        assert priced["regions"][0]["rate_source"] == "connection"

        request = main.IntelligentTieringArchiveProbeRequest(confirmed=True)
        created = main.start_intelligent_tiering_archive_probe(1, 1, request, session)
        assert created["job_id"] == 101
        assert created["reused"] is False
        assert session.get(main.DiscoveryJob, 101).checkpoint_target_objects == 1
        assert main.intelligent_tiering_archive_probe_summary(session, project, 1)["job_id"] == 101
        assert main.start_intelligent_tiering_archive_probe(1, 1, request, session)["reused"] is True
        assert main.discovery_queue(focus_job_id=101, session=session)[0]["id"] == 101
        session.add(main.DiscoveryJob(id=102, source_id=source.id, mode="REMOTE_LIST"))
        session.commit()
        assert main.discovery_queue(session=session)[0]["id"] == 102
        assert main.discovery_queue(focus_job_id=101, session=session)[0]["id"] == 101

        job = session.get(main.DiscoveryJob, 101)
        now = datetime.now(timezone.utc)
        job.state = main.TaskState.READY
        job.checkpoint_target_objects = 3
        job.checkpoint_objects_observed = 1
        job.checkpoint_recorded_at = now
        job.processing_started_at = now - timedelta(seconds=20)
        session.commit()
        progress = main.discovery_queue(focus_job_id=101, session=session)[0]
        assert progress["target_objects"] == 3
        assert 30 <= progress["estimated_seconds_remaining"] <= 50
        assert progress["objects_per_second"] > 0
        job.state = main.TaskState.FAILED
        job.error = "Source is no longer eligible for remote discovery"
        session.commit()
        summary = main.intelligent_tiering_archive_probe_summary(session, project, 1)
        assert summary["available"] is True
        assert summary["job_id"] == 101
        assert summary["error"] == job.error


def test_archive_probe_cost_requires_rates_for_every_candidate_region(tmp_path):
    engine = create_engine(f"sqlite+pysqlite:///{tmp_path / 'probe-cost.db'}")
    main.Base.metadata.create_all(engine)
    with sessionmaker(bind=engine)() as session:
        connection = main.AwsConnection(
            id=1, label="Cost", secret_ocid="ocid1.vaultsecret.oc1..cost",
            aws_account_id="123456789012", default_region="us-east-1", control_bucket="control-bucket",
        )
        project = main.MigrationProject(id=1, name="Probe cost")
        sources = [
            main.Source(id=1, name="East", s3_bucket="east-bucket", aws_region="us-east-1",
                        destination_bucket="east-destination", aws_connection=connection,
                        migration_project=project),
            main.Source(id=2, name="West", s3_bucket="west-bucket", aws_region="us-west-2",
                        destination_bucket="west-destination", aws_connection=connection,
                        migration_project=project),
        ]
        session.add_all([*sources,
            main.ObjectRecord(id=1, source_id=1, object_key="east", size_bytes=1,
                              storage_class="INTELLIGENT_TIERING", state=main.ObjectState.DISCOVERED),
            main.ObjectRecord(id=2, source_id=2, object_key="west", size_bytes=1,
                              storage_class="INTELLIGENT_TIERING", state=main.ObjectState.DISCOVERED),
            main.GlobalAwsPricing(aws_region="us-east-1",
                                  rates_json=json.dumps({"aws_s3_get_usd_per_1000": 0.0004})),
        ])
        session.commit()
        missing = main.intelligent_tiering_archive_probe_summary(session, project, 1)["request_cost"]
        assert missing["requests_remaining"] == 2
        assert missing["full_scan_estimate_usd"] is None
        assert {row["rate_source"] for row in missing["regions"]} == {"aws_public", "missing"}
        session.add(main.GlobalAwsPricing(aws_region="us-west-2",
                                          rates_json=json.dumps({"aws_s3_get_usd_per_1000": 0.001})))
        session.commit()
        complete = main.intelligent_tiering_archive_probe_summary(session, project, 1)["request_cost"]
        assert complete["full_scan_estimate_usd"] == pytest.approx(0.0000014)


def test_discovery_claim_preserves_first_processing_start_across_retries(tmp_path, monkeypatch):
    engine = create_engine(f"sqlite+pysqlite:///{tmp_path / 'claim.db'}")
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    monkeypatch.setattr(real_worker, "event", lambda *_args, **_kwargs: None)
    with Session() as session:
        source = main.Source(id=1, name="Claim source", s3_bucket="claim-bucket",
                             aws_region="us-east-1", destination_bucket="destination-bucket")
        align_source(source)
        session.add(source)
        session.add(main.DiscoveryJob(id=1, source_id=1, mode="INTELLIGENT_TIERING_ARCHIVE_PROBE"))
        session.commit()
        first = real_worker.claim_discovery_job(session, 120)
        assert first is not None
        started_at = first.processing_started_at
        assert started_at is not None
        first.state = main.TaskState.READY
        first.lease_expires_at = None
        session.commit()
        retried = real_worker.claim_discovery_job(session, 120)
        assert retried.id == first.id
        assert retried.processing_started_at == started_at


def test_archive_probe_chooses_only_region_aligned_sources(tmp_path, monkeypatch):
    engine = create_engine(f"sqlite+pysqlite:///{tmp_path / 'region-filter.db'}")
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    monkeypatch.setattr(main, 'require_intelligent_tiering_probe_worker', lambda: None)
    monkeypatch.setattr(main, 'record_event', lambda *_args, **_kwargs: None)
    monkeypatch.setattr(real_worker, 'ensure_discovery_job_active', lambda *_args, **_kwargs: None)
    monkeypatch.setattr(real_worker, 'event', lambda *_args, **_kwargs: None)
    calls = []
    class FakeS3:
        def head_object(self, **arguments):
            calls.append(arguments)
            return {'ArchiveStatus': 'ARCHIVE_ACCESS'}
    monkeypatch.setattr(real_worker, 'aws_clients', lambda *_args: (FakeS3(), None, None))
    @event.listens_for(Session, 'before_flush')
    def assign_job_id(session, _context, _instances):
        for item in session.new:
            if isinstance(item, main.DiscoveryJob) and item.id is None:
                item.id = 900
    with Session() as session:
        connection = main.AwsConnection(id=1, label='connection', secret_ocid='secret',
            aws_account_id='123456789012', default_region='', control_bucket='')
        project = main.MigrationProject(id=1, name='project')
        blocked = main.Source(id=1, name='blocked', s3_bucket='blocked', aws_region='us-east-1',
            aws_connection=connection, migration_project=project, destination_bucket='dest')
        ready = main.Source(id=2, name='ready', s3_bucket='ready', aws_region='us-east-1',
            aws_connection=connection, migration_project=project, destination_bucket='dest')
        align_source(ready, connection)
        session.add_all([blocked, ready,
            main.ObjectRecord(id=1, source=blocked, object_key='small', size_bytes=1,
                storage_class='INTELLIGENT_TIERING', state=main.ObjectState.DISCOVERED),
            main.ObjectRecord(id=2, source=ready, object_key='large', size_bytes=2,
                storage_class='INTELLIGENT_TIERING', state=main.ObjectState.DISCOVERED)])
        session.commit()
        result = main.start_intelligent_tiering_archive_probe(1, 1,
            main.IntelligentTieringArchiveProbeRequest(confirmed=True), session)
        assert result['source_id'] == 2 and result['objects_remaining'] == 1
        job = session.get(main.DiscoveryJob, result['job_id'])
        job.state = main.TaskState.RUNNING
        session.commit()
        real_worker.enrich_intelligent_tiering_archive_status(session, ready, None, job)
        assert calls == [{'Bucket': 'ready', 'Key': 'large'}]
        assert session.get(main.ObjectRecord, 1).archive_status is None
