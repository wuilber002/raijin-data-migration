import os
import io
import json
from pathlib import Path
from types import SimpleNamespace


_password = Path("/tmp/raijin-test-password-discovery-progress")
_password.write_text("test-password", encoding="utf-8")
os.environ.setdefault("DATABASE_URL", "sqlite+pysqlite:///:memory:")
os.environ.setdefault("POSTGRES_PASSWORD_FILE", str(_password))
os.environ.setdefault("OCI_RUNTIME_CONFIG_FILE", "/tmp/raijin-test-oci-runtime.json")

import app.real_worker as worker
import app.discovery_execution as discovery_execution


def test_dedicated_discovery_worker_redacts_untrusted_failure_text(monkeypatch):
    events = []

    class Session:
        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

        def scalars(self, _query):
            return []

        def get(self, _model, _id):
            return source

        def commit(self):
            pass

    source = SimpleNamespace(id=4, archived_at=None, status="DISCOVERY_QUEUED",
                             discovery_started_at=None, discovery_elapsed_seconds=0)
    job = SimpleNamespace(source_id=4, mode="REMOTE_LIST", state="RUNNING")
    monkeypatch.setattr(discovery_execution, "SessionLocal", Session)
    from app import aws_permission_worker
    monkeypatch.setattr(aws_permission_worker, "run_one", lambda _session: False)
    monkeypatch.setattr(discovery_execution, "runtime_settings", lambda _session: SimpleNamespace(task_lease_seconds=300))
    monkeypatch.setattr(discovery_execution, "claim_discovery_job", lambda *_args: job)
    monkeypatch.setattr(discovery_execution, "discover", lambda *_args: (_ for _ in ()).throw(
        RuntimeError("secret_access_key=private-value patient=123")))
    monkeypatch.setattr(discovery_execution, "event", lambda _session, kind, message, **_kwargs: events.append((kind, message)))

    # This isolated redaction test supplies a session double, not a database;
    # admission/barrier behavior is exercised by maintenance integration tests.
    discovery_execution.run_once.__wrapped__()

    assert source.status == "DISCOVERY_FAILED"
    assert source.discovery_error == "RuntimeError"
    assert job.error == "RuntimeError"
    assert events == [("DISCOVERY_FAILED", "RuntimeError")]


def test_remote_discovery_checkpoint_records_volume_and_current_prefix(monkeypatch):
    rows = []
    hints = []

    class Session:
        def bulk_insert_mappings(self, _model, values):
            rows.extend(values)

        def commit(self):
            pass

    class S3:
        def list_objects_v2(self, **request):
            assert request["Prefix"] == "science/"
            return {"Contents": [
                {"Key": "science/one", "Size": 10},
                {"Key": "science/two", "Size": 20},
            ]}

    source = SimpleNamespace(
        id=1, s3_bucket="source-bucket", aws_region="us-east-1",
        aws_connection=SimpleNamespace(discovery_requests_per_second=10),
        discovery_continuation_token=None, discovery_prefix_index=0,
        discovery_pages_completed=0, discovery_objects_inserted=0,
        discovery_started_at=None, discovery_generation=0,
    )
    job = SimpleNamespace(
        is_rediscovery=False, checkpoint_pages_completed=0,
        checkpoint_objects_observed=0, checkpoint_bytes_observed=0,
        checkpoint_prefix=None, objects_new=0, objects_updated=0,
        objects_changed=0,
    )
    monkeypatch.setattr(worker, "aws_clients", lambda *_args, **_kwargs: (S3(), None, None))
    monkeypatch.setattr(worker, "reported_bucket_region", lambda *_args: "us-east-1")
    monkeypatch.setattr(worker, "source_prefix_values", lambda _source: ["science/"])
    monkeypatch.setattr(worker, "resolve_destination_object_key", lambda _source, key: key)
    monkeypatch.setattr(worker, "prepare_discovery_statistics", lambda *_args: None)
    monkeypatch.setattr(worker, "account_discovery_inserts", lambda *_args: None)
    monkeypatch.setattr(worker, "finish_discovery_statistics", lambda *_args: None)
    monkeypatch.setattr(worker, "event", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(worker, "publish_console_change_hint", lambda _session, **kwargs: hints.append(kwargs))
    monkeypatch.setattr(worker, "ensure_discovery_job_active", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(worker, "ensure_discovery_region", lambda *_args, **_kwargs: None)

    worker.remote_discover(Session(), source, SimpleNamespace(task_lease_seconds=300), job)

    assert len(rows) == 2
    assert job.checkpoint_pages_completed == 1
    assert job.checkpoint_objects_observed == 2
    assert job.checkpoint_bytes_observed == 30
    assert job.checkpoint_prefix == "science/"
    assert job.state == "SUCCEEDED"
    assert hints == [{"kind": "DISCOVERY_PROGRESS", "source_id": source.id}]


def test_discovery_progress_hints_are_sampled_without_object_details(monkeypatch):
    hints = []
    ticks = iter([10.0, 12.0, 15.0])
    monkeypatch.setattr(worker.time, "monotonic", lambda: next(ticks))
    monkeypatch.setattr(worker, "publish_console_change_hint", lambda _session, **kwargs: hints.append(kwargs))
    last_sent = None
    for _ in range(3):
        last_sent = worker.discovery_progress_hint(object(), 7, last_sent)
    assert last_sent == 15.0
    assert hints == [{"kind": "DISCOVERY_PROGRESS", "source_id": 7}] * 2


def test_transfer_progress_hints_are_sampled_per_project_without_payload(monkeypatch):
    hints = []
    ticks = iter([10.0, 12.0, 15.0, 15.1, 15.2])
    worker._transfer_progress_hint_at.clear()
    worker._transfer_progress_project_cache.clear()
    monkeypatch.setattr(worker.time, "monotonic", lambda: next(ticks))
    monkeypatch.setattr(worker, "publish_console_change_hint", lambda _session, **kwargs: hints.append(kwargs))
    same_project = SimpleNamespace(scalar=lambda _query: 42)
    other_project = SimpleNamespace(scalar=lambda _query: 43)

    assert worker.transfer_progress_hint(same_project, 7, 91) is True
    assert worker.transfer_progress_hint(same_project, 7, 91) is False
    assert worker.transfer_progress_hint(same_project, 7, 91) is True
    assert worker.transfer_progress_hint(same_project, 8, 92) is False
    assert worker.transfer_progress_hint(other_project, 9, 93) is True
    assert hints == [
        {"kind": "TRANSFER_PROGRESS", "source_id": None, "wave_id": None, "migration_project_id": 42},
        {"kind": "TRANSFER_PROGRESS", "source_id": None, "wave_id": None, "migration_project_id": 42},
        {"kind": "TRANSFER_PROGRESS", "source_id": None, "wave_id": None, "migration_project_id": 43},
    ]


def test_restore_progress_hints_are_sampled_per_project_without_object_data(monkeypatch):
    hints = []
    ticks = iter([10.0, 12.0, 15.0, 15.1, 15.2])
    worker._restore_progress_hint_at.clear()
    monkeypatch.setattr(worker.time, "monotonic", lambda: next(ticks))
    monkeypatch.setattr(worker, "publish_console_change_hint", lambda _session, **kwargs: hints.append(kwargs))
    first = SimpleNamespace(id=7, migration_project_id=42)
    same_project = SimpleNamespace(id=8, migration_project_id=42)
    other_project = SimpleNamespace(id=9, migration_project_id=43)
    wave = SimpleNamespace(id=91)

    assert worker.restore_progress_hint(object(), first, wave) is True
    assert worker.restore_progress_hint(object(), first, wave) is False
    assert worker.restore_progress_hint(object(), first, wave) is True
    assert worker.restore_progress_hint(object(), same_project, wave) is False
    assert worker.restore_progress_hint(object(), other_project, wave) is True
    assert hints == [
        {"kind": "RESTORE_PROGRESS", "source_id": None, "wave_id": None, "migration_project_id": 42},
        {"kind": "RESTORE_PROGRESS", "source_id": None, "wave_id": None, "migration_project_id": 42},
        {"kind": "RESTORE_PROGRESS", "source_id": None, "wave_id": None, "migration_project_id": 43},
    ]


def test_inventory_manifest_checkpoints_signal_progress_without_per_row_notifications(monkeypatch):
    rows, hints = [], []

    class Session:
        def bulk_insert_mappings(self, _model, values):
            rows.extend(values)

        def commit(self):
            pass

    manifest = {"fileSchema": "Bucket,Key,Size,StorageClass", "sourceBucket": "source-bucket",
                "files": [{"key": "inventory.csv"}]}

    class S3:
        def get_object(self, **request):
            if request["Key"] == "manifest.json":
                return {"Body": io.BytesIO(json.dumps(manifest).encode())}
            assert request["Key"] == "inventory.csv"
            return {"Body": io.BytesIO(b"source-bucket,science/one,10,STANDARD\n"
                                       b"source-bucket,science/two,20,GLACIER\n")}

    source = SimpleNamespace(id=3, s3_bucket="source-bucket", aws_region="us-east-1",
                             discovery_started_at=None, discovery_elapsed_seconds=0,
                             discovery_pages_completed=0,
                             discovery_objects_inserted=0, discovery_generation=0)
    job = SimpleNamespace(mode="S3_INVENTORY_MANIFEST",
                          inventory_manifest_uri="s3://control-bucket/manifest.json",
                          inventory_file_index=0, inventory_rows_completed=0,
                          is_rediscovery=False, checkpoint_pages_completed=0,
                          checkpoint_objects_observed=0, checkpoint_bytes_observed=0,
                          objects_new=0, objects_updated=0, objects_changed=0)
    monkeypatch.setattr(worker, "aws_clients", lambda *_args, **_kwargs: (S3(), None, None))
    monkeypatch.setattr(worker, "source_key_in_scope", lambda *_args: True)
    monkeypatch.setattr(worker, "resolve_destination_object_key", lambda _source, key: key)
    monkeypatch.setattr(worker, "prepare_discovery_statistics", lambda *_args: None)
    monkeypatch.setattr(worker, "account_discovery_inserts", lambda *_args: None)
    monkeypatch.setattr(worker, "finish_discovery_statistics", lambda *_args: None)
    monkeypatch.setattr(worker, "event", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(worker, "publish_console_change_hint", lambda _session, **kwargs: hints.append(kwargs))

    monkeypatch.setattr(worker, "ensure_discovery_job_active", lambda *_args, **_kwargs: None)
    monkeypatch.setattr(worker, "ensure_discovery_region", lambda *_args, **_kwargs: None)
    worker.import_s3_inventory_manifest(Session(), source, SimpleNamespace(task_lease_seconds=300), job)

    assert len(rows) == 2
    assert job.checkpoint_objects_observed == 2
    assert job.checkpoint_bytes_observed == 30
    assert job.checkpoint_pages_completed == 1
    assert hints == [{"kind": "DISCOVERY_PROGRESS", "source_id": source.id}]
