import os
from pathlib import Path
from types import SimpleNamespace


_password = Path("/tmp/raijin-test-password-discovery-progress")
_password.write_text("test-password", encoding="utf-8")
os.environ.setdefault("DATABASE_URL", "sqlite+pysqlite:///:memory:")
os.environ.setdefault("POSTGRES_PASSWORD_FILE", str(_password))
os.environ.setdefault("OCI_RUNTIME_CONFIG_FILE", "/tmp/raijin-test-oci-runtime.json")

import app.real_worker as worker


def test_remote_discovery_checkpoint_records_volume_and_current_prefix(monkeypatch):
    rows = []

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
    monkeypatch.setattr(worker, "aws_clients", lambda *_args: (S3(), None, None))
    monkeypatch.setattr(worker, "reported_bucket_region", lambda *_args: "us-east-1")
    monkeypatch.setattr(worker, "source_prefix_values", lambda _source: ["science/"])
    monkeypatch.setattr(worker, "resolve_destination_object_key", lambda _source, key: key)
    monkeypatch.setattr(worker, "refresh_source_inventory_size_cache", lambda *_args: None)
    monkeypatch.setattr(worker, "event", lambda *_args, **_kwargs: None)

    worker.remote_discover(Session(), source, SimpleNamespace(task_lease_seconds=300), job)

    assert len(rows) == 2
    assert job.checkpoint_pages_completed == 1
    assert job.checkpoint_objects_observed == 2
    assert job.checkpoint_bytes_observed == 30
    assert job.checkpoint_prefix == "science/"
    assert job.state == "SUCCEEDED"
