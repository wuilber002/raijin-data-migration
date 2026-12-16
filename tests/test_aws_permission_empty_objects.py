import io
import json
import os
from pathlib import Path

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker


_password = Path("/tmp/raijin-test-password-empty-permission-probe")
_password.write_text("test-password", encoding="utf-8")
os.environ.setdefault("DATABASE_URL", "sqlite+pysqlite:///:memory:")
os.environ.setdefault("POSTGRES_PASSWORD_FILE", str(_password))
os.environ.setdefault("OCI_RUNTIME_CONFIG_FILE", "/tmp/raijin-test-oci-runtime.json")

import app.main as main


class FakeS3:
    def __init__(self):
        self.get_calls = []
        self.listing = []

    def get_bucket_location(self, **_kwargs):
        return {"LocationConstraint": "us-east-1"}

    def list_objects_v2(self, **_kwargs):
        return {"Contents": self.listing}

    def get_object(self, **kwargs):
        self.get_calls.append(kwargs)
        if kwargs.get("Range") and kwargs["Key"].endswith("/"):
            raise AssertionError("A zero-byte folder marker must not be read with a byte range")
        return {"Body": io.BytesIO(b"x" if kwargs.get("Range") else b"")}


def source_report(tmp_path, objects, *, listing=None, bucket_region='us-east-1', **probe_options):
    engine = create_engine(f"sqlite+pysqlite:///{tmp_path / 'permission.db'}")
    main.Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    with Session() as session:
        connection = main.AwsConnection(
            label="Example", secret_ocid="ocid1.vaultsecret.oc1..empty-probe",
            aws_account_id="123456789012", default_region="us-east-1", control_bucket="control-bucket",
        )
        source = main.Source(
            name="Source", s3_bucket="source-bucket", aws_region="us-east-1",
            aws_bucket_region=bucket_region, destination_bucket="destination-bucket", aws_connection=connection,
        )
        region = main.AwsConnectionRegion(aws_connection=connection, aws_region='us-east-1',
                                          control_bucket='control-bucket', active=True, s3_addressing_style='auto')
        source.aws_connection_region = region
        source.aws_endpoint_snapshot_json = json.dumps(dict(sts_endpoint_url=None, s3_endpoint_url=None,
            s3control_endpoint_url=None, s3_addressing_style='auto', tls_ca_bundle_path=None))
        session.add(source)
        session.flush()
        for object_id, (key, size, storage_class) in enumerate(objects, start=1):
            session.add(main.ObjectRecord(
                id=object_id, source_id=source.id, object_key=key, size_bytes=size,
                storage_class=storage_class, state=main.ObjectState.DISCOVERED,
            ))
        session.commit()
        fake_s3 = FakeS3()
        fake_s3.listing = listing or []
        report = main.project_source_aws_permission_report(session, source, s3=fake_s3, payload={}, **probe_options)
        return report, fake_s3.get_calls


def get_object_check(report):
    return next(check for check in report["checks"] if check["permission"] == "s3:GetObject")


def test_nonempty_object_is_preferred_over_folder_marker(tmp_path):
    report, calls = source_report(tmp_path, [
        ("citometria/", 0, "STANDARD"),
        ("citometria/file.txt", 10, "STANDARD"),
    ])
    assert get_object_check(report)["status"] == "PASSED"
    assert calls == [{"Bucket": "source-bucket", "Key": "citometria/file.txt", "Range": "bytes=0-0"}]


def test_only_zero_byte_object_is_read_without_range(tmp_path):
    report, calls = source_report(tmp_path, [("citometria/", 0, "STANDARD")])
    assert get_object_check(report)["status"] == "PASSED"
    assert calls == [{"Bucket": "source-bucket", "Key": "citometria/"}]


def test_empty_source_is_unknown_not_failed(tmp_path):
    report, calls = source_report(tmp_path, [])
    assert get_object_check(report)["status"] == "UNKNOWN"
    assert calls == []


def test_only_archived_object_is_unknown_not_failed(tmp_path):
    report, calls = source_report(tmp_path, [("archive", 10, "GLACIER")])
    assert get_object_check(report)["status"] == "UNKNOWN"
    assert "exigem restore" in get_object_check(report)["evidence"]["message"]
    assert calls == []


def test_individual_location_does_not_run_other_checks(tmp_path):
    report, calls = source_report(tmp_path, [("file", 10, "STANDARD")], permission="s3:GetBucketLocation")
    assert [check["permission"] for check in report["checks"]] == ["s3:GetBucketLocation"]
    assert calls == []


def test_location_can_be_tested_when_bucket_region_is_unknown(tmp_path):
    report, calls = source_report(tmp_path, [], bucket_region=None, permission='s3:GetBucketLocation')
    assert report['checks'][0]['permission'] == 's3:GetBucketLocation'
    assert report['checks'][0]['status'] == 'PASSED'
    assert calls == []


def test_individual_list_does_not_run_object_read(tmp_path):
    report, calls = source_report(tmp_path, [("file", 10, "STANDARD")], permission="s3:ListBucket", prefix="")
    assert [check["permission"] for check in report["checks"]] == ["s3:ListBucket"]
    assert calls == []


def test_individual_get_without_inventory_is_unknown(tmp_path):
    report, calls = source_report(tmp_path, [], permission="s3:GetObject", prefix="")
    assert [check["permission"] for check in report["checks"]] == ["s3:GetObject"]
    assert report["checks"][0]["status"] == "UNKNOWN"
    assert calls == []


def test_individual_get_can_use_live_sample_without_discovery(tmp_path):
    report, calls = source_report(tmp_path, [], permission='s3:GetObject', prefix='',
                                  listing=[{'Key': 'file.txt', 'Size': 20, 'StorageClass': 'STANDARD'}])
    assert get_object_check(report)['status'] == 'PASSED'
    assert calls == [{'Bucket': 'source-bucket', 'Key': 'file.txt', 'Range': 'bytes=0-0'}]


def test_individual_get_never_reads_archived_live_sample(tmp_path):
    report, calls = source_report(tmp_path, [], permission='s3:GetObject', prefix='',
                                  listing=[{'Key': 'archive', 'Size': 20, 'StorageClass': 'GLACIER'}])
    assert get_object_check(report)['status'] == 'UNKNOWN'
    assert calls == []
