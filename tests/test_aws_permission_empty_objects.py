import io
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

    def get_bucket_location(self, **_kwargs):
        return {"LocationConstraint": "us-east-1"}

    def list_objects_v2(self, **_kwargs):
        return {"Contents": []}

    def get_object(self, **kwargs):
        self.get_calls.append(kwargs)
        if kwargs.get("Range") and kwargs["Key"].endswith("/"):
            raise AssertionError("A zero-byte folder marker must not be read with a byte range")
        return {"Body": io.BytesIO(b"x" if kwargs.get("Range") else b"")}


def source_report(tmp_path, objects):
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
            destination_bucket="destination-bucket", aws_connection=connection,
        )
        session.add(source)
        session.flush()
        for object_id, (key, size, storage_class) in enumerate(objects, start=1):
            session.add(main.ObjectRecord(
                id=object_id, source_id=source.id, object_key=key, size_bytes=size,
                storage_class=storage_class, state=main.ObjectState.DISCOVERED,
            ))
        session.commit()
        fake_s3 = FakeS3()
        report = main.project_source_aws_permission_report(session, source, s3=fake_s3, payload={})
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
