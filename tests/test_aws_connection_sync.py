import json
import os
from pathlib import Path
from types import SimpleNamespace

from sqlalchemy import create_engine
from sqlalchemy.orm import sessionmaker


_password = Path("/tmp/raijin-test-password-connection-sync")
_password.write_text("test-password", encoding="utf-8")
os.environ.setdefault("DATABASE_URL", "sqlite+pysqlite:///:memory:")
os.environ.setdefault("POSTGRES_PASSWORD_FILE", str(_password))
os.environ.setdefault("OCI_RUNTIME_CONFIG_FILE", "/tmp/raijin-test-oci-runtime.json")

from app.main import (
    AwsConnection, AwsConnectionRegion, AwsConnectionRolesUpdate, Base, Source,
    aws_connection_permission_template, get_aws_connection_roles,
    project_aws_permission_templates, sync_aws_connection, update_aws_connection_roles,
)


def test_generated_migration_policies_use_s3_create_job_action(monkeypatch):
    import app.main as module

    connection = SimpleNamespace(
        id=1, label="Example", secret_ocid="ocid1.vaultsecret.oc1..test",
        aws_account_id="123456789012", control_bucket="example-control-bucket",
        migration_role_arn="arn:aws:iam::123456789012:role/migration",
        batch_operations_role_arn="arn:aws:iam::123456789012:role/batch",
    )
    source = SimpleNamespace(
        aws_connection_id=1, aws_connection=connection, aws_connection_region=None,
        s3_bucket="example-source-bucket", s3_prefix="", prefixes=[],
    )
    session = SimpleNamespace(scalars=lambda _query: [source])
    monkeypatch.setattr(module, "aws_secret_payload", lambda _ocid: {})
    monkeypatch.setattr(module, "project_aws_permission_scope_fingerprint", lambda *_args: "test")

    connection_policy = aws_connection_permission_template(session, connection, "MIGRATION")["policy"]
    project = SimpleNamespace(id=1, name="Example")
    project_policy = project_aws_permission_templates(session, project, "MIGRATION")["templates"][0]["policy"]
    for policy in (connection_policy, project_policy):
        actions = {action for statement in policy["Statement"]
                   for action in ([statement["Action"]] if isinstance(statement["Action"], str)
                                  else statement["Action"])}
        assert "s3:CreateJob" in actions
        assert "s3control:CreateJob" not in actions


def test_roles_modal_reads_current_saved_arns(tmp_path, monkeypatch):
    import app.main as module

    engine = create_engine(f"sqlite+pysqlite:///{tmp_path / 'roles.db'}")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    monkeypatch.setattr(module, "record_event", lambda *_args, **_kwargs: None)
    with Session() as session:
        connection = AwsConnection(
            label="Example", secret_ocid="ocid1.vaultsecret.oc1..roles",
            aws_account_id="123456789012", default_region="us-east-1",
            control_bucket="example-control-bucket",
        )
        session.add(connection)
        session.commit()
        migration = "arn:aws:iam::123456789012:role/new-migration"
        batch = "arn:aws:iam::123456789012:role/new-batch"
        update_aws_connection_roles(connection.id, AwsConnectionRolesUpdate(
            migration_role_arn=migration, batch_operations_role_arn=batch,
        ), session)
        assert get_aws_connection_roles(connection.id, session) == {
            "migration_role_arn": migration,
            "batch_operations_role_arn": batch,
        }


def test_roles_modal_does_not_read_roles_from_secret(tmp_path, monkeypatch):
    import app.main as module

    engine = create_engine(f"sqlite+pysqlite:///{tmp_path / 'legacy-roles.db'}")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    roles = {
        "migration_role_arn": "arn:aws:iam::123456789012:role/legacy-migration",
        "batch_operations_role_arn": "arn:aws:iam::123456789012:role/legacy-batch",
    }
    monkeypatch.setattr(module, "aws_secret_payload", lambda _ocid: roles)
    with Session() as session:
        connection = AwsConnection(
            label="Legacy", secret_ocid="ocid1.vaultsecret.oc1..legacy-roles",
            aws_account_id="123456789012", default_region="us-east-1",
            control_bucket="example-control-bucket",
        )
        session.add(connection)
        session.commit()
        assert get_aws_connection_roles(connection.id, session) == {
            "migration_role_arn": "", "batch_operations_role_arn": "",
        }


def test_sync_is_retired_without_mutating_connection_or_sources(tmp_path, monkeypatch):
    import app.main as module

    engine = create_engine(f"sqlite+pysqlite:///{tmp_path / 'connection-sync.db'}")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    secret_ocid = "ocid1.vaultsecret.oc1..connection-sync"
    secret = {
        "schema_version": 1,
        "connection_name": "Updated endpoint",
        "aws_account_id": "123456789012",
        "default_region": "sa-east-1",
        "bootstrap_access_key_id": "AKIAEXAMPLE",
        "bootstrap_secret_access_key": "secret",
        "migration_role_arn": "arn:aws:iam::123456789012:role/migration",
        "batch_operations_role_arn": "arn:aws:iam::123456789012:role/batch",
        "control_bucket": "updated-control-bucket",
        "private_endpoint": {
            "s3_endpoint_url": "https://bucket.vpce-0123456789abcdef0-abc.s3.sa-east-1.vpce.amazonaws.com",
            "s3_addressing_style": "auto",
        },
    }
    monkeypatch.setattr(module, "aws_secret_payload", lambda _ocid: secret)
    monkeypatch.setattr(module, "record_event", lambda *_args, **_kwargs: None)

    with Session() as session:
        connection = AwsConnection(
            label="Connection", secret_ocid=secret_ocid, aws_account_id="123456789012",
            default_region="us-east-1", control_bucket="old-control-bucket",
            s3_endpoint_url="https://bucket.vpce-old.s3.us-east-1.vpce.amazonaws.com",
        )
        failed = Source(
            name="failed-discovery", s3_bucket="source", aws_region="us-east-1",
            destination_bucket="destination", status="DISCOVERY_FAILED", aws_connection=connection,
            aws_endpoint_snapshot_json=json.dumps({"s3_endpoint_url": connection.s3_endpoint_url}),
        )
        active = Source(
            name="active-discovery", s3_bucket="source-two", aws_region="us-east-1",
            destination_bucket="destination-two", status="DISCOVERING", aws_connection=connection,
            aws_endpoint_snapshot_json=json.dumps({"s3_endpoint_url": connection.s3_endpoint_url}),
        )
        session.add_all([connection, failed, active])
        session.commit()

        from fastapi import HTTPException
        import pytest
        with pytest.raises(HTTPException) as error:
            sync_aws_connection(connection.id, session)
        assert error.value.status_code == 410
        assert connection.default_region == "us-east-1"
        assert connection.control_bucket == "old-control-bucket"
        assert json.loads(failed.aws_endpoint_snapshot_json)["s3_endpoint_url"] == connection.s3_endpoint_url


def test_v2_precheck_uses_regional_endpoint_and_current_credentials(tmp_path, monkeypatch):
    import app.main as module
    import boto3

    engine = create_engine(f"sqlite+pysqlite:///{tmp_path / 'v2-precheck.db'}")
    Base.metadata.create_all(engine)
    Session = sessionmaker(bind=engine)
    calls = []

    class Client:
        def get_caller_identity(self):
            return {"Account": "123456789012"}

        def assume_role(self, **kwargs):
            calls.append(("assume_role", kwargs["RoleArn"]))
            return {"Credentials": {"AccessKeyId": "ASSUMED", "SecretAccessKey": "assumed-secret", "SessionToken": "token"}}

        def head_bucket(self, **kwargs):
            calls.append(("head_bucket", kwargs["Bucket"]))

    class FakeSession:
        def __init__(self, **kwargs):
            calls.append(("session", kwargs["aws_access_key_id"], kwargs["region_name"]))

        def client(self, service, **kwargs):
            calls.append(("client", service, kwargs["endpoint_url"]))
            return Client()

    monkeypatch.setattr(boto3, "Session", FakeSession)
    monkeypatch.setattr(module, "aws_secret_payload", lambda _ocid: {
        "schema_version": 2, "aws_account_id": "123456789012",
        "access_key_id": "AKIA-V2", "secret_access_key": "v2-secret",
    })
    with Session() as session:
        connection = AwsConnection(label="Bioinfo", secret_ocid="ocid1.vaultsecret.oc1..v2",
                                   aws_account_id="123456789012", default_region="", control_bucket="",
                                   migration_role_arn="arn:aws:iam::123456789012:role/migration")
        connection.regions.append(AwsConnectionRegion(aws_region="us-east-1", control_bucket="regional-control",
            sts_endpoint_url="https://sts.example.internal", active=True))
        session.add(connection)
        session.commit()
        result = module.validate_aws_connection(connection)

    assert result["status"] == "VALIDATED"
    assert ("session", "AKIA-V2", "us-east-1") in calls
    assert ("client", "sts", "https://sts.example.internal") in calls
    assert ("head_bucket", "regional-control") in calls
