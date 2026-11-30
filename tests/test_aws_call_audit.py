"""Every boto3 session used by Raijin emits bounded AWS call evidence."""

import ast
from pathlib import Path

from botocore.stub import Stubber

from app import aws_call_audit


def test_production_modules_create_boto3_sessions_only_through_audit_factory():
    app_root = Path(__file__).resolve().parents[1] / "app"
    for path in app_root.rglob("*.py"):
        if path.name == "aws_call_audit.py":
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                assert all(alias.name != "boto3" for alias in node.names), str(path)
            if isinstance(node, ast.ImportFrom):
                assert node.module != "boto3", str(path)
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
                assert not (isinstance(node.func.value, ast.Name)
                            and node.func.value.id == "boto3"
                            and node.func.attr in {"Session", "client"}), str(path)


def test_audited_session_records_success_and_aws_error_without_response_body(monkeypatch):
    records = []
    monkeypatch.setattr(aws_call_audit, "_write_record", records.append)
    session = aws_call_audit.audited_session(
        aws_access_key_id="AKIAEXAMPLE000000000", aws_secret_access_key="private-secret",
        region_name="us-east-1",
        audit_context={"source_id": 34, "connection_id": 2, "secret_access_key": "never-log"},
    )
    client = session.client("sts")
    with Stubber(client) as stubber:
        stubber.add_response("get_caller_identity", {
            "UserId": "AIDATEST", "Account": "123456789012",
            "Arn": "arn:aws:iam::123456789012:user/test",
            "ResponseMetadata": {"RequestId": "request-1", "HTTPStatusCode": 200},
        })
        stubber.add_client_error(
            "get_caller_identity", service_error_code="AccessDenied",
            service_message="not authorized for sts:GetCallerIdentity token=private-token",
            http_status_code=403,
        )
        client.get_caller_identity()
        try:
            client.get_caller_identity()
        except client.exceptions.ClientError:
            pass

    assert len(records) == 2
    assert records[0]["outcome"] == "SUCCESS"
    assert records[0]["operation"] == "GetCallerIdentity"
    assert records[0]["source_id"] == 34
    assert records[0]["connection_id"] == 2
    assert "secret_access_key" not in records[0]
    assert "Arn" not in records[0] and "Account" not in records[0]
    assert records[1]["outcome"] == "ERROR"
    assert records[1]["aws_code"] == "AccessDenied"
    assert "sts:GetCallerIdentity" in records[1]["aws_message"]
    assert "private-token" not in records[1]["aws_message"]
