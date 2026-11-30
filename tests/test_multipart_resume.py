import base64
import hashlib
import os
from datetime import timedelta
from pathlib import Path

from botocore.exceptions import ClientError
import pytest


# The worker imports the application module. These values make that import
# deterministic in CI; these unit tests never open a database connection.
_password = Path("/tmp/raijin-test-password")
_password.write_text("test-password", encoding="utf-8")
os.environ.setdefault("DATABASE_URL", "sqlite+pysqlite:///:memory:")
os.environ.setdefault("POSTGRES_PASSWORD_FILE", str(_password))
os.environ.setdefault("OCI_RUNTIME_CONFIG_FILE", "/tmp/raijin-test-oci-runtime.json")

from app.real_worker import (
    AWS_CLIENT_CONFIG,
    actionable_aws_error_summary,
    aws_transfer_error_evidence,
    batch_manifest_fields,
    classify_task_error,
    safe_worker_error_summary,
    permanent_transfer_error_message,
    restored_object_is_unavailable,
    WORKER_ID,
    effective_multipart_part_size,
    expected_part_size,
    multipart_audit_matches,
    reconcile_multipart_checkpoint,
    restore_submission_error,
    multipart_upload_is_definitively_missing,
    multipart_parts_on_oci,
    reusable_multipart_part,
    request_worker_shutdown,
    utcnow,
    worker_shutdown_requested,
    _worker_shutdown_requested,
    worker_can_reclaim_lease,
)


def test_worker_shutdown_request_is_a_cooperative_flag():
    _worker_shutdown_requested.clear()
    assert not worker_shutdown_requested()
    request_worker_shutdown()
    assert worker_shutdown_requested()
    _worker_shutdown_requested.clear()


class Part:
    def __init__(self, number, etag, size):
        self.part_num = number
        self.etag = etag
        self.size = size


class Response:
    def __init__(self, parts, page=None):
        self.data = type("Data", (), {"parts": parts})()
        self.headers = {"opc-next-page": page} if page else {}


class ListResponse:
    def __init__(self, parts, page=None):
        self.data = parts
        self.headers = {"opc-next-page": page} if page else {}


class MultipartClient:
    def __init__(self):
        self.calls = []

    def list_multipart_upload_parts(self, namespace, bucket, key, upload_id, **kwargs):
        self.calls.append(kwargs)
        if not kwargs.get("page"):
            return Response([Part(1, "etag-1", 64)], "next")
        return Response([Part(2, "etag-2", 11)])


def test_expected_part_size_handles_final_short_part():
    assert expected_part_size(139, 1, 64) == 64
    assert expected_part_size(139, 2, 64) == 64
    assert expected_part_size(139, 3, 64) == 11
    assert expected_part_size(139, 4, 64) == 0


def test_multipart_parts_listing_paginates_and_keeps_evidence():
    client = MultipartClient()
    parts = multipart_parts_on_oci(client, "ns", "bucket", "key", "upload")
    assert parts == {1: {"etag": "etag-1", "size": 64}, 2: {"etag": "etag-2", "size": 11}}
    assert client.calls == [{"limit": 1000}, {"limit": 1000, "page": "next"}]


def test_multipart_parts_listing_accepts_the_oci_sdk_bare_list_shape():
    class Client:
        def list_multipart_upload_parts(self, *_args, **_kwargs):
            part = Part(1, "etag-1", 64)
            part.part_number = part.part_num
            del part.part_num
            return ListResponse([part])

    assert multipart_parts_on_oci(Client(), "ns", "bucket", "key", "upload") == {1: {"etag": "etag-1", "size": 64}}


def test_multipart_parts_listing_accepts_json_mapping_shape():
    class Client:
        def list_multipart_upload_parts(self, *_args, **_kwargs):
            return type("Response", (), {
                "data": {"parts": [{"partNumber": 1, "etag": "etag-1", "size": 64}]},
                "headers": {},
            })()

    assert multipart_parts_on_oci(Client(), "ns", "bucket", "key", "upload") == {1: {"etag": "etag-1", "size": 64}}


def test_resume_skips_only_a_remote_part_with_persisted_sha_evidence():
    assert reusable_multipart_part({"etag": "etag", "size": 64}, {"sha256": "digest"}, 64)
    assert not reusable_multipart_part({"etag": "etag", "size": 63}, {"sha256": "digest"}, 64)
    assert not reusable_multipart_part({"etag": "etag", "size": 64}, {}, 64)


def test_only_an_explicit_oci_not_found_may_discard_a_multipart_checkpoint():
    import oci

    missing = oci.exceptions.ServiceError(404, "MultipartUploadNotFound", {}, "gone")
    unavailable = oci.exceptions.ServiceError(503, "ServiceUnavailable", {}, "retry later")
    assert multipart_upload_is_definitively_missing(missing)
    assert not multipart_upload_is_definitively_missing(unavailable)
    assert not multipart_upload_is_definitively_missing(ConnectionError("temporary TLS failure"))


def test_transient_part_listing_error_preserves_the_checkpoint_for_retry():
    import oci

    class UnavailableClient:
        def list_multipart_upload_parts(self, *_args, **_kwargs):
            raise oci.exceptions.ServiceError(503, "ServiceUnavailable", {}, "retry later")

    with pytest.raises(RuntimeError, match="preserving it for retry"):
        reconcile_multipart_checkpoint(UnavailableClient(), "ns", "bucket", "key", "upload")

    class MissingClient:
        def list_multipart_upload_parts(self, *_args, **_kwargs):
            raise oci.exceptions.ServiceError(404, "MultipartUploadNotFound", {}, "gone")

    assert reconcile_multipart_checkpoint(MissingClient(), "ns", "bucket", "key", "upload") is None


def test_resumed_multipart_deep_audit_uses_part_evidence_without_source_reread():
    digests = [hashlib.sha256(b"first").digest(), hashlib.sha256(b"second").digest()]
    evidence = {str(index): {"sha256": base64.b64encode(digest).decode()} for index, digest in enumerate(digests, 1)}
    assert multipart_audit_matches(evidence, digests)
    assert not multipart_audit_matches(evidence, [digests[1], digests[0]])


def test_multipart_part_size_is_increased_only_when_needed_for_oci_part_limit():
    mib = 1024 * 1024
    assert effective_multipart_part_size(128 * mib, 64 * mib) == 64 * mib
    total_size = 10_001 * 64 * mib
    assert effective_multipart_part_size(total_size, 64 * mib) == (total_size + 9_999) // 10_000


def test_worker_identity_is_stable_for_restart_reclaim():
    assert WORKER_ID.startswith("raiju-")
    now = utcnow()
    assert worker_can_reclaim_lease(WORKER_ID, now + timedelta(minutes=5), now)
    assert not worker_can_reclaim_lease("another-worker", now + timedelta(minutes=5), now)
    assert worker_can_reclaim_lease("another-worker", now - timedelta(seconds=1), now)


def test_aws_clients_have_bounded_network_retries():
    assert AWS_CLIENT_CONFIG.connect_timeout == 10
    assert AWS_CLIENT_CONFIG.read_timeout == 120
    assert AWS_CLIENT_CONFIG.retries["max_attempts"] == 4


def test_batch_manifest_uses_aws_required_csv_field_names():
    assert batch_manifest_fields(False) == ["Bucket", "Key"]
    assert batch_manifest_fields(True) == ["Bucket", "Key", "VersionId"]


def test_aws_task_errors_retry_only_for_transient_service_pressure():
    throttled = type("ClientError", (Exception,), {"response": {"ResponseMetadata": {"HTTPStatusCode": 503}, "Error": {"Code": "SlowDown"}}})()
    denied = type("ClientError", (Exception,), {"response": {"ResponseMetadata": {"HTTPStatusCode": 403}, "Error": {"Code": "AccessDenied"}}})()
    malformed = type("ClientError", (Exception,), {"response": {"ResponseMetadata": {"HTTPStatusCode": 400}, "Error": {"Code": "InvalidRequest"}}})()
    assert classify_task_error(throttled)[0] == "retry"
    assert classify_task_error(denied)[0] == "failed"
    assert classify_task_error(malformed)[0] == "failed"
    assert classify_task_error(TimeoutError("provider request timed out"))[0] == "retry"
    assert classify_task_error(ConnectionResetError("connection reset by peer"))[0] == "retry"


def test_actionable_aws_error_keeps_iam_action_and_resource_but_redacts_tokens():
    denied = ClientError(
        {"Error": {"Code": "AccessDenied", "Message": (
            "User: arn:aws:sts::339713075848:assumed-role/role-oracle-s3-migration/worker "
            "is not authorized to perform: s3:CreateJob on resource: '*' "
            "because no identity-based policy allows it. token=secret-value"
        )}, "ResponseMetadata": {"HTTPStatusCode": 403}},
        "CreateJob",
    )
    summary = actionable_aws_error_summary(denied)
    assert "403 AccessDenied CreateJob" in summary
    assert "s3:CreateJob" in summary
    assert "resource: '*'" in summary
    assert "token=[REDACTED]" in summary
    assert "secret-value" not in summary


def test_access_denied_get_object_becomes_an_actionable_non_retryable_transfer_error():
    denied = ClientError(
        {"Error": {"Code": "AccessDenied"}, "ResponseMetadata": {"HTTPStatusCode": 403}},
        "GetObject",
    )
    disposition, summary = classify_task_error(denied)
    assert disposition == "failed"
    message = permanent_transfer_error_message(denied, summary)
    assert "s3:GetObject" in message
    assert "s3:GetObjectVersion" in message


def test_aws_transfer_error_evidence_preserves_actionable_context_and_redacts_bearer_values():
    from app.main import ObjectRecord, Source

    denied = ClientError(
        {"Error": {"Code": "AccessDenied", "Message": (
            'User: arn:aws:sts::123456789012:assumed-role/migration/worker is not authorized to perform: '
            's3:GetObject on resource: "arn:aws:s3:::example/path"; token=secret-value')},
         "ResponseMetadata": {"HTTPStatusCode": 403, "RequestId": "request-123"}},
        "GetObject",
    )
    evidence = aws_transfer_error_evidence(
        denied, Source(s3_bucket="example"), ObjectRecord(object_key="sensitive/path.txt"),
    )

    assert evidence["operation"] == "GetObject"
    assert evidence["http_status"] == 403
    assert evidence["error_code"] == "AccessDenied"
    assert "arn:aws:s3:::example/path" in evidence["provider_message"]
    assert "secret-value" not in evidence["provider_message"]
    assert evidence["object_key_sha256"] == hashlib.sha256(b"sensitive/path.txt").hexdigest()


def test_unknown_worker_errors_fail_instead_of_looping_indefinitely():
    disposition, summary = classify_task_error(ValueError("bad local configuration"))
    assert disposition == "failed"
    assert "ValueError" in summary


def test_worker_error_summary_never_persists_untrusted_exception_text():
    error = RuntimeError("secret_access_key=very-sensitive-value object=patient-123")
    assert safe_worker_error_summary(error) == "RuntimeError"
    assert classify_task_error(error) == ("failed", "RuntimeError")
    service_error = type("ServiceError", (Exception,), {
        "status": 403, "code": "AccessDenied", "operation_name": "HeadObject",
    })("bearer=secret-value")
    assert safe_worker_error_summary(service_error) == "ServiceError (HTTP 403 AccessDenied HeadObject)"
    hostile_code = type("ServiceError", (Exception,), {"code": "token=secret-value"})()
    assert safe_worker_error_summary(hostile_code) == "ServiceError"
    throttled_oci = type("ServiceError", (Exception,), {"status": 429, "code": "TooManyRequests"})()
    assert classify_task_error(throttled_oci) == ("retry", "ServiceError (HTTP 429 TooManyRequests)")


def test_restore_submission_preserves_safe_stage_and_region_mismatch():
    mismatch = restore_submission_error(
        "preflight", RuntimeError("Control bucket region mismatch: sa-east-1; restore source bucket is us-east-1")
    )
    assert classify_task_error(mismatch) == (
        "failed", "Restore submission failed at preflight: control bucket region sa-east-1 differs from source region us-east-1"
    )
    denied = ClientError(
        {"Error": {"Code": "AccessDenied", "Message": "token=secret-value"},
         "ResponseMetadata": {"HTTPStatusCode": 403}}, "CreateJob"
    )
    summary = safe_worker_error_summary(restore_submission_error("S3 Batch job creation", denied))
    assert "S3 Batch job creation" in summary
    assert "HTTP 403 AccessDenied CreateJob" in summary
    assert "secret-value" not in summary
    hostile = restore_submission_error("preflight", RuntimeError("secret_access_key=very-sensitive-value"))
    assert safe_worker_error_summary(hostile) == "Restore submission failed at preflight: RuntimeError"


def test_restore_submission_preserves_redacted_aws_create_job_denial():
    denied = ClientError(
        {"Error": {"Code": "AccessDenied", "Message": (
            "User: arn:aws:sts::123456789012:assumed-role/migration/worker is not authorized "
            "to perform: s3:CreateJob on resource: '*' because no identity-based policy allows it. "
            "secret_access_key=private-value token=other-private-value "
            "https://example.com/?X-Amz-Credential=private-value"
        )}, "ResponseMetadata": {"HTTPStatusCode": 403}}, "CreateJob"
    )
    summary = safe_worker_error_summary(restore_submission_error("S3 Batch job creation", denied))
    assert "s3:CreateJob" in summary
    assert "no identity-based policy allows it" in summary
    assert "HTTP 403 AccessDenied CreateJob" in summary
    assert "private-value" not in summary
    assert "other-private-value" not in summary
    assert "[REDACTED_URL]" in summary


def test_only_expired_archived_object_errors_require_restore_reapproval():
    unavailable = ClientError(
        {"Error": {"Code": "InvalidObjectState"}, "ResponseMetadata": {"HTTPStatusCode": 403}},
        "GetObject",
    )
    denied = ClientError(
        {"Error": {"Code": "AccessDenied"}, "ResponseMetadata": {"HTTPStatusCode": 403}},
        "GetObject",
    )
    assert restored_object_is_unavailable(unavailable)
    assert not restored_object_is_unavailable(denied)
