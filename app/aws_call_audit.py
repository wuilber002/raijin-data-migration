"""Bounded, structured AWS API evidence in the host's persistent application log.

Never log request parameters or successful response bodies: S3 object data,
STS credentials and signed URLs can all appear there. The host log collector
includes these records in diagnostic bundles for the selected period.
"""

from __future__ import annotations

import json
import os
import re
from datetime import datetime, timezone
from functools import partial

import boto3


def redact_aws_message(value: object) -> str:
    message = " ".join(str(value or "").split())
    message = re.sub(r"(?i)https?://[^\s]+", "[REDACTED_URL]", message)
    message = re.sub(
        r"(?i)(x-amz-security-token|x-amz-signature|authorization|credential|signature|token|"
        r"secret[_-]?access[_-]?key|aws[_-]?secret[_-]?access[_-]?key|"
        r"access[_-]?key[_-]?id|password|session[_-]?token)\s*[\"']?\s*[:=]\s*[\"']?[^\s&;,\"']+",
        r"\1=[REDACTED]", message,
    )
    message = re.sub(r"(?i)\bBearer\s+[^\s]+", "Bearer [REDACTED]", message)
    message = re.sub(r"\b(?:AKIA|ASIA)[A-Z0-9]{16}\b", "[REDACTED_ACCESS_KEY]", message)
    return message[:1200]


def _safe_identifier(value: object) -> str | None:
    return value if isinstance(value, str) and re.fullmatch(r"[A-Za-z][A-Za-z0-9_.-]{0,79}", value) else None


def _safe_request_id(value: object) -> str | None:
    return value if isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9-]{1,128}", value) else None


def _write_record(record: dict) -> None:
    # One bounded write avoids interleaving records from concurrent workers.
    # Never let diagnostic I/O change the outcome of an AWS operation.
    try:
        line = "AWS_API_CALL " + json.dumps(record, ensure_ascii=True, separators=(",", ":")) + "\n"
        os.write(1, line.encode("utf-8"))
    except (OSError, TypeError, ValueError):
        pass


def _identity(event_name: str) -> tuple[str, str]:
    parts = event_name.split(".", 2)
    return (parts[1], parts[2]) if len(parts) == 3 else ("unknown", "unknown")


def _after_call(*, event_name: str, parsed: dict, http_response, context: dict,
                audit_context: dict, **_kwargs) -> None:
    service, operation = _identity(event_name)
    metadata = (parsed.get("ResponseMetadata") or {}) if isinstance(parsed, dict) else {}
    error = (parsed.get("Error") or {}) if isinstance(parsed, dict) else {}
    status = getattr(http_response, "status_code", None)
    record = {
        "at": datetime.now(timezone.utc).isoformat(),
        "service": service, "operation": operation,
        "region": context.get("client_region"),
        "outcome": "ERROR" if isinstance(status, int) and status >= 300 else "SUCCESS",
        "http_status": status if isinstance(status, int) else None,
        "request_id": _safe_request_id(metadata.get("RequestId") or metadata.get("RequestID")),
        "retry_attempts": metadata.get("RetryAttempts"),
        "aws_code": _safe_identifier(error.get("Code")),
    }
    if record["outcome"] == "ERROR":
        record["aws_message"] = redact_aws_message(error.get("Message"))
    record.update(audit_context)
    _write_record(record)


def _after_call_error(*, event_name: str, exception: Exception, context: dict,
                      audit_context: dict, **_kwargs) -> None:
    service, operation = _identity(event_name)
    _write_record({
        "at": datetime.now(timezone.utc).isoformat(),
        "service": service, "operation": operation,
        "region": context.get("client_region"),
        "outcome": "TRANSPORT_ERROR", "exception": type(exception).__name__,
        **audit_context,
    })


def audited_session(*args, **kwargs) -> boto3.Session:
    """Instrument every API call made by this session, including STS refreshes."""
    requested_context = kwargs.pop("audit_context", {})
    audit_context = {
        key: value for key, value in requested_context.items()
        if key in {"source_id", "connection_id", "wave_id"} and type(value) is int and value > 0
    }
    session = boto3.Session(*args, **kwargs)
    events = getattr(session, "events", None)
    if events is not None:  # Contract-test fakes have no botocore event emitter.
        events.register("after-call.*.*", partial(_after_call, audit_context=audit_context))
        events.register("after-call-error.*.*", partial(_after_call_error, audit_context=audit_context))
    return session
