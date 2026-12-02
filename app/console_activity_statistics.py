"""Compensable activity windows, not operational scheduling decisions.

Window membership is encoded at consolidation time. One sparse deadline wakes
the original object after the next boundary; a dashboard never recounts the
completion history to advance a rolling rate. Bytes remain exact integers.
"""

from datetime import timedelta

from app.console_read_facts import timestamp

VERSION = 1
SMALL_OBJECT_BYTES = 16 * 1024 * 1024
METRICS = frozenset({"transfer_files_300", "transfer_bytes_300", "small_bytes_15",
                     "restored_files_300", "live_mbps_120", "multipart_objects"})


def encode(row, at):
    at = timestamp(at)
    values, deadlines = {}, []

    def inside(value, seconds):
        stamp = timestamp(value)
        if stamp is None or stamp < at-timedelta(seconds=seconds):
            return False
        # Public windows use timestamp >= cutoff, including equality. The
        # contribution leaves at the first representable instant afterwards.
        deadlines.append(stamp+timedelta(seconds=seconds, microseconds=1))
        return True

    size = int(row.get("size_bytes") or 0)
    if inside(row.get("transferred_at"), 300):
        values.update(transfer_files_300=1, transfer_bytes_300=size)
    if size <= SMALL_OBJECT_BYTES and inside(row.get("transferred_at"), 15):
        values["small_bytes_15"] = size
    archive = row.get("storage_class") in {
        "GLACIER", "DEEP_ARCHIVE", "INTELLIGENT_TIERING_ARCHIVE_ACCESS",
        "INTELLIGENT_TIERING_DEEP_ARCHIVE_ACCESS"} or (
            row.get("storage_class") == "INTELLIGENT_TIERING"
            and row.get("archive_status") in {"ARCHIVE_ACCESS", "DEEP_ARCHIVE_ACCESS"})
    if archive and inside(row.get("restored_at"), 300):
        values["restored_files_300"] = 1
    if row.get("state") == "TRANSFERRING" and inside(row.get("transfer_progress_at"), 120):
        values["live_mbps_120"] = float(row.get("transfer_rate_mbps") or 0)
    if row.get("multipart_upload_id") is not None:
        values["multipart_objects"] = 1
    result = {"activity_version": VERSION,
              "activity_values": {key: value for key, value in values.items() if value}}
    if deadlines:
        result["activity_expires_at"] = min(deadlines).isoformat()
    return result


def metrics(payload):
    if payload.get("activity_version") != VERSION:
        return {}
    return {"activity_"+name: value for name, value in payload.get("activity_values", {}).items()
            if name in METRICS and value}


def contributions(payload):
    if not payload or payload.get("activity_version") != VERSION:
        return {}
    values = {"objects": 1, **metrics(payload)}
    result = {(scope, payload[key], "activity"): values for scope, key in (("source", "s"), ("wave", "w"))
              if payload.get(key) is not None}
    if payload.get("s") is not None and payload.get("w") is not None:
        # A source-filtered live rate and a wave-filtered active-transfer row
        # deliberately have different ownership rules in the public contract.
        # Preserve both axes instead of assuming a perfectly clean history.
        result[("wave", payload["w"], "activity-source:"+str(payload["s"]))] = values
    return result


def clock(payload):
    if not payload or payload.get("activity_version") != VERSION or not payload.get("activity_expires_at"):
        return None
    return {"s": payload.get("s"), "w": payload.get("w"), "t": payload.get("t"),
            "fact_expires_at": payload["activity_expires_at"], "expiry_accounted": False}
