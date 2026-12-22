"""Pure, versioned console contracts built from small persisted projections.

These builders must not query object inventories, transfer queues or cloud
providers. Exact bytes are kept as integers and presentation belongs to readers.
"""

from __future__ import annotations

CONTRACT_VERSION = 2
INTEGER_TOTALS = (
    "objects", "bytes", "transferred_objects", "transferred_bytes",
    "confirmed_objects", "confirmed_bytes", "adopted_objects", "adopted_bytes",
    "verified_objects", "verified_bytes", "failed_objects", "failed_bytes",
    "restored_objects", "restored_bytes", "restore_requested_objects",
    "restore_available_objects", "delivery_accepted_objects", "in_flight_objects", "in_flight_bytes",
)
SOURCE_FIELDS = (
    "id", "name", "migration_project_id", "aws_connection_id", "aws_region",
    "s3_bucket", "destination_bucket", "destination_prefix", "status", "archived_at",
    "discovery_generation", "discovery_completed_at", "discovery_requested_at",
    "discovery_elapsed_seconds", "discovery_pages_completed", "discovery_objects_inserted",
    "discovery_size_bytes", "discovery_inventory_objects", "destination_validation_status",
    "destination_validation_at", "continuous_transfer_drain_requested",
)


def source_contract(source, projection, *, aws_account_id=None):
    totals = {**{name: 0 for name in INTEGER_TOTALS}, **projection.get("totals", {})}
    observed = bool(totals["objects"] or source.get("discovery_completed_at") is not None
                    or source.get("discovery_inventory_objects") is not None)
    complete = bool(observed and source.get("status") == "DISCOVERED")
    return {
        **projection, "totals": totals,
        "source": {name: source.get(name) for name in SOURCE_FIELDS},
        "aws_account_id": aws_account_id,
        "inventory_status": "COMPLETE" if complete else "PARTIAL" if observed else "UNKNOWN",
        "inventory_observed": observed, "inventory_complete": complete,
        "discovery_generation": int(source.get("discovery_generation") or 0),
    }


def executive_contract(project, sources):
    """The public executive structure, without its former inventory GROUP BY."""
    rows = []
    known = True
    for payload in sorted(sources, key=lambda item: (item["source"].get("name") or "", item["source"]["id"])):
        source = payload["source"]
        managerial = payload["managerial"]
        totals = managerial.get("totals", {})
        observed = managerial["inventory_observed"]
        known = known and observed
        count, size = totals.get("objects", 0), totals.get("bytes", 0)
        confirmed, confirmed_size = totals.get("confirmed_objects", 0), totals.get("confirmed_bytes", 0)
        rows.append({
            "source_id": source["id"], "source_name": source.get("name"),
            "aws": {"account_id": payload.get("aws_account_id"), "region": source.get("aws_region"),
                    "bucket_name": source.get("s3_bucket"),
                    "bucket_tier": " / ".join(sorted(managerial.get("storage_classes", {}))) or "—",
                    "tier_totals": managerial.get("storage_classes", {}) if observed else {},
                    "bucket_files": count if observed else None, "bucket_size_bytes": size if observed else None},
            "oci": {"region": "—", "bucket_name": source.get("destination_bucket"), "bucket_tier": "STANDARD",
                    "bucket_files": confirmed if observed else None, "bucket_size_bytes": confirmed_size if observed else None},
            "percentage": {"files": confirmed * 100 / count if count else 0 if observed else None,
                           "size": confirmed_size * 100 / size if size else 0 if observed else None},
            "source_last_transfer_unix_timestamp": payload.get("last_transfer_unix"),
            "inventory_status": managerial["inventory_status"],
            "inventory_generation": managerial.get("inventory_generation"),
            "discovery_generation": managerial.get("discovery_generation"),
            "inventory_completed_at": managerial.get("completed_at"),
            "partial_inventory": payload.get("partial_inventory"),
        })
    total = lambda cloud, field: sum(int(row[cloud][field] or 0) for row in rows) if known else None
    files, size = total("aws", "bucket_files"), total("aws", "bucket_size_bytes")
    confirmed, confirmed_size = total("oci", "bucket_files"), total("oci", "bucket_size_bytes")
    return {
        "project_id": project["id"], "project_name": project["name"], "source_count": len(rows),
        "total_files": files, "total_size_bytes": size, "total_oci_files": confirmed,
        "total_oci_size_bytes": confirmed_size,
        "total_copied_percentage": confirmed_size * 100 / size if size else 0 if known else None,
        "sources": rows, "inventory_available": known,
    }
