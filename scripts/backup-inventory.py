"""Summarize host PostgreSQL dumps for the read-only platform status.

The PGDMP header check is deliberately named ``format_ok``: it is not a
restore test and must never be presented to operators as proof of recovery.
"""

from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path


def backup_headroom(free_bytes: int | None, database_bytes: int | None,
                    minimum_free_bytes: int, size_multiplier_percent: int) -> dict:
    """Mirror the backup precheck and add an advisory cushion before it fails."""
    valid = (free_bytes is not None and database_bytes is not None and database_bytes >= 0
             and minimum_free_bytes >= 0 and size_multiplier_percent > 0)
    if not valid:
        return {"state": "UNKNOWN", "database_size_bytes": database_bytes,
                "required_free_bytes": None, "warning_free_bytes": None,
                "headroom_bytes": None}
    required = database_bytes * size_multiplier_percent // 100 + minimum_free_bytes
    warning = required + max(2 * 1024**3, database_bytes // 4)
    return {
        "state": "BLOCKED" if free_bytes < required else "WARNING" if free_bytes < warning else "READY",
        "database_size_bytes": database_bytes,
        "required_free_bytes": required,
        "warning_free_bytes": warning,
        "headroom_bytes": free_bytes - required,
    }


def collect_backup_inventory(root: Path, database_bytes: int | None = None,
                             minimum_free_bytes: int = 10 * 1024**3,
                             size_multiplier_percent: int = 120) -> dict:
    items = []
    for path in root.glob("migration-*.dump"):
        if path.is_symlink() or not path.is_file():
            continue
        try:
            stat = path.stat()
            with path.open("rb") as backup:
                format_ok = backup.read(5) == b"PGDMP"
        except OSError:
            # A concurrent retention rotation may remove an entry between the
            # directory scan and stat/open; the next host snapshot catches up.
            continue
        reason = "update" if path.name.startswith("migration-update-") else "daily" if path.name.startswith("migration-daily-") else "legacy"
        items.append({
            "name": path.name,
            "reason": reason,
            "size_bytes": stat.st_size,
            "modified_at": datetime.fromtimestamp(stat.st_mtime, timezone.utc).isoformat(),
            "format_ok": format_ok,
        })
    items.sort(key=lambda item: item["modified_at"], reverse=True)
    try:
        volume = os.statvfs(root)
        free_bytes = volume.f_bavail * volume.f_frsize
    except OSError:
        free_bytes = None
    return {
        "count": len(items),
        "update_count": sum(item["reason"] == "update" for item in items),
        "daily_count": sum(item["reason"] == "daily" for item in items),
        "total_bytes": sum(item["size_bytes"] for item in items),
        "filesystem_free_bytes": free_bytes,
        "headroom": backup_headroom(free_bytes, database_bytes, minimum_free_bytes,
                                     size_multiplier_percent),
        "update_retention_limit": 7,
        "items": items[:100],
        "truncated": len(items) > 100,
    }


if __name__ == "__main__":
    if len(sys.argv) not in {2, 3}:
        raise SystemExit("usage: backup-inventory.py BACKUP_DIRECTORY [DATABASE_BYTES]")
    try:
        database_size = int(sys.argv[2]) if len(sys.argv) == 3 and sys.argv[2] else None
        minimum = int(os.environ.get("RAIJIN_LOGICAL_BACKUP_MIN_FREE_BYTES", "10737418240"))
        multiplier = int(os.environ.get("RAIJIN_LOGICAL_BACKUP_SIZE_MULTIPLIER_PERCENT", "120"))
    except ValueError:
        database_size, minimum, multiplier = None, -1, 0
    print(json.dumps(collect_backup_inventory(Path(sys.argv[1]), database_size,
                                             minimum, multiplier), separators=(",", ":")))
