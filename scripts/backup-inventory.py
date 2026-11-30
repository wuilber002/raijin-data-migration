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


def collect_backup_inventory(root: Path) -> dict:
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
        "update_retention_limit": 7,
        "items": items[:100],
        "truncated": len(items) > 100,
    }


if __name__ == "__main__":
    if len(sys.argv) != 2:
        raise SystemExit("usage: backup-inventory.py BACKUP_DIRECTORY")
    print(json.dumps(collect_backup_inventory(Path(sys.argv[1])), separators=(",", ":")))
