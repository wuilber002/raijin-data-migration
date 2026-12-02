#!/usr/bin/env bash
# Installed outside the release: an old checkout must not restart unsupported workers.
set -euo pipefail
marker=/var/lib/raijin-data-migration/update-control/maintenance-protocol-required
manifest=/opt/raijin-data-migration/release/release-manifest.json
[[ -e "$marker" ]] || exit 0
python3 - "$marker" "$manifest" <<'PY'
import json
import sys
try:
    required = int(open(sys.argv[1], encoding="utf-8").read().strip())
    actual = json.load(open(sys.argv[2], encoding="utf-8"))["contracts"]["maintenance_protocol"]
    if required != 1 or type(actual) is not int or actual < required:
        raise ValueError("unsupported")
except Exception:
    raise SystemExit("Runtime blocked: release does not support the required maintenance protocol. Preserve the database and use the maintenance recovery runbook.")
PY
