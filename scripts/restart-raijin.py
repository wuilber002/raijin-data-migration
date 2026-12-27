"""Operator-initiated host restart, only inside a quiescent maintenance window."""
import argparse
from datetime import datetime, timezone
import fcntl
import json
import os
from pathlib import Path
import pwd
import subprocess
import uuid

CONTROL = Path("/var/lib/raijin-data-migration/update-control")
WEB = CONTROL.parent / "web-bind-control"
MARKER = Path("/run/raijin-manual-restart.json")


def restart():
    with (CONTROL / "lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if any((root / name).exists() for root in (CONTROL, WEB)
               for name in ("request.json", "request.json.processing")):
            raise SystemExit("Update or network change pending.")
        state = json.loads(subprocess.check_output([
            "podman", "exec", "-e", "PYTHONPATH=/app", "raijin-app",
            "python3", "scripts/maintenance-control.py", "status"], timeout=30))
        if not (state.get("active") and state.get("quiescent")
                and state.get("state") in ("QUIESCENT", "PAUSED_AFTER_UPDATE", "ERROR_PAUSED")):
            raise SystemExit("Active, quiescent maintenance required. No restart requested.")
        actor = pwd.getpwuid(int(os.environ.get("SUDO_UID", os.getuid()))).pw_name
        receipt = dict(id=uuid.uuid4().hex, actor=actor, requested_at=datetime.now(timezone.utc).isoformat())
        output = MARKER.open("x")
        try:
            with output:
                json.dump(receipt, output)
            subprocess.run(["systemctl", "restart", "raijin-data-migration.service"], check=True)
        finally:
            MARKER.unlink(missing_ok=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--confirm", action="store_true", required=True)
    parser.parse_args()
    if os.geteuid() != 0:
        parser.error("Run via sudo on the Raijin host.")
    os.umask(0o077)
    restart()
