"""Exercise the real host orchestration with inert command adapters only."""

from pathlib import Path
import subprocess

import pytest

ROOT = Path(__file__).resolve().parents[1]
SOURCE = (ROOT / "scripts/process-update-request.sh").read_text()


@pytest.mark.parametrize("failure,expected", [
    ("none", "SUCCEEDED"), ("backup", "FAILED"), ("build", "FAILED"),
    ("migration", "FAILED"), ("startup", "ROLLED_BACK"), ("both-starts", "FAILED"),
    ("unknown-work", "REJECTED"), ("after-backup", "REJECTED"), ("cancel", "REJECTED"),
    ("resources", "REJECTED"),
])
def test_host_updates_preserve_maintenance_and_obey_safe_boundaries(tmp_path, failure, expected):
    trace = tmp_path / "trace"
    backup = tmp_path / "backup"
    backup.write_text(r'''#!/bin/bash
printf "backup\n" >>"$TRACE"
printf 'context:%s:%s:%s:%s\n' "$RAIJIN_REUSE_WINDOW" "$RAIJIN_REUSE_CURRENT" \
    "$RAIJIN_REUSE_TARGET" "$RAIJIN_UPDATE_REQUEST_ID" >>"$TRACE"
[[ "$FAILURE" != backup ]]
''')
    backup.chmod(0o700)
    function = SOURCE[SOURCE.index("apply_update() {"):SOURCE.index('[[ -s "$request" ]]')]
    harness = r'''
set -euo pipefail
request_maintenance_id=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa
request_id=dddddddddddddddddddddddddddddddd
requested_revision=bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb
install_root=/not-a-real-release
service=not-a-real-systemd-service
held=true
starts=0
revision() { printf '%s\n' cccccccccccccccccccccccccccccccccccccccc; }
check_update() { printf '%s\n' "$requested_revision"; }
update_strategy() { printf '%s\n' WEB_ONLY_ROLLING; }
write_result() { printf 'state:%s\n' "$1" >>"$TRACE"; }
write_detail() { :; }
wait_for_maintenance() { [[ "$FAILURE" != unknown-work ]]; }
host_resources_ready() { [[ "$FAILURE" != resources ]]; }
runtime_is_quiescent_for_update() {
  [[ "$FAILURE" != after-backup ]] || ! grep -qx backup "$TRACE"
}
runtime_is_drained() { return 1; }
cancel_update_at_safe_boundary() { [[ "$FAILURE" == cancel ]] && { write_result REJECTED cancelled; return 0; }; return 1; }
update_cancel_requested() { return 1; }
build_release_image() { printf 'build\n' >>"$TRACE"; [[ "$FAILURE" != build ]]; }
image_retention() { :; }
apply_database_migration() {
  printf 'migration\n' >>"$TRACE"
  [[ "$FAILURE" != migration ]] || { write_result FAILED migration; return 1; }
}
git() { [[ " $* " != *" checkout "* ]] || printf 'checkout\n' >>"$TRACE"; }
sleep() { :; }
systemctl() {
  printf 'systemctl:%s\n' "$1" >>"$TRACE"
  if [[ "$1" == start ]]; then
    starts=$((starts+1))
    [[ "$FAILURE" != both-starts && ( "$FAILURE" != startup || "$starts" -gt 1 ) ]]
  fi
}
'''
    result = subprocess.run(["bash", "-c", harness + function + '\napply_update "$requested_revision" || true\n[[ "$held" == true ]]\n'],
        env={"PATH":"/usr/bin:/bin", "TRACE":str(trace), "FAILURE":failure, "backup":str(backup),
             "control_root":str(tmp_path)}, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    lines = trace.read_text().splitlines()
    assert [line for line in lines if line.startswith("state:")][-1] == f"state:{expected}"
    if failure in {"unknown-work", "cancel", "resources"}:
        assert "backup" not in lines and "migration" not in lines
    else:
        assert [line for line in lines if line.startswith("context:")] == [
            f"context:{'a'*32}:{'c'*40}:{'b'*40}:{'d'*32}"
        ]
    if failure in {"backup", "build", "after-backup"}:
        assert "migration" not in lines and "systemctl:stop" not in lines
    if failure == "none":
        assert lines.index("backup") < lines.index("build") < lines.index("migration") < lines.index("systemctl:stop")


@pytest.mark.parametrize("protocol,allowed", [(1, True), (0, False), (None, False), ("1", False)])
def test_persistent_startup_preflight_contains_incompatible_rollback(tmp_path, protocol, allowed):
    import json
    marker, manifest = tmp_path / "protocol-required", tmp_path / "manifest.json"
    marker.write_text("1\n")
    manifest.write_text(json.dumps({"contracts":{"maintenance_protocol":protocol}}))
    # Only paths change in this isolated harness; actual validation is unchanged.
    source = (ROOT / "scripts/maintenance-preflight.sh").read_text().replace(
        "marker=/var/lib/raijin-data-migration/update-control/maintenance-protocol-required", f"marker={marker}"
    ).replace("manifest=/opt/raijin-data-migration/release/release-manifest.json", f"manifest={manifest}")
    result = subprocess.run(["bash", "-c", source], capture_output=True, text=True)
    assert (result.returncode == 0) == allowed


def test_bootstrap_and_new_or_unknown_baselines_start_held():
    startup = (ROOT / "scripts/start-runtime.sh").read_text()
    bootstrap = (ROOT / "scripts/bootstrap.sh").read_text()
    assert '[[ ! "$previous_schema" =~ ^[0-9]+$ ]] || (( previous_schema < 19 ))' in startup
    assert startup.index("maintenance-control.py enter --confirm") < startup.index("podman run -d --name raijin-app")
    assert "ExecStartPre=/usr/local/sbin/raijin-maintenance-preflight" in bootstrap
