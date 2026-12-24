#!/usr/bin/env bash
# Apply a constrained source update requested by an authenticated ADMIN.
#
# This script is installed root-owned and executed by systemd. The web
# container can write only a small request document; it cannot select a Git
# remote, execute shell, access the deploy key, Podman or systemd directly.
set -euo pipefail

install_root=/opt/raijin-data-migration/release
control_root=/var/lib/raijin-data-migration/update-control
request="$control_root/request.json"
result="$control_root/result.json"
config=/etc/raijin-data-migration/update.env
service=raijin-data-migration.service
backup=/usr/local/sbin/raijin-backup-postgres
request_maintenance_id=""

mkdir -p "$control_root"
chmod 0750 "$control_root"

[[ -r "$config" ]] || exit 0
# shellcheck disable=SC1090
source "$config"
update_enabled="${RAIJIN_UPDATE_ENABLED:-false}"
remote="${RAIJIN_UPDATE_REMOTE:-origin}"
ref="${RAIJIN_UPDATE_REF:-refs/remotes/origin/main}"
selective_web_only="${RAIJIN_UPDATE_SELECTIVE_WEB_ONLY:-false}"
selective_controller="${RAIJIN_UPDATE_SELECTIVE_CONTROLLER:-false}"
selective_restore="${RAIJIN_UPDATE_SELECTIVE_RESTORE:-false}"
selective_discovery="${RAIJIN_UPDATE_SELECTIVE_DISCOVERY:-false}"
selective_audit="${RAIJIN_UPDATE_SELECTIVE_AUDIT:-false}"
selective_transfer="${RAIJIN_UPDATE_SELECTIVE_TRANSFER:-false}"
image_retention_enabled="${RAIJIN_IMAGE_RETENTION_ENABLED:-true}"
image_retention_previous="${RAIJIN_IMAGE_RETENTION_KEEP_PREVIOUS:-2}"

valid_remote='^[A-Za-z0-9_.-]+$'
[[ "$update_enabled" == true && "$remote" =~ $valid_remote ]] || exit 0
source "$install_root/scripts/runtime-resource-limits.sh"

update_impact() {
  local current="$1" available="$2"
  [[ "$current" =~ ^[0-9a-f]{40}$ && "$available" =~ ^[0-9a-f]{40}$ ]] || {
    printf '%s\n' '{}'; return 0;
  }
  python3 - "$install_root" "$current" "$available" "$selective_web_only" "$selective_controller" "$selective_restore" "$selective_discovery" "$selective_audit" "$selective_transfer" <<'PY'
import json
import subprocess
import sys

root, current, available, selective_web_only, selective_controller, selective_restore, selective_discovery, selective_audit, selective_transfer = sys.argv[1:]
try:
    all_paths = subprocess.check_output(
        ["git", "-C", root, "diff", "--name-only", "--diff-filter=ACDMRTUXB", current, available],
        text=True, stderr=subprocess.DEVNULL,
    ).splitlines()
except Exception:
    all_paths = []

# Classification is a security decision, so it always examines the complete
# diff. Only the administrative evidence sent to the web console is capped.
paths = all_paths[:100]
try:
    commit_rows = subprocess.check_output(
        ["git", "-C", root, "log", "--format=%H%x1f%s", current + ".." + available],
        text=True, stderr=subprocess.DEVNULL,
    ).splitlines()
except Exception:
    commit_rows = []
commit_count = len(commit_rows)
commits = []
for row in commit_rows[:100]:
    revision, separator, subject = row.partition("\x1f")
    if revision and separator:
        commits.append({"revision": revision, "subject": subject})
web_ui = lambda path: path.startswith(("app/static/", "images/"))
controller = lambda path: path == "app/controller_worker.py"
restore = lambda path: path == "app/restore_execution.py"
discovery = lambda path: path == "app/discovery_execution.py"
audit = lambda path: path == "app/audit_execution.py"
transfer = lambda path: path == "app/transfer_execution.py"
validation = lambda path: path.startswith("tests/")
docs = lambda path: path.startswith("docs/") or (path.startswith("operacional/plan/") and path.endswith(".md")) or path in {"README.md", "LICENSE"}
host = lambda path: path.startswith(("scripts/", "docker/", "terraform/")) or path in {"Dockerfile", "docker-compose.yml", "requirements.txt", "requirements-dev.txt"}
worker = lambda path: path in {"app/real_worker.py", "app/cloud_backends.py", "app/aws_restore_semantics.py", "app/statistics_worker.py", "app/console_read_worker.py", "app/console_executive_readiness.py", "app/database_activity.py"}
database = lambda path: path.startswith("app/") and any(token in path for token in ("migration", "schema", "main.py"))

# Test files provide release evidence but are not copied into the runtime
# image. They must not turn an otherwise static-only rollout into a platform
# restart. Every other path remains part of the runtime classification.
runtime_paths = [path for path in all_paths if not validation(path)]
components = []
if any(web_ui(path) for path in runtime_paths): components.append("WEB_UI")
if any(controller(path) for path in runtime_paths): components.append("CONTROLLER")
if any(restore(path) for path in runtime_paths): components.append("RESTORE_WORKER")
if any(discovery(path) for path in runtime_paths): components.append("DISCOVERY_WORKER")
if any(audit(path) for path in runtime_paths): components.append("AUDIT_WORKER")
if any(transfer(path) for path in runtime_paths): components.append("TRANSFER_WORKER")
if any(worker(path) for path in runtime_paths): components.append("WORKERS")
if any(database(path) for path in runtime_paths): components.append("DATABASE_OR_API")
if any(host(path) for path in runtime_paths): components.append("HOST_RUNTIME")
if not components and runtime_paths: components.append("DOCUMENTATION")

manifest = {}
try:
    manifest = json.loads(subprocess.check_output(
        ["git", "-C", root, "show", f"{available}:release-manifest.json"],
        text=True, stderr=subprocess.DEVNULL,
    ))
except Exception:
    manifest = {}
database_migration = manifest.get("database_migration", {}) if isinstance(manifest, dict) else {}
required_database_revision = (
    database_migration.get("required_revision") if isinstance(database_migration, dict)
    and database_migration.get("mode") == "EXPAND_ONLY"
    and isinstance(database_migration.get("required_revision"), int) else None
)

web_rollout = manifest.get("selective_rollout", {}).get("web_ui", {}) if isinstance(manifest, dict) else {}
controller_rollout = manifest.get("selective_rollout", {}).get("controller", {}) if isinstance(manifest, dict) else {}
restore_rollout = manifest.get("selective_rollout", {}).get("restore_worker", {}) if isinstance(manifest, dict) else {}
discovery_rollout = manifest.get("selective_rollout", {}).get("discovery_worker", {}) if isinstance(manifest, dict) else {}
audit_rollout = manifest.get("selective_rollout", {}).get("audit_worker", {}) if isinstance(manifest, dict) else {}
transfer_rollout = manifest.get("selective_rollout", {}).get("transfer_worker", {}) if isinstance(manifest, dict) else {}
manifest_authorizes_web = (
    isinstance(manifest, dict)
    and manifest.get("manifest_version") == 1
    and isinstance(web_rollout, dict)
    and web_rollout.get("enabled") is True
    and web_rollout.get("contract_version") == 1
    and web_rollout.get("allowed_path_prefixes") == ["app/static/", "images/"]
    and web_rollout.get("validation_path_prefixes") == ["tests/"]
)
manifest_authorizes_controller = (
    isinstance(manifest, dict)
    and manifest.get("manifest_version") == 1
    and isinstance(controller_rollout, dict)
    and controller_rollout.get("enabled") is True
    and controller_rollout.get("contract_version") == 1
    and controller_rollout.get("allowed_paths") == ["app/controller_worker.py"]
    and controller_rollout.get("validation_path_prefixes") == ["tests/"]
)
def authorized_worker_rollout(value, path):
    return (
        isinstance(manifest, dict)
        and manifest.get("manifest_version") == 1
        and isinstance(value, dict)
        and value.get("enabled") is True
        and value.get("contract_version") == 1
        and value.get("allowed_paths") == [path]
        and value.get("validation_path_prefixes") == ["tests/"]
    )
manifest_authorizes_restore = authorized_worker_rollout(restore_rollout, "app/restore_execution.py")
manifest_authorizes_discovery = authorized_worker_rollout(discovery_rollout, "app/discovery_execution.py")
manifest_authorizes_audit = authorized_worker_rollout(audit_rollout, "app/audit_execution.py")
manifest_authorizes_transfer = authorized_worker_rollout(transfer_rollout, "app/transfer_execution.py")
web_only_candidate = (
    bool(runtime_paths)
    and all(web_ui(path) for path in runtime_paths)
    and all(web_ui(path) or validation(path) for path in all_paths)
)
web_rollout_enabled = selective_web_only.lower() == "true"
controller_only_candidate = (
    bool(runtime_paths)
    and all(controller(path) for path in runtime_paths)
    and all(controller(path) or validation(path) for path in all_paths)
)
controller_rollout_enabled = selective_controller.lower() == "true"
def isolated_candidate(predicate):
    return bool(runtime_paths) and all(predicate(path) for path in runtime_paths) and all(predicate(path) or validation(path) for path in all_paths)
restore_only_candidate = isolated_candidate(lambda path: path == "app/restore_execution.py")
discovery_only_candidate = isolated_candidate(lambda path: path == "app/discovery_execution.py")
audit_only_candidate = isolated_candidate(lambda path: path == "app/audit_execution.py")
transfer_only_candidate = isolated_candidate(lambda path: path == "app/transfer_execution.py")
restore_rollout_enabled = selective_restore.lower() == "true"
discovery_rollout_enabled = selective_discovery.lower() == "true"
audit_rollout_enabled = selective_audit.lower() == "true"
transfer_rollout_enabled = selective_transfer.lower() == "true"

if web_only_candidate:
    classification, transfer_impact = "WEB_UI_ONLY", "NONE"
elif controller_only_candidate:
    classification, transfer_impact = "CONTROLLER_ONLY", "NONE"
elif restore_only_candidate:
    classification, transfer_impact = "RESTORE_WORKER_ONLY", "NONE"
elif discovery_only_candidate:
    classification, transfer_impact = "DISCOVERY_WORKER_ONLY", "NONE"
elif audit_only_candidate:
    classification, transfer_impact = "AUDIT_WORKER_ONLY", "NONE"
elif transfer_only_candidate:
    classification, transfer_impact = "TRANSFER_WORKER_ONLY", "CHECKPOINTED_RESTART"
elif all_paths and all(docs(path) or validation(path) for path in all_paths):
    classification, transfer_impact = "DOCUMENTATION_ONLY", "NONE"
else:
    classification, transfer_impact = "FULL_PLATFORM", "CONTROLLED_PAUSE"

print(json.dumps({
    "classification": classification,
    "components": components,
    "transfer_impact": transfer_impact,
    "installation_strategy": "WEB_ONLY_ROLLING" if web_only_candidate and manifest_authorizes_web and web_rollout_enabled else "CONTROLLER_ONLY_ROLLING" if controller_only_candidate and manifest_authorizes_controller and controller_rollout_enabled else "RESTORE_WORKER_ROLLING" if restore_only_candidate and manifest_authorizes_restore and restore_rollout_enabled else "DISCOVERY_WORKER_ROLLING" if discovery_only_candidate and manifest_authorizes_discovery and discovery_rollout_enabled else "AUDIT_WORKER_ROLLING" if audit_only_candidate and manifest_authorizes_audit and audit_rollout_enabled else "TRANSFER_WORKER_ROLLING" if transfer_only_candidate and manifest_authorizes_transfer and transfer_rollout_enabled else "FULL_CONTROLLED_RESTART",
    "rollout_eligible": bool((web_only_candidate and manifest_authorizes_web and web_rollout_enabled) or (controller_only_candidate and manifest_authorizes_controller and controller_rollout_enabled) or (restore_only_candidate and manifest_authorizes_restore and restore_rollout_enabled) or (discovery_only_candidate and manifest_authorizes_discovery and discovery_rollout_enabled) or (audit_only_candidate and manifest_authorizes_audit and audit_rollout_enabled) or (transfer_only_candidate and manifest_authorizes_transfer and transfer_rollout_enabled)),
    "rollout_eligibility_reason": (
        "manifest_authorized" if web_only_candidate and manifest_authorizes_web and web_rollout_enabled
        else "manifest_authorized" if controller_only_candidate and manifest_authorizes_controller and controller_rollout_enabled
        else "host_policy_disabled" if web_only_candidate and manifest_authorizes_web
        else "host_policy_disabled" if controller_only_candidate and manifest_authorizes_controller
        else "manifest_not_authorized" if web_only_candidate
        else "manifest_not_authorized" if controller_only_candidate
        else "manifest_authorized" if restore_only_candidate and manifest_authorizes_restore and restore_rollout_enabled
        else "manifest_authorized" if discovery_only_candidate and manifest_authorizes_discovery and discovery_rollout_enabled
        else "manifest_authorized" if audit_only_candidate and manifest_authorizes_audit and audit_rollout_enabled
        else "manifest_authorized" if transfer_only_candidate and manifest_authorizes_transfer and transfer_rollout_enabled
        else "host_policy_disabled" if restore_only_candidate and manifest_authorizes_restore
        else "host_policy_disabled" if discovery_only_candidate and manifest_authorizes_discovery
        else "host_policy_disabled" if audit_only_candidate and manifest_authorizes_audit
        else "host_policy_disabled" if transfer_only_candidate and manifest_authorizes_transfer
        else "manifest_not_authorized" if restore_only_candidate or discovery_only_candidate or audit_only_candidate or transfer_only_candidate
        else "not_web_ui_only"
    ),
    "changed_files": paths,
    "commits": commits,
    "commit_count": commit_count,
    "commits_truncated": commit_count > len(commits),
    "required_database_schema_revision": required_database_revision,
}, separators=(",", ":")))
PY
}

write_result() {
  local state="$1" message="$2" current="${3:-}" available="${4:-}" previous="${5:-}"
  local progress="${6:-0}" detail_code="${7:-}" database_revision
  database_revision="$(podman exec raijin-postgres psql -U migration -d migration -Atc 'SELECT coalesce(max(version), 0) FROM raijin_schema_revisions' 2>/dev/null || true)"
  [[ "$database_revision" =~ ^[0-9]+$ ]] || database_revision=""
  local impact
  # After checkout, current and available are identical. Keep the actual
  # installed range so the completed update can still explain its changes.
  local impact_base="$current"
  if [[ "$state" == SUCCEEDED && "$previous" =~ ^[0-9a-f]{40}$ ]]; then
    impact_base="$previous"
  fi
  impact="$(update_impact "$impact_base" "$available")" || impact='{}'
  python3 - "$state" "$message" "$current" "$available" "$previous" "$progress" "$impact" "$database_revision" "${request_id:-}" "${request_maintenance_id:-}" "$detail_code" "$result" "${install_root:-}" "${backup_outcome:-}" >"$result.tmp" <<'PY'
import datetime
import json
import os
import re
import subprocess
import sys
import tempfile
try:
    impact = json.loads(sys.argv[7])
except (json.JSONDecodeError, IndexError):
    impact = {}
now = datetime.datetime.now(datetime.timezone.utc).isoformat()
request_id = sys.argv[9] if len(sys.argv[9]) == 32 else None
steps = {}
details = {}
detail_codes = {'VALIDATE_FETCH','VALIDATE_REFERENCE','VALIDATE_ANCESTRY','VALIDATE_AUTHORIZATION',
                'CHECKOUT','BUILD_IMAGE','FINAL_CHECK','FINAL_CHECK_PRE','DATABASE_MIGRATION','FINAL_CHECK_POST'}
previous = {}
try:
    with open(sys.argv[12], encoding='utf-8') as previous_file:
        previous = json.load(previous_file)
    if request_id and previous.get('request_id') == request_id and isinstance(previous.get('step_times'), dict):
        steps = {str(i): previous['step_times'][str(i)] for i in range(5)
                 if isinstance(previous['step_times'].get(str(i)), dict)}
    if request_id and previous.get('request_id') == request_id and isinstance(previous.get('detail_times'), dict):
        details = {key: value for key, value in previous['detail_times'].items()
                   if key in detail_codes and isinstance(value, dict)}
except (OSError, ValueError, AttributeError):
    pass
phase = {'VALIDATING': 0, 'DRAINING': 1, 'BACKING_UP': 2, 'DEPLOYING': 3,
         'RESTARTING': 4, 'VERIFYING': 4}.get(sys.argv[1])
terminal = sys.argv[1] in {'SUCCEEDED', 'FAILED', 'ROLLED_BACK', 'REJECTED', 'CANCELLED'}
detail = sys.argv[11] if len(sys.argv) > 11 and sys.argv[11] in detail_codes else None
for key, item in details.items():
    if item.get('started_at') and not item.get('finished_at') and key != detail:
        item['finished_at'] = now
        item['outcome'] = 'INTERRUPTED' if sys.argv[1] in {'FAILED','REJECTED','ROLLED_BACK','CANCELLED'} else 'SUCCEEDED'
if detail:
    details.setdefault(detail, {'started_at': now, 'finished_at': None, 'outcome': 'RUNNING'})
if request_id and (phase is not None or terminal):
    for key, item in steps.items():
        if 'started_at' in item and not item.get('finished_at') and (terminal or int(key) != phase):
            item['finished_at'] = now
    if phase is not None:
        steps.setdefault(str(phase), {'started_at': now, 'finished_at': None})
record = {
    "state": sys.argv[1], "message": sys.argv[2],
    "current_revision": sys.argv[3] or None,
    "available_revision": sys.argv[4] or None,
    "previous_revision": sys.argv[5] or None,
    "progress": max(0, min(100, int(sys.argv[6] or 0))),
    "impact": impact,
    "database_schema_revision": int(sys.argv[8]) if len(sys.argv) > 8 and sys.argv[8].isdigit() else None,
    "request_id": request_id,
    "maintenance_id": sys.argv[10] if len(sys.argv) > 10 and len(sys.argv[10]) == 32 else None,
    "detail_code": sys.argv[11] if len(sys.argv) > 11 and sys.argv[11] in detail_codes | {'RESTART','VALIDATE','VALIDATE_COMPONENT'} else None,
    "detail_times": details,
    "step_times": steps,
    "backup_outcome": sys.argv[14] if sys.argv[1] == 'CANCELLED' else None,
    "updated_at": now,
}
# Enrich only after checkout, outside the impact/strategy calculation and
# its command-line size limits. Missing legacy metadata is never fatal.
notes = {}
if record['state'] == 'SUCCEEDED' and sys.argv[13]:
    try:
        import runpy
        reader = runpy.run_path(os.path.join(sys.argv[13], 'scripts', 'release_notes.py'))
        notes = reader['notes'](sys.argv[13], record['previous_revision'], record['current_revision'])
        for item in impact.get('commits', []):
            item.update(notes.get(item['revision'], {}))
    except Exception:
        pass  # The installed subjects and legacy catalogue are still available.
print(json.dumps(record, separators=(",", ":")))

# Keep the installed range independent of subsequent checks. Also capture
# the last success written by a pre-history launcher on its first replacement.
applied = record if record['state'] == 'SUCCEEDED' else previous
if isinstance(applied, dict) and applied.get('state') == 'SUCCEEDED':
    try:
        base, target = applied['previous_revision'], applied['current_revision']
        if (re.fullmatch('[0-9a-f]{40}', base) and re.fullmatch('[0-9a-f]{40}', target)
                and base != target and applied.get('available_revision') == target):
            info = applied['impact']
            path = os.path.join(os.path.dirname(sys.argv[12]), 'last-success.json')
            if applied is previous and os.path.exists(path):
                sys.exit(0)
            if applied is record and info.get('commits_truncated') and sys.argv[13]:
                lines = subprocess.check_output(
                    ['git', '-C', sys.argv[13], 'log', '--format=%H%x1f%s', base+'..'+target],
                    text=True, stderr=subprocess.DEVNULL).splitlines()
                if len(lines) == info.get('commit_count'):
                    info = dict(info, commits=[dict(revision=row[:40], subject=row[41:553], **notes.get(row[:40], {}))
                                               for row in lines], commits_truncated=False)
            with tempfile.NamedTemporaryFile(mode='w', dir=os.path.dirname(path), delete=False) as archive:
                json.dump(dict(current_revision=target, previous_revision=base, impact=info,
                               state='SUCCEEDED'), archive)
                os.fchmod(archive.fileno(), 0o640)
            os.replace(archive.name, path)
    except (OSError, ValueError, KeyError, TypeError, AttributeError, subprocess.SubprocessError):
        pass  # Display-only history must never fail an update.
PY
  chmod 0640 "$result.tmp"
  mv "$result.tmp" "$result"
  # Terminal update status never releases processing. If the API is down,
  # the persisted barrier remains active and the host result explains why.
  if [[ -n "$request_maintenance_id" ]]; then
    case "$state" in
      SUCCEEDED|CANCELLED) maintenance_command complete >/dev/null 2>&1 || true ;;
      FAILED|ROLLED_BACK|REJECTED) maintenance_command failed >/dev/null 2>&1 || true ;;
    esac
  fi
  if [[ "$state" == SUCCEEDED ]]; then
    image_retention success "$available"
  fi
}

# Optional display-only marker: never query PostgreSQL or recompute the Git
# impact while a build is progressing, and never make update success depend
# on being able to publish this advisory detail.
write_detail() {
  python3 - "$result" "${request_id:-}" "$1" <<'PY' || true
import datetime, json, os, sys, tempfile
path, request, detail = sys.argv[1:]
allowed = {'VALIDATING': {'VALIDATE_FETCH','VALIDATE_REFERENCE','VALIDATE_ANCESTRY','VALIDATE_AUTHORIZATION'},
           'DEPLOYING': {'BUILD_IMAGE','FINAL_CHECK','FINAL_CHECK_PRE','FINAL_CHECK_POST'}}
if detail not in set().union(*allowed.values()):
    raise SystemExit(1)
with open(path, encoding='utf-8') as source:
    data = json.load(source)
if data.get('request_id') != request or detail not in allowed.get(data.get('state'), set()):
    raise SystemExit(1)
now = datetime.datetime.now(datetime.timezone.utc).isoformat()
details = data.get('detail_times') if isinstance(data.get('detail_times'), dict) else {}
previous = data.get('detail_code')
entry = details.get(previous)
if isinstance(entry, dict) and entry.get('started_at') and not entry.get('finished_at') and previous != detail:
    entry.update(finished_at=now, outcome='SUCCEEDED')
details.setdefault(detail, {'started_at': now, 'finished_at': None, 'outcome': 'RUNNING'})
data['detail_times'] = details
data['detail_code'] = detail
data['updated_at'] = now
fd, temporary = tempfile.mkstemp(prefix='.detail-', dir=os.path.dirname(path))
try:
    with os.fdopen(fd, 'w', encoding='utf-8') as target:
        os.fchmod(target.fileno(), 0o640)
        json.dump(data, target, separators=(',', ':'))
    os.replace(temporary, path)
finally:
    if os.path.exists(temporary): os.unlink(temporary)
PY
}

revision() { git -C "$install_root" rev-parse --verify "$1^{commit}"; }

check_update() {
  local emit_result="${1:-true}" current available
  current="$(revision HEAD)"
  [[ "$emit_result" == false ]] && write_detail VALIDATE_FETCH
  if ! git -C "$install_root" fetch --quiet --tags "$remote"; then
    write_result FAILED "Could not fetch the configured Git remote." "$current" "${requested_revision:-}"
    return 1
  fi
  [[ "$emit_result" == false ]] && write_detail VALIDATE_REFERENCE
  if ! available="$(revision "$ref")"; then
    write_result FAILED "Configured update reference is unavailable." "$current" "${requested_revision:-}"
    return 1
  fi
  [[ "$emit_result" == false ]] && write_detail VALIDATE_ANCESTRY
  if ! git -C "$install_root" merge-base --is-ancestor "$current" "$available"; then
    write_result FAILED "Configured update is not a fast-forward descendant of the installed revision." "$current" "${requested_revision:-$available}"
    return 1
  fi
  if [[ "$current" == "$available" ]]; then
    [[ "$emit_result" == true ]] && write_result CURRENT "The installed revision is current." "$current" "$available" "" 100
  else
    [[ "$emit_result" == true ]] && write_result AVAILABLE "An approved source revision is available." "$current" "$available" "" 100
  fi
  printf '%s\n' "$available"
}

runtime_drain_status() {
  # Keep the update gate and its explanation derived from the same durable
  # queues.  A generic “not drained” response forces the operator to guess
  # whether to wait for discovery, transfers, or restores.
  local rows transfer_count transfer_sources discovery_count discovery_sources other_task_count wave_count
  rows="$(podman exec raijin-postgres psql -U migration -d migration -At -F $'\t' -c "
    with transfer_work as (
      select q.source_id from transfer_queue_items q
       where q.state in ('AVAILABLE','READY','LEASED','MULTIPART_RESUME','RETRY_WAIT')
      union all
      select w.source_id from tasks t join waves w on w.id = t.wave_id
       where t.state in ('READY','RUNNING') and t.kind = 'TRANSFER_CONTINUOUS'
    )
    select count(*), coalesce(string_agg(distinct s.name, ', '), '')
      from transfer_work work join sources s on s.id = work.source_id;
    select count(*), coalesce(string_agg(distinct s.name, ', '), '')
      from discovery_jobs d join sources s on s.id = d.source_id
     where d.state in ('READY','RUNNING');
    select count(*) from tasks
     where state in ('READY','RUNNING') and kind <> 'TRANSFER_CONTINUOUS';
    select count(*) from waves
     where status in ('RESTORE_REQUESTED','RESTORE_REQUEST_ACCEPTED','RESTORING','RESTORE_DRAINING','TRANSFERRING','TRANSFER_DRAINING');
  " 2>/dev/null || true)"
  IFS=$'\t' read -r transfer_count transfer_sources <<<"$(sed -n '1p' <<<"$rows")"
  IFS=$'\t' read -r discovery_count discovery_sources <<<"$(sed -n '2p' <<<"$rows")"
  other_task_count="$(sed -n '3p' <<<"$rows")"
  wave_count="$(sed -n '4p' <<<"$rows")"
  if [[ ! "$transfer_count" =~ ^[0-9]+$ || ! "$discovery_count" =~ ^[0-9]+$ || ! "$other_task_count" =~ ^[0-9]+$ || ! "$wave_count" =~ ^[0-9]+$ ]]; then
    RUNTIME_DRAIN_DETAIL="não foi possível consultar as filas duráveis da plataforma"
    return 1
  fi
  local detail=()
  (( transfer_count > 0 )) && detail+=("fila de transferências: ${transfer_count} unidade(s) de trabalho ativa(s)${transfer_sources:+ [${transfer_sources}]}")
  (( discovery_count > 0 )) && detail+=("fila de discovery: ${discovery_count} job(s) ativo(s)${discovery_sources:+ [${discovery_sources}]}")
  (( other_task_count > 0 )) && detail+=("tarefas de restore/controle: ${other_task_count}")
  (( wave_count > 0 )) && detail+=("waves em restore/transferência: ${wave_count}")
  local item separator=""
  RUNTIME_DRAIN_DETAIL=""
  for item in "${detail[@]}"; do
    RUNTIME_DRAIN_DETAIL+="${separator}${item}"
    separator="; "
  done
  [[ "$transfer_count" == 0 && "$discovery_count" == 0 && "$other_task_count" == 0 && "$wave_count" == 0 ]]
}

runtime_is_drained() {
  if [[ -n "$request_maintenance_id" ]]; then
    runtime_is_quiescent_for_update
    return $?
  fi
  runtime_drain_status
}

maintenance_command() {
  local action="$1"
  timeout --signal=TERM --kill-after=5 15 podman exec raijin-app env PYTHONPATH=/app python3 scripts/maintenance-control.py \
    "$action" --execution-id "$request_maintenance_id" --revision "$requested_revision"
}

update_cancel_requested() {
  [[ -n "$request_maintenance_id" && -s "$control_root/cancel.json" ]] || return 1
  python3 - "$control_root/cancel.json" "$request_id" <<'PY'
import json
import sys
try:
    data = json.load(open(sys.argv[1], encoding="utf-8"))
    raise SystemExit(0 if data.get("request_id") == sys.argv[2] else 1)
except (OSError, ValueError, AttributeError):
    raise SystemExit(1)
PY
}

cancel_update_at_safe_boundary() {
  update_cancel_requested || return 1
  write_result CANCELLED "Update cancelled before database migration or restart. Maintenance remains active." "$(revision HEAD)" "$requested_revision"
  return 0
}

wait_for_maintenance() {
  local timeout="${RAIJIN_UPDATE_DRAIN_TIMEOUT_SECONDS:-900}" started="$SECONDS"
  [[ "$timeout" =~ ^[0-9]+$ ]] && (( timeout >= 5 && timeout <= 86400 )) || timeout=900
  while ! runtime_is_quiescent_for_update; do
    if update_cancel_requested; then
      RUNTIME_DRAIN_DETAIL="Cancelamento solicitado pelo administrador"
      return 1
    fi
    if (( SECONDS - started >= timeout )); then
      return 1
    fi
    sleep 5
  done
  update_cancel_requested && return 1
  maintenance_command updating >/dev/null
}

runtime_is_quiescent_for_update() {
  if [[ -n "$request_maintenance_id" ]]; then
    RUNTIME_DRAIN_DETAIL="$(maintenance_command check 2>&1)" && return 0
    return 1
  fi
  # A requested global drain stops new transfer admissions. Queued work and
  # TRANSFER_DRAINING waves remain durable for resumption, so neither implies
  # an in-flight operation. Require every executor to be idle before restart.
  local quiescent
  quiescent="$(podman exec raijin-postgres psql -U migration -d migration -Atc "
    select coalesce((select continuous_transfer_drain_requested
                       from runtime_settings where id = 1), false)
       and not exists (select 1 from transfer_queue_items where state = 'LEASED')
       and not exists (select 1 from tasks where state in ('READY','RUNNING'))
       and not exists (select 1 from discovery_jobs where state in ('READY','RUNNING'))
       and not exists (select 1 from waves where status in
         ('RESTORE_REQUESTED','RESTORE_REQUEST_ACCEPTED','RESTORING',
          'RESTORE_DRAINING','TRANSFERRING'));
  " 2>/dev/null || true)"
  [[ "$quiescent" == t ]]
}

update_strategy() {
  local current="$1" available="$2"
  update_impact "$current" "$available" | python3 -c '
import json, sys
try:
    print(json.load(sys.stdin).get("installation_strategy", "FULL_CONTROLLED_RESTART"))
except Exception:
    print("FULL_CONTROLLED_RESTART")
'
}

release_image_for_revision() {
  local revision="$1"
  printf 'localhost/raijin-data-migration:%s\n' "$revision"
}

image_retention() {
  local action="$1" revision="$2" strategy="${3:-FULL_CONTROLLED_RESTART}"
  [[ "$image_retention_enabled" == true ]] || return 0
  # Host-private state is outside all container mounts. fd9 carries the
  # updater lock into this bounded child; cleanup failure cannot roll back a
  # healthy installation or release maintenance.
  if ! timeout --signal=TERM --kill-after=5 60 python3 /usr/local/sbin/raijin-image-retention \
      "$action" --revision "$revision" --request-id "${request_id:-}" \
      --strategy "$strategy" --keep-previous "$image_retention_previous"; then
    echo 'WARNING: runtime image retention skipped/incomplete; installation state is unchanged.' >&2
  fi
  return 0
}

host_resources_ready() {
  # No API/DB/cloud dependency: a saturated API must not be able to attest
  # that the host is safe. Unknown/low resources stop before backup/build.
  timeout --signal=TERM --kill-after=5 10 env PYTHONPATH="$install_root" \
    python3 -m app.host_resources check >/dev/null
}

build_release_image() {
  local revision="$1" version image
  local build_timeout="${RAIJIN_UPDATE_BUILD_TIMEOUT_SECONDS:-1800}"
  [[ "$build_timeout" =~ ^[0-9]+$ ]] && (( build_timeout >= 30 && build_timeout <= 7200 )) || return 1
  host_resources_ready || return 1
  raijin_resource_limits build true || return 1
  version="$(tr -d '[:space:]' <"$install_root/VERSION")"
  [[ -n "$version" ]] || return 1
  image="$(release_image_for_revision "$revision")"
  timeout --signal=TERM --kill-after=30 "$build_timeout" podman build --no-cache "${raijin_resource_arguments[@]}" \
    --label io.raijin.image-retention=1 --label "io.raijin.revision=$revision" \
    --build-arg "RAIJIN_SERVICE_VERSION=$version" \
    --build-arg "RAIJIN_BUILD_REVISION=$revision" \
    -t "$image" "$install_root"
}

required_database_revision() {
  local revision="$1"
  git -C "$install_root" show "$revision:release-manifest.json" 2>/dev/null | python3 -c '
import json, sys
try:
    data = json.load(sys.stdin)
    value = data.get("database_migration", {})
    required = value.get("required_revision")
    contract = data.get("contracts", {}).get("database_schema")
    mode = value.get("mode")
    if isinstance(required, int) and required >= 1 and required == contract and mode == "EXPAND_ONLY":
        print(required)
except Exception:
    pass
'
}

apply_database_migration() {
  local revision="$1" required current
  required="$(required_database_revision "$revision")"
  [[ "$required" =~ ^[0-9]+$ ]] || {
    write_result FAILED "Approved release has no valid expand-only database migration declaration." "$(revision HEAD)" "$revision"
    return 1
  }
  current="$(podman exec raijin-postgres psql -U migration -d migration -Atc 'SELECT coalesce(max(version), 0) FROM raijin_schema_revisions' 2>/dev/null || true)"
  if [[ "$current" =~ ^[0-9]+$ && "$current" -gt "$required" ]]; then
    write_result FAILED "Database schema is newer than the approved release requires." "$(revision HEAD)" "$revision"
    return 1
  fi
  write_result DEPLOYING "Applying approved expand-only database migrations." "$(revision HEAD)" "$revision" "" 60 DATABASE_MIGRATION
  raijin_resource_limits web || return 1
  podman run --rm --network raijin-data-migration \
    "${raijin_resource_arguments[@]}" \
    -e DATABASE_URL=postgresql+psycopg://migration@postgres:5432/migration \
    -e POSTGRES_PASSWORD_FILE=/run/secrets/postgres_password \
    -v /etc/raijin-data-migration/secrets/postgres_password:/run/secrets/postgres_password:ro,z \
    "$(release_image_for_revision "$revision")" env PYTHONPATH=/app python3 scripts/migrate-production.py
  current="$(podman exec raijin-postgres psql -U migration -d migration -Atc 'SELECT coalesce(max(version), 0) FROM raijin_schema_revisions' 2>/dev/null || true)"
  [[ "$current" =~ ^[0-9]+$ && "$current" -ge "$required" ]] || {
    write_result FAILED "Database migration did not reach the revision declared by the approved release." "$(revision HEAD)" "$revision"
    return 1
  }
}

apply_web_only_update() {
  local current="$1" available="$2" previous_image candidate_image
  previous_image="$(podman inspect --format '{{.ImageName}}' raijin-app 2>/dev/null || true)"
  [[ -n "$previous_image" ]] || {
    write_result FAILED "Could not identify the running web container image." "$current" "$available" "$current"
    return 1
  }
  write_result DEPLOYING "Building and installing the approved web-only revision." "$current" "$available" "$current" 55 CHECKOUT
  if ! git -C "$install_root" checkout --detach --quiet "$available"; then
    write_result FAILED "Could not checkout the approved web-only revision." "$current" "$available" "$current"
    return 1
  fi
  write_detail BUILD_IMAGE
  if ! build_release_image "$available"; then
    git -C "$install_root" checkout --detach --quiet "$current" || true
    write_result FAILED "Could not build the approved web-only revision." "$current" "$available" "$current"
    return 1
  fi
  candidate_image="$(release_image_for_revision "$available")"
  write_result VERIFYING "Replacing only the web console and validating its local health check." "$available" "$available" "$current" 85 VALIDATE_COMPONENT
  if RAIJIN_IMAGE="$candidate_image" RAIJIN_RUNTIME_COMPONENT=web "$install_root/scripts/start-runtime.sh" REAL; then
    write_result SUCCEEDED "Web-only update completed; migration workers remained running." "$available" "$available" "$current" 100
    return 0
  fi
  git -C "$install_root" checkout --detach --quiet "$current" || true
  RAIJIN_IMAGE="$previous_image" RAIJIN_RUNTIME_COMPONENT=web "$install_root/scripts/start-runtime.sh" REAL || true
  write_result ROLLED_BACK "Web-only update failed health validation; the previous web revision was restored." "$current" "$available" "$current" 100
  return 1
}

apply_controller_only_update() {
  local current="$1" available="$2" previous_image candidate_image
  previous_image="$(podman inspect --format '{{.ImageName}}' raijin-raikou-shin 2>/dev/null || true)"
  [[ -n "$previous_image" ]] || {
    write_result FAILED "Could not identify the running controller image." "$current" "$available" "$current"
    return 1
  }
  write_result DEPLOYING "Draining the controller transaction and building the approved controller revision." "$current" "$available" "$current" 55 CHECKOUT
  if ! git -C "$install_root" checkout --detach --quiet "$available"; then
    write_result FAILED "Could not checkout the approved controller revision." "$current" "$available" "$current"
    return 1
  fi
  write_detail BUILD_IMAGE
  if ! build_release_image "$available"; then
    git -C "$install_root" checkout --detach --quiet "$current" || true
    write_result FAILED "Could not build the approved controller revision." "$current" "$available" "$current"
    return 1
  fi
  candidate_image="$(release_image_for_revision "$available")"
  write_result VERIFYING "Replacing only the controller and validating its heartbeat." "$available" "$available" "$current" 85 VALIDATE_COMPONENT
  if RAIJIN_IMAGE="$candidate_image" RAIJIN_RUNTIME_COMPONENT=controller "$install_root/scripts/start-runtime.sh" REAL; then
    write_result SUCCEEDED "Controller-only update completed; restore and transfer workers remained running." "$available" "$available" "$current" 100
    return 0
  fi
  git -C "$install_root" checkout --detach --quiet "$current" || true
  RAIJIN_IMAGE="$previous_image" RAIJIN_RUNTIME_COMPONENT=controller "$install_root/scripts/start-runtime.sh" REAL || true
  write_result ROLLED_BACK "Controller-only update failed heartbeat validation; the previous controller was restored." "$current" "$available" "$current" 100
  return 1
}

apply_isolated_worker_update() {
  local current="$1" available="$2" component="$3" container="$4" label="$5" previous_image candidate_image
  previous_image="$(podman inspect --format '{{.ImageName}}' "$container" 2>/dev/null || true)"
  [[ -n "$previous_image" ]] || {
    write_result FAILED "Could not identify the running ${label} container image." "$current" "$available" "$current"
    return 1
  }
  write_result DEPLOYING "Building the approved isolated ${label} revision." "$current" "$available" "$current" 55 CHECKOUT
  if ! git -C "$install_root" checkout --detach --quiet "$available"; then
    write_result FAILED "Could not checkout the approved ${label} revision." "$current" "$available" "$current"
    return 1
  fi
  write_detail BUILD_IMAGE
  if ! build_release_image "$available"; then
    git -C "$install_root" checkout --detach --quiet "$current" || true
    write_result FAILED "Could not build the approved ${label} revision." "$current" "$available" "$current"
    return 1
  fi
  candidate_image="$(release_image_for_revision "$available")"
  write_result VERIFYING "Replacing only the ${label} worker and validating its heartbeat." "$available" "$available" "$current" 85 VALIDATE_COMPONENT
  if RAIJIN_IMAGE="$candidate_image" RAIJIN_RUNTIME_COMPONENT="$component" "$install_root/scripts/start-runtime.sh" REAL; then
    write_result SUCCEEDED "${label} worker-only update completed; other workers remained running." "$available" "$available" "$current" 100
    return 0
  fi
  git -C "$install_root" checkout --detach --quiet "$current" || true
  RAIJIN_IMAGE="$previous_image" RAIJIN_RUNTIME_COMPONENT="$component" "$install_root/scripts/start-runtime.sh" REAL || true
  write_result ROLLED_BACK "${label} worker-only update failed heartbeat validation; the previous revision was restored." "$current" "$available" "$current" 100
  return 1
}

apply_update() {
  local requested="$1" current available previous strategy backup_status
  local backup_outcome=NOT_STARTED
  current="$(revision HEAD)"
  write_result VALIDATING "Validating the approved revision and drained queue." "$current" "$requested" "" 10
  if ! available="$(check_update false)"; then
    cancel_update_at_safe_boundary && return 0
    return 1
  fi
  cancel_update_at_safe_boundary && return 0
  # check_update prints only the SHA on stdout; its state is in result.json.
  available="${available##*$'\n'}"
  write_detail VALIDATE_AUTHORIZATION
  if [[ ! "$requested" =~ ^[0-9a-f]{40}$ || "$requested" != "$available" ]]; then
    write_result REJECTED "Requested revision is not the currently approved update." "$current" "$requested"
    return 0
  fi
  strategy="$(update_strategy "$current" "$available")"
  if [[ -n "$request_maintenance_id" ]]; then
    # The operator requested a global maintenance window, even if the diff
    # would otherwise qualify for a selective component rollout.
    strategy=FULL_CONTROLLED_RESTART
    write_result DRAINING "Manutenção ativada: aguardando checkpoints e confirmação de repouso dos executores; o backlog será preservado." "$current" "$available" "" 15
    if ! wait_for_maintenance; then
      cancel_update_at_safe_boundary && return 0
      write_result REJECTED "A manutenção permanece ativa. Não foi possível comprovar repouso no prazo: ${RUNTIME_DRAIN_DETAIL:-evidência indisponível}." "$current" "$available"
      return 0
    fi
  elif [[ "$strategy" == FULL_CONTROLLED_RESTART ]]; then
    write_result REJECTED "Esta atualização exige confirmação do modo de manutenção. Na primeira instalação do protocolo, use o procedimento CLI supervisionado." "$current" "$available"
    return 0
  fi
  if [[ "$strategy" != WEB_ONLY_ROLLING && "$strategy" != CONTROLLER_ONLY_ROLLING && "$strategy" != RESTORE_WORKER_ROLLING && "$strategy" != DISCOVERY_WORKER_ROLLING && "$strategy" != AUDIT_WORKER_ROLLING && "$strategy" != TRANSFER_WORKER_ROLLING ]] && ! runtime_is_quiescent_for_update && ! runtime_is_drained; then
    write_result REJECTED "Atualização rejeitada: a fila não está drenada — ${RUNTIME_DRAIN_DETAIL:-estado da fila indisponível}." "$current" "$available"
    return 0
  fi
  if [[ -n "$(git -C "$install_root" status --porcelain)" ]]; then
    write_result REJECTED "Installed release contains local source changes; automatic update is unsafe." "$current" "$available"
    return 0
  fi
  image_retention prepare "$available" "$strategy"
  # Even selective releases are updates: all strategies must have a verified
  # backup before checkout/build. Full-platform updates retain the stronger
  # quiescence check below; selective rollouts may dump a live PostgreSQL
  # consistent snapshot without stopping unrelated workers.
  if [[ "$strategy" == WEB_ONLY_ROLLING || "$strategy" == CONTROLLER_ONLY_ROLLING || \
        "$strategy" == RESTORE_WORKER_ROLLING || "$strategy" == DISCOVERY_WORKER_ROLLING || \
        "$strategy" == AUDIT_WORKER_ROLLING || "$strategy" == TRANSFER_WORKER_ROLLING ]]; then
    if ! host_resources_ready; then
      write_result REJECTED "Recursos do host insuficientes ou indisponíveis para o backup da atualização." "$current" "$available"
      return 0
    fi
    write_result BACKING_UP "Creating a PostgreSQL backup before update." "$current" "$available" "" 35
    if ! RAIJIN_UPDATE_REQUEST_ID="$request_id" "$backup" --reason update; then
      write_result FAILED "PostgreSQL backup failed; no update was applied." "$current" "$available"
      return 1
    fi
    cancel_update_at_safe_boundary && return 0
  fi
  if [[ "$strategy" == WEB_ONLY_ROLLING ]]; then
    apply_web_only_update "$current" "$available"
    return $?
  fi
  if [[ "$strategy" == CONTROLLER_ONLY_ROLLING ]]; then
    apply_controller_only_update "$current" "$available"
    return $?
  fi
  case "$strategy" in
    RESTORE_WORKER_ROLLING)
      apply_isolated_worker_update "$current" "$available" restore raijin-raikou-sei "restore"
      return $?
      ;;
    DISCOVERY_WORKER_ROLLING)
      apply_isolated_worker_update "$current" "$available" discovery raijin-raikou-ko "discovery"
      return $?
      ;;
    AUDIT_WORKER_ROLLING)
      apply_isolated_worker_update "$current" "$available" audit raijin-raikou-kai "audit"
      return $?
      ;;
    TRANSFER_WORKER_ROLLING)
      apply_isolated_worker_update "$current" "$available" transfer raijin-transfer-worker "transfer"
      return $?
      ;;
  esac
  cancel_update_at_safe_boundary && return 0
  if ! runtime_is_quiescent_for_update; then
    write_result REJECTED "Repouso seguro não confirmado imediatamente antes do backup. A manutenção permanece ativa; nenhum backup ou build foi iniciado." "$current" "$available"
    return 0
  fi
  if ! host_resources_ready; then
    write_result REJECTED "Recursos do host insuficientes ou indisponíveis para backup/atualização. A manutenção permanece ativa; nenhum backup, build ou reinício foi iniciado." "$current" "$available"
    return 0
  fi
  write_result BACKING_UP "Creating a PostgreSQL backup before update." "$current" "$available" "" 35
  backup_status=0
  RAIJIN_REUSE_WINDOW="$request_maintenance_id" RAIJIN_REUSE_CURRENT="$current" \
       RAIJIN_REUSE_TARGET="$available" RAIJIN_UPDATE_REQUEST_ID="$request_id" \
       RAIJIN_UPDATE_CANCEL_FILE="$control_root/cancel.json" "$backup" --reason update || backup_status=$?
  case "$backup_status" in
    0) backup_outcome=VERIFIED ;;
    75) backup_outcome=DISCARDED ;;
    76) backup_outcome=NOT_STARTED ;;
    *) backup_outcome=NOT_CONFIRMED ;;
  esac
  # Arbitrate cancellation against publication of the first irreversible
  # phase. A request accepted by the API cannot race past this boundary.
  exec 8>>"$control_root/cancel.lock"
  flock 8
  if cancel_update_at_safe_boundary; then
    exec 8>&-
    return 0
  fi
  if ((backup_status != 0)); then
    write_result FAILED "PostgreSQL backup failed; no update was applied." "$current" "$available"
    exec 8>&-
    return 1
  fi
  previous="$current"
  write_result DEPLOYING "Preparing the approved source revision before the controlled restart." "$current" "$available" "$previous" 55 CHECKOUT
  exec 8>&-
  if ! git -C "$install_root" checkout --detach --quiet "$available"; then
    write_result FAILED "Could not checkout the approved revision." "$current" "$available" "$previous"
    return 1
  fi
  write_detail BUILD_IMAGE
  if ! build_release_image "$available"; then
    git -C "$install_root" checkout --detach --quiet "$previous" || true
    write_result FAILED "Could not build the approved revision." "$current" "$available" "$previous"
    return 1
  fi
  # Backup and image build can take minutes; do not rely on the initial check.
  write_detail FINAL_CHECK_PRE
  if ! runtime_is_quiescent_for_update && ! runtime_is_drained; then
    git -C "$install_root" checkout --detach --quiet "$previous" || true
    write_result REJECTED "Atualização rejeitada: a fila deixou de estar em repouso — ${RUNTIME_DRAIN_DETAIL:-estado da fila indisponível}." "$current" "$available" "$previous"
    return 0
  fi
  if update_cancel_requested; then
    git -C "$install_root" checkout --detach --quiet "$previous" || true
    cancel_update_at_safe_boundary
    return 0
  fi
  if ! apply_database_migration "$available"; then
    git -C "$install_root" checkout --detach --quiet "$previous" || true
    return 1
  fi
  write_detail FINAL_CHECK_POST
  if ! runtime_is_quiescent_for_update && ! runtime_is_drained; then
    git -C "$install_root" checkout --detach --quiet "$previous" || true
    write_result REJECTED "Atualização rejeitada: surgiu trabalho ativo antes do reinício — ${RUNTIME_DRAIN_DETAIL:-estado da fila indisponível}." "$current" "$available" "$previous"
    return 0
  fi
  # Console sessions are revoked on every service restart by design. Publish a
  # terminal pre-restart state briefly while the old web process can still
  # answer, so the operator sees why the next page is the login screen.
  write_result RESTARTING "The platform will restart now; the current console session will be closed." "$current" "$available" "$previous" 80 RESTART
  sleep 2
  systemctl stop "$service"
  write_result VERIFYING "Restarting the platform and validating the local health check." "$available" "$available" "$previous" 90 VALIDATE
  if systemctl start "$service"; then
    write_result SUCCEEDED "Update completed and the new revision passed the local health check." "$available" "$available" "$previous" 100
    return 0
  fi
  git -C "$install_root" checkout --detach --quiet "$previous" || true
  if systemctl start "$service"; then
    write_result ROLLED_BACK "New revision failed startup; the previous release was restored." "$previous" "$available" "$previous" 100
  else
    write_result FAILED "New revision failed and automatic rollback could not restore the service." "$previous" "$available" "$previous"
  fi
  return 1
}

[[ -s "$request" ]] || exit 0
exec 9>"$control_root/lock"
flock -n 9 || exit 0
mv "$request" "$request.processing"
trap 'rm -f "$request.processing"' EXIT

readarray -t values < <(python3 - "$request.processing" <<'PY'
import json
import re
import sys
try:
    data=json.load(open(sys.argv[1], encoding="utf-8"))
    action=str(data.get("action") or "")
    revision=str(data.get("revision") or "")
    request_id=str(data.get("request_id") or "")
    maintenance_id=str(data.get("maintenance_id") or "")
    if action not in {"check", "apply"}: raise ValueError("invalid action")
    if action == "apply" and not re.fullmatch(r"[0-9a-f]{40}", revision): raise ValueError("invalid revision")
    if request_id and not re.fullmatch(r"[0-9a-f]{32}", request_id): raise ValueError("invalid request ID")
    if maintenance_id and not re.fullmatch(r"[0-9a-f]{32}", maintenance_id): raise ValueError("invalid maintenance ID")
    print(action); print(revision); print(request_id); print(maintenance_id)
except Exception:
    raise SystemExit(2)
PY
)
action="${values[0]:-}"; requested_revision="${values[1]:-}"; request_id="${values[2]:-}"
request_maintenance_id="${values[3]:-}"
if [[ "$action" == check ]]; then
  check_update >/dev/null || true
else
  # Invoke outside an `if`/OR-list so a failed atomic state publication
  # cannot be ignored by Bash errexit and let the rollout continue.
  apply_update "$requested_revision"
fi
