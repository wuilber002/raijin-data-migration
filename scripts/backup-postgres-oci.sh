#!/usr/bin/env bash
# Host-side backup: only the newly created staging file is eligible for removal.
set -euo pipefail
umask 077

staging_root=/var/lib/raijin-data-migration/backup-staging
lock_root=/var/lib/raijin-data-migration/backup-control
reason=daily
if (($#)); then
  [[ $# -eq 2 && $1 == --reason ]] || { echo 'Usage: backup-postgres --reason daily|update|restore' >&2; exit 2; }
  reason=$2
fi
[[ "$reason" == daily || "$reason" == update || "$reason" == restore ]] || { echo 'Invalid backup reason' >&2; exit 2; }

cancel_requested() {
  [[ "$reason" == update && "${RAIJIN_UPDATE_REQUEST_ID:-}" =~ ^[0-9a-f]{32}$ &&
     -n "${RAIJIN_UPDATE_CANCEL_FILE:-}" && -s "$RAIJIN_UPDATE_CANCEL_FILE" ]] || return 1
  python3 - "$RAIJIN_UPDATE_CANCEL_FILE" "$RAIJIN_UPDATE_REQUEST_ID" <<'PY'
import json, sys
try:
    with open(sys.argv[1], encoding='utf-8') as source:
        raise SystemExit(json.load(source).get('request_id') != sys.argv[2])
except (OSError, ValueError, AttributeError):
    raise SystemExit(1)
PY
}

[[ ! -L "$staging_root" && ! -L "$lock_root" ]] || { echo 'Backup control directory must not be a symlink.' >&2; exit 1; }
install -d -m 0700 "$staging_root" "$lock_root"
exec 9>"$lock_root/lock"
lock_started=$SECONDS
until flock -w 3 9; do
  if cancel_requested; then exit 76; fi
  if ((SECONDS - lock_started >= 900)); then
    echo 'A previous PostgreSQL backup is still running.' >&2
    exit 1
  fi
done
if cancel_requested; then exit 76; fi

if [[ "$reason" == daily ]]; then
  # Cheap host-side read avoids spawning the Python/OCI container every
  # minute when no backup is due. Admission in backup_execution.begin still
  # rechecks this under the DB maintenance/configuration locks.
  due=$(podman exec raijin-postgres psql -U migration -d migration -Atqc \
    "SELECT EXISTS (SELECT 1 FROM postgres_backup_configuration c JOIN maintenance_control m ON m.id=1 WHERE NOT m.active AND (c.manual_request_id IS NOT NULL OR (c.automatic_enabled AND c.next_due_at <= now())))")
  if [[ "$due" == f ]]; then echo 'Automatic backup is not due.'; exit 0; fi
  [[ "$due" == t ]] || { echo 'Backup schedule could not be verified.' >&2; exit 1; }
fi

# A one-shot client keeps pre-restore backups usable after application writers
# are stopped. Its image is resolved from the installed Raijin app container;
# it shares neither the legacy backups directory nor the Podman socket.
image=$(podman inspect raijin-app --format '{{.ImageName}}')
[[ "$image" =~ ^localhost/raijin-data-migration:[A-Za-z0-9_.-]+$ ]] || {
  echo 'Could not identify the installed Raijin application image.' >&2; exit 1;
}
backup_control() {
  podman run --rm --network raijin-data-migration \
    --label io.raijin.backup.control=1 \
    --label "io.raijin.backup.execution=${execution_id:-pending}" \
    -e DATABASE_URL=postgresql+psycopg://migration@postgres:5432/migration \
    -e POSTGRES_PASSWORD_FILE=/run/secrets/postgres_password \
    -e OCI_RUNTIME_CONFIG_FILE=/run/oci-runtime/oci-runtime.json \
    -e "RAIJIN_UPDATE_BACKUP_UPLOAD_WORKERS=${RAIJIN_UPDATE_BACKUP_UPLOAD_WORKERS:-4}" \
    -v /etc/raijin-data-migration/secrets/postgres_password:/run/secrets/postgres_password:ro,z \
    -v /etc/raijin-data-migration/oci-runtime.json:/run/oci-runtime/oci-runtime.json:ro,z \
    -v "$staging_root:/run/raijin-backup-staging:rw,z" \
    "$image" env PYTHONPATH=/app python3 scripts/backup-control.py "$@"
}

# No legacy retention command is run here. Existing backups remain untouched.
begin_args=(begin --kind "$reason")
if [[ "$reason" == update && -n "${RAIJIN_UPDATE_REQUEST_ID:-}" ]]; then
  [[ "$RAIJIN_UPDATE_REQUEST_ID" =~ ^[0-9a-f]{32}$ ]] || { echo 'Invalid update request identity.' >&2; exit 1; }
  begin_args+=(--update-request-id "$RAIJIN_UPDATE_REQUEST_ID")
fi
reuse_args=()
receipt_path="$lock_root/update-window.json"
verify_interval() {
  printf '%s\n%s\n' "$1" "$2" | python3 "$reuse_verifier"
}
try_reuse() {
  local receipt marker verified prior confirmed
  [[ -f "$receipt_path" && ! -L "$receipt_path" ]] || return 1
  [[ "$(stat -c '%s' "$receipt_path")" -le 8192 ]] || return 1
  receipt="$(<"$receipt_path")" || return 1
  marker=$(backup_control reuse-check "${reuse_args[@]}" --receipt "$receipt") || return 1
  prior=$(verify_interval "$receipt" "$marker") || return 1
  [[ "$prior" =~ ^[0-9a-f]{32}$ ]] || return 1
  verified=$(backup_control reuse-verify "${reuse_args[@]}" --receipt "$receipt") || return 1
  confirmed=$(verify_interval "$receipt" "$verified") || return 1
  [[ "$confirmed" == "$prior" ]] || return 1
  printf 'BACKUP_REUSED execution=%s request=%s verified=true\n' "$prior" "$RAIJIN_UPDATE_REQUEST_ID"
}
if [[ "$reason" == update && "${RAIJIN_REUSE_WINDOW:-}" =~ ^[0-9a-f]{32}$ &&
      "${RAIJIN_UPDATE_REQUEST_ID:-}" =~ ^[0-9a-f]{32}$ ]]; then
  reuse_verifier="$(dirname "$(readlink -f "$0")")/../app/backup_reuse_wal.py"
  reuse_args=(--window-id "$RAIJIN_REUSE_WINDOW" --current "${RAIJIN_REUSE_CURRENT:-}"
              --target "${RAIJIN_REUSE_TARGET:-}" --update-request-id "$RAIJIN_UPDATE_REQUEST_ID")
  if try_reuse; then exit 0; fi
  echo 'BACKUP_REUSE decision=fresh reason=no_verified_candidate'
fi
if cancel_requested; then exit 76; fi
execution_id=$(backup_control "${begin_args[@]}")
if [[ "$execution_id" == SKIPPED && "$reason" == daily ]]; then
  echo 'Automatic backup is not configured or not due.'
  exit 0
fi
[[ "$execution_id" =~ ^[0-9a-f]{32}$ ]] || { echo 'Backup admission failed.' >&2; exit 1; }
backup_progress_root=/var/lib/raijin-data-migration/update-control
backup_progress() {
  [[ "$reason" == update && "${RAIJIN_UPDATE_REQUEST_ID:-}" =~ ^[0-9a-f]{32}$ ]] || return 0
  local script_path backup_progress_install
  script_path="$(readlink -f "$0")" || return 0
  backup_progress_install="$(dirname "$(dirname "$script_path")")" || return 0
  PYTHONPATH="$backup_progress_install" python3 -m app.update_backup_progress "$backup_progress_root" \
    "$RAIJIN_UPDATE_REQUEST_ID" "$execution_id" "$@" >/dev/null 2>&1 || true
}
backup_progress init
backup_file="$staging_root/$execution_id.dump"
failure_code=DUMP_FAILED
success=false
telemetry_pid=
stop_size_telemetry() {
  if [[ -n "$telemetry_pid" ]]; then
    kill "$telemetry_pid" 2>/dev/null || true
    wait "$telemetry_pid" 2>/dev/null || true
    telemetry_pid=
  fi
}
finish() {
  stop_size_telemetry
  if [[ "$success" != true ]]; then
    backup_progress fail-current
    backup_control fail \
      --execution-id "$execution_id" --error-code "$failure_code" >/dev/null 2>&1 || true
    if [[ -e "$backup_file" ]]; then
      echo "Backup failed; its staging file was preserved: $backup_file" >&2
    else
      echo "Backup failed; no staging file remains. Inspect the recorded execution and remote object." >&2
    fi
  fi
}
trap finish EXIT

discard_unpublished_backup() {
  failure_code=INTERRUPTED
  stop_size_telemetry
  # This execution owns this staging path. Never remove another backup or a
  # possibly published remote object. Do not confirm discard on cleanup error.
  if [[ -e "$backup_file" || -L "$backup_file" ]]; then
    [[ -f "$backup_file" && ! -L "$backup_file" ]] && rm -- "$backup_file" || exit 77
  fi
  backup_progress fail-current
  backup_control fail --execution-id "$execution_id" --error-code "$failure_code" >/dev/null 2>&1 || exit 77
  trap - EXIT
  exit 75
}

dump_postgres() {
  local dump_pid dump_status=0
  if cancel_requested; then discard_unpublished_backup; fi
  if [[ "$reason" != update || -z "${RAIJIN_UPDATE_CANCEL_FILE:-}" ]]; then
    (ulimit -Sf "$max_dump_blocks"; podman exec -e "PGAPPNAME=raijin_backup_$execution_id" raijin-postgres pg_dump -U migration -d migration --format=custom > "$backup_file")
    return
  fi
  (ulimit -Sf "$max_dump_blocks"; exec podman exec -e "PGAPPNAME=raijin_backup_$execution_id" raijin-postgres pg_dump -U migration -d migration --format=custom > "$backup_file") &
  dump_pid=$!
  while kill -0 "$dump_pid" 2>/dev/null; do
    if cancel_requested; then
      # Cancel only this dump inside PostgreSQL. Wait for the Podman client
      # to exit before removing the staging file; it may still be writing.
      timeout 5 podman exec -e PGCONNECT_TIMEOUT=3 raijin-postgres psql -U migration -d migration -Atqc \
        "SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE datname=current_database() AND usename=current_user AND application_name='raijin_backup_$execution_id'" >/dev/null 2>&1 || true
    fi
    sleep 2
  done
  wait "$dump_pid" || dump_status=$?
  if cancel_requested; then discard_unpublished_backup; fi
  return "$dump_status"
}

if cancel_requested; then discard_unpublished_backup; fi

backup_progress start backup-space
database_bytes=$(podman exec raijin-postgres psql -U migration -d migration -Atqc \
  'SELECT pg_database_size(current_database())' | tr -d '[:space:]')
available_bytes=$(df -B1 --output=avail "$staging_root" | awk 'NR == 2 { print $1 }')
minimum_free_bytes=${RAIJIN_LOGICAL_BACKUP_MIN_FREE_BYTES:-10737418240}
size_multiplier_percent=${RAIJIN_LOGICAL_BACKUP_SIZE_MULTIPLIER_PERCENT:-120}
[[ "$database_bytes" =~ ^[0-9]+$ && "$available_bytes" =~ ^[0-9]+$ && \
   "$minimum_free_bytes" =~ ^[0-9]+$ && "$size_multiplier_percent" =~ ^[1-9][0-9]*$ ]] || {
  echo 'Backup disk capacity could not be validated.' >&2; exit 1;
}
required_bytes=$((database_bytes * size_multiplier_percent / 100 + minimum_free_bytes))
((available_bytes >= required_bytes)) || { echo 'Insufficient disk space for backup.' >&2; exit 1; }
max_dump_blocks=$(((available_bytes - minimum_free_bytes) / 1024))
inherited_hard_blocks=$(ulimit -Hf)
if [[ "$inherited_hard_blocks" != unlimited ]]; then
  [[ "$inherited_hard_blocks" =~ ^[0-9]+$ ]] || { echo 'Cannot validate inherited file-size limit.' >&2; exit 1; }
  ((inherited_hard_blocks < max_dump_blocks)) && max_dump_blocks=$inherited_hard_blocks
fi
((max_dump_blocks > 0)) || { echo 'No capacity available for the backup file.' >&2; exit 1; }
backup_progress complete backup-space

# Exclusive creation guarantees this execution cannot overwrite any old dump.
(set -C; : > "$backup_file")
telemetry_script="$(dirname "$(readlink -f "$0")")/backup-size-telemetry.py"
telemetry_output=/var/lib/raijin-data-migration/update-control/backup-size.json
if [[ "$reason" == update && -n "${RAIJIN_UPDATE_REQUEST_ID:-}" && -f "$telemetry_script" && -d "$(dirname "$telemetry_output")" ]]; then
  python3 "$telemetry_script" --file "$backup_file" --output "$telemetry_output" \
    --request-id "$RAIJIN_UPDATE_REQUEST_ID" --execution-id "$execution_id" --parent-pid "$$" >/dev/null 2>&1 &
  telemetry_pid=$!
fi
# Bound the host-side dump file independently of the database's current size.
# Other writers can still consume disk space; failures preserve the partial file.
if ((${#reuse_args[@]})); then
  # A missing receipt cannot compromise the mandatory fresh backup.
  if marker=$(backup_control reuse-start "${reuse_args[@]}" --execution-id "$execution_id") &&
     temp_receipt=$(mktemp "$lock_root/window.XXXXXXXX") &&
     printf '%s\n' "$marker" >"$temp_receipt" && mv -T "$temp_receipt" "$receipt_path"; then
    echo 'Recorded maintenance boundary for this backup.'
  else
    echo 'Backup reuse unavailable; continuing with fresh dump.' >&2
  fi
fi
phase_started=$SECONDS
backup_progress start backup-dump
dump_postgres
backup_progress complete backup-dump
printf 'BACKUP_TIMING phase=dump elapsed_seconds=%s\n' "$((SECONDS - phase_started))"
stop_size_telemetry
if [[ "$reason" == update && -n "${RAIJIN_UPDATE_REQUEST_ID:-}" && -f "$telemetry_script" && -d "$(dirname "$telemetry_output")" ]]; then
  python3 "$telemetry_script" --file "$backup_file" --output "$telemetry_output" \
    --request-id "$RAIJIN_UPDATE_REQUEST_ID" --execution-id "$execution_id" --once >/dev/null 2>&1 || true
fi
[[ -s "$backup_file" ]] || { echo 'PostgreSQL returned an empty backup.' >&2; exit 1; }
failure_code=CATALOG_INVALID
phase_started=$SECONDS
backup_progress start backup-catalog
podman exec -i raijin-postgres pg_restore --list < "$backup_file" >/dev/null
backup_progress complete backup-catalog
printf 'BACKUP_TIMING phase=catalog elapsed_seconds=%s\n' "$((SECONDS - phase_started))"
before_identity=$(stat -c '%d:%i:%s:%Y:%Z' -- "$backup_file")
if cancel_requested; then discard_unpublished_backup; fi

# The helper verifies the object using the integrity method for this backup type.
# Once upload starts, finish verification instead of leaving the remote
# outcome ambiguous. The updater will still stop before deployment.
failure_code=INTERRUPTED
phase_started=$SECONDS
backup_progress start backup-upload-verify
backup_control upload --execution-id "$execution_id"
backup_progress complete backup-upload-verify
printf 'BACKUP_TIMING phase=upload_and_verification elapsed_seconds=%s\n' "$((SECONDS - phase_started))"
after_identity=$(stat -c '%d:%i:%s:%Y:%Z' -- "$backup_file")
backup_progress start backup-finalize
failure_code=LOCAL_CHANGED
[[ "$before_identity" == "$after_identity" && -f "$backup_file" && ! -L "$backup_file" ]] || {
  echo 'Verified backup staging file changed; preserving it.' >&2; exit 1;
}
failure_code=LOCAL_CLEANUP_FAILED
rm -- "$backup_file"
failure_code=FINALIZE_FAILED
backup_control complete --execution-id "$execution_id"
backup_progress complete backup-finalize
success=true
trap - EXIT
echo "Backup transferred and content verified: $execution_id. Restore was not tested."
