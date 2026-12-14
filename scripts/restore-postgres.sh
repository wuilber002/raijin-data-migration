#!/usr/bin/env bash
set -euo pipefail

# Deliberately explicit recovery tool.  It is never called by the platform and
# refuses ambiguous paths or an omitted confirmation because it replaces the
# durable control-plane state (inventory, tasks, waves and audit evidence).
backup_root=/var/lib/raijin-data-migration/backups
install_root=/opt/raijin-data-migration/release
confirm=false
backup_file=''

# shellcheck source=web-bind.sh
source "$install_root/scripts/web-bind.sh"
raijin_load_web_bind

usage() {
  cat <<'EOF'
Usage: raijin-restore-postgres --backup /var/lib/raijin-data-migration/backups/migration-<timestamp>.dump --confirm-restore

Restores one logical PostgreSQL backup into the Raijin control plane. The
current database is backed up immediately before replacement. This operation
does not alter S3 or OCI objects, but it can roll the Raijin task state back.
EOF
}

while (($#)); do
  case "$1" in
    --backup) backup_file=${2:-}; shift 2 ;;
    --confirm-restore) confirm=true; shift ;;
    --help|-h) usage; exit 0 ;;
    *) echo "Unknown argument: $1" >&2; usage >&2; exit 2 ;;
  esac
done

[[ "$confirm" == true && -n "$backup_file" ]] || { usage >&2; exit 2; }
[[ -f "$backup_file" ]] || { echo "Backup file not found: $backup_file" >&2; exit 2; }

backup_root_real=$(realpath "$backup_root")
backup_file_real=$(realpath "$backup_file")
[[ "$backup_file_real" == "$backup_root_real"/* ]] || {
  echo "Backup must be inside $backup_root_real" >&2
  exit 2
}

# An isolated verification can be consuming disk/WAL on this same cluster.
# Never replace the production database while it is running.
exec 9>/run/lock/raijin-postgres-restore.lock
flock -n 9 || { echo "Another PostgreSQL restore or verification is running" >&2; exit 1; }

if [[ "$(podman inspect --format '{{.State.Running}}' raijin-postgres 2>/dev/null || true)" != true ]]; then
  echo "The PostgreSQL container must be running before a logical restore." >&2
  echo "Start raijin-data-migration.service first, then retry this command." >&2
  exit 1
fi

# Check the archive catalogue before stopping writers; this does not prove
# that all table data can be restored successfully.
podman exec -i raijin-postgres pg_restore --list <"$backup_file_real" >/dev/null || {
  echo 'Backup catalogue is unreadable; no writers were stopped.' >&2; exit 1;
}
restore_source_identity=$(stat -c '%d:%i:%s:%Y:%Z' -- "$backup_file_real")

writers=(raijin-console-detailed-export raijin-app raijin-governance-worker raijin-raikou-shin raijin-raikou-sei raijin-raikou-ko raijin-raikou-kai raijin-transfer-worker raijin-raikou-kei)

# Quiesce only processes that can write to the selected database. Stopping the
# platform unit would invoke ExecStop, remove PostgreSQL itself and make the
# subsequent pg_restore impossible.
running_writers=()
for container in "${writers[@]}"; do
  if [[ "$(podman inspect --format '{{.State.Running}}' "$container" 2>/dev/null || true)" == true ]]; then
    running_writers+=("$container")
  fi
done
restore_succeeded=false
database_replacement_started=false
finish_restore() {
  if [[ "$restore_succeeded" != true ]]; then
    if [[ "$database_replacement_started" == true ]]; then
      echo "Restore failed after database replacement started; writers remain stopped for operator recovery." >&2
    else
      # No destructive database action has started. Restore the pre-existing
      # writers even if stopping a subset or the protective backup failed.
      if ((${#running_writers[@]})); then
        podman start "${running_writers[@]}" >/dev/null || true
      fi
      echo "Restore did not replace the database; previously running writers were restarted where possible." >&2
    fi
    return
  fi
  if ((${#running_writers[@]})); then
    podman start "${running_writers[@]}" >/dev/null || true
  fi
}
trap finish_restore EXIT
if ((${#running_writers[@]})); then
  podman stop -t 30 "${running_writers[@]}" >/dev/null
fi

# Preserve the current state before a potentially irreversible logical restore.
/usr/local/sbin/raijin-backup-postgres --reason restore
[[ "$(stat -c '%d:%i:%s:%Y:%Z' -- "$backup_file_real")" == "$restore_source_identity" ]] || {
  echo 'Restore source changed after validation; database was not replaced.' >&2; exit 1;
}
# Recreate only the selected logical database. Restoring with --clean into an
# evolved schema can fail when newly added foreign keys depend on constraints
# that did not exist in the older dump.
database_replacement_started=true
podman exec raijin-postgres dropdb -U migration --force migration
podman exec raijin-postgres createdb -U migration -O migration migration
podman exec -i raijin-postgres pg_restore -U migration -d migration \
  --no-owner --exit-on-error <"$backup_file_real"

restore_succeeded=true
finish_restore
trap - EXIT
if ((${#running_writers[@]} == 0)); then
  echo "PostgreSQL restore completed; database writers were already stopped."
  exit 0
fi
for attempt in $(seq 1 30); do
  if curl --fail --silent "$RAIJIN_WEB_BIND_PROBE_URL/healthz" >/dev/null; then
    echo "Raijin PostgreSQL restore completed and API is healthy."
    exit 0
  fi
  sleep 2
done

echo "PostgreSQL restore completed, but the Raijin API did not become healthy." >&2
exit 1
