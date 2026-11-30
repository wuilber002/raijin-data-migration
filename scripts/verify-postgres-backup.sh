#!/usr/bin/env bash
set -euo pipefail

# Restore a selected logical dump into a disposable database in the existing
# PostgreSQL container. Never stop writers or connect pg_restore to migration.
backup_root=/var/lib/raijin-data-migration/backups
postgres_root=/var/lib/raijin-data-migration/postgres
minimum_free_bytes=${RAIJIN_LOGICAL_BACKUP_MIN_FREE_BYTES:-10737418240}
backup_file=''
scratch_created=false
scratch_db="raijin_verify_$(date -u +%Y%m%d%H%M%S)_$$"

usage() {
  echo "Usage: $0 --backup /var/lib/raijin-data-migration/backups/migration-<reason>-<timestamp>.dump" >&2
}

while (($#)); do
  case "$1" in
    --backup) backup_file=${2:-}; shift 2 ;;
    --help|-h) usage; exit 0 ;;
    *) usage; exit 2 ;;
  esac
done
[[ -n "$backup_file" && -f "$backup_file" && ! -L "$backup_file" ]] || {
  echo "A regular backup file is required" >&2
  exit 2
}
[[ "$minimum_free_bytes" =~ ^[0-9]+$ ]] || {
  echo "RAIJIN_LOGICAL_BACKUP_MIN_FREE_BYTES must be a non-negative integer" >&2
  exit 2
}
[[ "$scratch_db" =~ ^raijin_verify_[0-9]{14}_[0-9]+$ ]] || exit 2
backup_root_real=$(realpath "$backup_root")
backup_file_real=$(realpath "$backup_file")
[[ "$backup_file_real" == "$backup_root_real"/* ]] || {
  echo "Backup must be inside $backup_root_real" >&2
  exit 2
}
[[ -d "$postgres_root" ]] || { echo "PostgreSQL data directory is unavailable" >&2; exit 1; }

# Verification and the operator's destructive restore must not overlap.
exec 9>/run/lock/raijin-postgres-restore.lock
flock -n 9 || { echo "Another PostgreSQL restore or verification is running" >&2; exit 1; }
if [[ "$(podman inspect --format '{{.State.Running}}' raijin-postgres 2>/dev/null || true)" != true ]]; then
  echo "PostgreSQL container is not running" >&2
  exit 1
fi

cleanup() {
  local result=$?
  trap - EXIT
  if [[ "$scratch_created" == true ]]; then
    if ! podman exec raijin-postgres dropdb -U migration --force "$scratch_db"; then
      echo "Could not remove isolated verification database $scratch_db" >&2
      ((result)) || result=1
    fi
  fi
  exit "$result"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# Reject a malformed archive before creating anything. The data directory may
# grow by the restored database plus WAL; keep twice the measured live size
# and the same minimum reserve used by the backup precheck available.
[[ "$(head -c 5 "$backup_file_real")" == PGDMP ]] || {
  echo "Not a PostgreSQL custom-format dump" >&2
  exit 1
}
podman exec -i raijin-postgres pg_restore --list <"$backup_file_real" >/dev/null
database_bytes=$(podman exec raijin-postgres psql -U migration -d migration -Atqc \
  'SELECT pg_database_size(current_database())' | tr -d '[:space:]')
available_bytes=$(df -B1 --output=avail "$postgres_root" | awk 'NR == 2 { print $1 }')
backup_bytes=$(stat -c %s "$backup_file_real")
[[ "$database_bytes" =~ ^[0-9]+$ && "$available_bytes" =~ ^[0-9]+$ && "$backup_bytes" =~ ^[0-9]+$ ]] || {
  echo "Could not measure PostgreSQL size and free space" >&2
  exit 1
}
larger_bytes=$((database_bytes > backup_bytes ? database_bytes : backup_bytes))
required_bytes=$((larger_bytes * 2 + minimum_free_bytes))
if ((available_bytes < required_bytes)); then
  echo "Insufficient space for isolated verification: ${available_bytes} bytes free, ${required_bytes} required" >&2
  exit 1
fi

podman exec raijin-postgres createdb -U migration -O migration "$scratch_db"
scratch_created=true
podman exec -i raijin-postgres pg_restore -U migration -d "$scratch_db" \
  --no-owner --no-acl --exit-on-error <"$backup_file_real"

# A successful pg_restore alone is not enough: verify Raijin's core schema
# and read representative tables from the disposable copy.
core_tables=$(podman exec raijin-postgres psql -U migration -d "$scratch_db" -Atqc \
  "SELECT count(*) FROM (VALUES ('sources'), ('waves'), ('tasks'), ('events')) AS expected(name) WHERE to_regclass('public.' || name) IS NOT NULL" | tr -d '[:space:]')
[[ "$core_tables" == 4 ]] || {
  echo "Restore completed but the Raijin core tables are incomplete" >&2
  exit 1
}
source_count=$(podman exec raijin-postgres psql -U migration -d "$scratch_db" -Atqc 'SELECT count(*) FROM sources' | tr -d '[:space:]')
task_count=$(podman exec raijin-postgres psql -U migration -d "$scratch_db" -Atqc 'SELECT count(*) FROM tasks' | tr -d '[:space:]')
[[ "$source_count" =~ ^[0-9]+$ && "$task_count" =~ ^[0-9]+$ ]] || {
  echo "Restored tables could not be read" >&2
  exit 1
}
echo "RESTORE_VERIFIED backup=$(basename "$backup_file_real") sources=$source_count tasks=$task_count checked_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
