#!/usr/bin/env bash
set -euo pipefail

backup_root=/var/lib/raijin-data-migration/backups
timestamp=$(date -u +%Y%m%dT%H%M%SZ)
retention_days=${RAIJIN_LOGICAL_BACKUP_RETENTION_DAYS:-35}
reason=daily
update_retention_count=7
minimum_free_bytes=${RAIJIN_LOGICAL_BACKUP_MIN_FREE_BYTES:-10737418240}
size_multiplier_percent=${RAIJIN_LOGICAL_BACKUP_SIZE_MULTIPLIER_PERCENT:-120}

usage() {
  echo "Usage: $0 [--reason daily|update]" >&2
}

if (($#)); then
  [[ $# -eq 2 && $1 == --reason ]] || { usage; exit 2; }
  reason=$2
fi
[[ "$reason" == daily || "$reason" == update ]] || { usage; exit 2; }

[[ "$retention_days" =~ ^[0-9]+$ ]] && ((retention_days >= 30)) || {
  echo "RAIJIN_LOGICAL_BACKUP_RETENTION_DAYS must be an integer of at least 30" >&2
  exit 2
}
[[ "$minimum_free_bytes" =~ ^[0-9]+$ ]] || {
  echo "RAIJIN_LOGICAL_BACKUP_MIN_FREE_BYTES must be a non-negative integer" >&2
  exit 2
}
[[ "$size_multiplier_percent" =~ ^[1-9][0-9]*$ ]] || {
  echo "RAIJIN_LOGICAL_BACKUP_SIZE_MULTIPLIER_PERCENT must be a positive integer" >&2
  exit 2
}
mkdir -p "$backup_root"

# A failed redirect used to leave a partial dump behind.  First write to a
# hidden temporary file, then publish the backup atomically only after
# pg_dump succeeds.  Keep a conservative reserve on the boot volume so a
# series of interface updates cannot exhaust the VM disk.
database_bytes=$(podman exec raijin-postgres psql -U migration -d migration -Atqc \
  'SELECT pg_database_size(current_database())' | tr -d '[:space:]')
[[ "$database_bytes" =~ ^[0-9]+$ ]] || {
  echo "Could not determine PostgreSQL database size before backup" >&2
  exit 1
}
available_bytes=$(df -B1 --output=avail "$backup_root" | awk 'NR == 2 { print $1 }')
[[ "$available_bytes" =~ ^[0-9]+$ ]] || {
  echo "Could not determine available disk space for PostgreSQL backup" >&2
  exit 1
}
required_bytes=$((database_bytes * size_multiplier_percent / 100 + minimum_free_bytes))
if ((available_bytes < required_bytes)); then
  echo "Insufficient disk space for PostgreSQL backup: ${available_bytes} bytes available, ${required_bytes} required" >&2
  exit 1
fi

backup_file="$backup_root/migration-$reason-$timestamp.dump"
temporary_file=$(mktemp "$backup_root/.migration-$reason-$timestamp.XXXXXX.tmp")
cleanup_temporary() {
  [[ -z "${temporary_file:-}" ]] || rm -f -- "$temporary_file"
}
trap cleanup_temporary EXIT

podman exec raijin-postgres pg_dump -U migration -d migration --format=custom >"$temporary_file"
[[ -s "$temporary_file" ]] || {
  echo "PostgreSQL backup is empty; refusing to publish it" >&2
  exit 1
}
mv "$temporary_file" "$backup_file"
temporary_file=''

# Boot-volume backup remains the recovery layer for the complete machine and
# its PostgreSQL WAL directory.
# Daily backups retain the time window required by the quarantine policy. The
# old filename pattern remains here until existing installations age out.
find "$backup_root" -maxdepth 1 -type f \( -name 'migration-daily-*.dump' -o -name 'migration-[0-9]*.dump' \) \
  -mtime +"$retention_days" -delete

# A complete platform update creates an extra, immediately recoverable point
# before changing schema/runtime.  Keep exactly the seven most recent update
# backups independently from the daily retention window.
mapfile -t obsolete_update_backups < <(
  find "$backup_root" -maxdepth 1 -type f -name 'migration-update-*.dump' -printf '%T@ %p\n' \
    | sort -nr \
    | tail -n +$((update_retention_count + 1))
)
for backup_entry in "${obsolete_update_backups[@]}"; do
  rm -f -- "${backup_entry#* }"
done
