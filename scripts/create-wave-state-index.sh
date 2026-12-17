#!/usr/bin/env bash
set -euo pipefail

# Explicit online operation for existing installations; never run at startup.
# An interrupted concurrent build can leave an INVALID index. Do not drop it
# automatically: fail closed and require a separate operator investigation.
container_name="${RAIJIN_POSTGRES_CONTAINER:-raijin-postgres}"
if ! podman container exists "$container_name"; then
  echo "PostgreSQL container '$container_name' was not found." >&2
  exit 1
fi

index_status() {
  podman exec "$container_name" psql -X -U migration -d migration -v ON_ERROR_STOP=1 -Atq -c "
    SELECT CASE
      WHEN to_regclass('public.ix_objects_wave_state') IS NULL THEN 'MISSING'
      WHEN EXISTS (
        SELECT 1 FROM pg_index i
        JOIN pg_class idx ON idx.oid = i.indexrelid
        JOIN pg_am am ON am.oid = idx.relam
        WHERE i.indexrelid = to_regclass('public.ix_objects_wave_state')
          AND i.indrelid = to_regclass('public.objects')
          AND i.indisvalid AND i.indisready AND i.indislive
          AND NOT i.indisunique AND i.indpred IS NULL AND i.indexprs IS NULL
          AND i.indnkeyatts = 2 AND i.indnatts = 2 AND am.amname = 'btree'
          AND pg_get_indexdef(i.indexrelid, 1, true) = 'wave_id'
          AND pg_get_indexdef(i.indexrelid, 2, true) = 'state'
      ) THEN 'READY'
      ELSE 'INCOMPATIBLE'
    END"
}

status="$(index_status)"
case "$status" in
  READY) echo 'Wave/state index already valid.'; exit 0 ;;
  MISSING) ;;
  *) echo 'Index exists but is invalid or incompatible; no changes made. Investigate before retrying.' >&2; exit 1 ;;
esac

echo 'Creating wave/state index concurrently; this may consume significant I/O and disk space.'
podman exec "$container_name" psql -X -U migration -d migration -v ON_ERROR_STOP=1 \
  -c 'CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_objects_wave_state ON public.objects (wave_id, state)'
[[ "$(index_status)" == READY ]] || { echo 'Index validation failed; inspect the database before retrying.' >&2; exit 1; }
echo 'Wave/state index is valid and ready.'
