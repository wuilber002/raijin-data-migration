#!/usr/bin/env bash
set -euo pipefail

# Explicit online operation. Do not remove invalid indexes or retry builds automatically.
container_name="${RAIJIN_POSTGRES_CONTAINER:-raijin-postgres}"
if ! podman container exists "$container_name"; then
  echo "PostgreSQL container '$container_name' was not found." >&2
  exit 1
fi

index_status() {
  podman exec "$container_name" psql -X -U migration -d migration -v ON_ERROR_STOP=1 -Atq -c "
    SELECT CASE
      WHEN to_regclass('public.ix_objects_monitor_wave_id') IS NULL THEN 'MISSING'
      WHEN EXISTS (
        SELECT 1 FROM pg_index i
        JOIN pg_class idx ON idx.oid = i.indexrelid
        JOIN pg_am am ON am.oid = idx.relam
        WHERE i.indexrelid = to_regclass('public.ix_objects_monitor_wave_id')
          AND i.indrelid = to_regclass('public.objects')
          AND i.indisvalid AND i.indisready AND i.indislive
          AND i.indexprs IS NULL AND i.indnkeyatts = 2 AND am.amname = 'btree'
          AND pg_get_indexdef(i.indexrelid, 1, true) = 'wave_id'
          AND pg_get_indexdef(i.indexrelid, 2, true) = 'id'
          AND pg_get_expr(i.indpred, i.indrelid) = '(wave_id IS NOT NULL)'
      ) THEN 'READY'
      ELSE 'INCOMPATIBLE'
    END"
}

case "$(index_status)" in
  READY) echo 'Monitor wave index already valid.'; exit 0 ;;
  MISSING) ;;
  *) echo 'Index exists but is invalid or incompatible; no changes made. Investigate before retrying.' >&2; exit 1 ;;
esac

echo 'Creating monitor wave index concurrently; this may consume significant I/O and disk space.'
podman exec "$container_name" psql -X -U migration -d migration -v ON_ERROR_STOP=1 \
  -c 'CREATE INDEX CONCURRENTLY IF NOT EXISTS ix_objects_monitor_wave_id ON public.objects (wave_id, id) WHERE wave_id IS NOT NULL'
[[ "$(index_status)" == READY ]] || { echo 'Index validation failed; inspect the database before retrying.' >&2; exit 1; }
echo 'Monitor wave index is valid and ready.'
