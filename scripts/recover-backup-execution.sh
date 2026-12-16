#!/usr/bin/env bash
# Explicit assisted recovery. This never removes a dump or an OCI object.
set -euo pipefail
umask 077
id='' stopped_at='' confirmation='' apply=false
while (($#)); do
  case "$1" in
    --execution-id) id=${2:-}; shift 2 ;;
    --owner-stopped-at) stopped_at=${2:-}; shift 2 ;;
    --confirm) confirmation=${2:-}; shift 2 ;;
    --apply) apply=true; shift ;;
    *) echo 'Unknown argument' >&2; exit 2 ;;
  esac
done
[[ "$id" =~ ^[0-9a-f]{32}$ && -n "$stopped_at" ]] || {
  echo 'Provide --execution-id and operator-attested --owner-stopped-at (ISO 8601 with timezone).' >&2; exit 2;
}
if [[ "$apply" == true && ! "$confirmation" =~ ^[0-9a-f]{64}$ ]]; then
  echo 'An exact preview confirmation is required.' >&2; exit 2
fi
root=/var/lib/raijin-data-migration/backup-control
staging=/var/lib/raijin-data-migration/backup-staging
update_root=/var/lib/raijin-data-migration/update-control
[[ -d "$root" && -d "$staging" && -d "$update_root" ]] || { echo 'Control directories missing.' >&2; exit 1; }
exec 9>"$root/lock"
flock -n 9 || { echo 'A backup holds the host lock; recovery refused.' >&2; exit 1; }
exec 8>"$update_root/lock"
flock -n 8 || { echo 'An update holds the host lock; recovery refused.' >&2; exit 1; }
image=$(podman inspect raijin-app --format '{{.ImageName}}')
[[ "$image" =~ ^localhost/raijin-data-migration:[A-Za-z0-9_.-]+$ ]] || { echo 'Application image unavailable.' >&2; exit 1; }
control() {
  podman run --rm --network raijin-data-migration \
    -e DATABASE_URL=postgresql+psycopg://migration@postgres:5432/migration \
    -e POSTGRES_PASSWORD_FILE=/run/secrets/postgres_password \
    -e OCI_RUNTIME_CONFIG_FILE=/run/oci-runtime/oci-runtime.json \
    -v /etc/raijin-data-migration/secrets/postgres_password:/run/secrets/postgres_password:ro,z \
    -v /etc/raijin-data-migration/oci-runtime.json:/run/oci-runtime/oci-runtime.json:ro,z \
    -v "$staging:/run/raijin-backup-staging:rw,z" \
    "$image" env PYTHONPATH=/app python3 scripts/backup-control.py "$@"
}
snapshot=$(control inspect --execution-id "$id")
printf '%s' "$snapshot" | python3 -c '
import datetime,json,sys
x=json.load(sys.stdin)
assert x["id"] == sys.argv[2]
assert x["state"] in ("PREPARING","UPLOADING","VERIFYING","VERIFIED")
started=datetime.datetime.fromisoformat(x["started_at"].replace("Z","+00:00"))
if started.tzinfo is None: started=started.replace(tzinfo=datetime.timezone.utc)
stopped=datetime.datetime.fromisoformat(sys.argv[1].replace("Z","+00:00"))
assert stopped.tzinfo is not None and started<=stopped<=datetime.datetime.now(datetime.timezone.utc)
' "$stopped_at" "$id" || { echo 'Execution or attested stop time invalid.' >&2; exit 1; }

# This evidence is necessary but not sufficient by itself: the operator must
# attest the owner stopped, including any orphaned podman/SDK process.
active_containers=$(podman ps --filter label=io.raijin.backup.control=1 --format '{{.ID}}')
[[ -z "$active_containers" ]] || { echo 'Backup control container still running; recovery refused.' >&2; exit 1; }
active_dump=$(podman exec raijin-postgres psql -U migration -d migration -Atqc \
  "SELECT count(*) FROM pg_stat_activity WHERE (application_name IN ('pg_dump','pg_restore') OR left(application_name,14)='raijin_backup_') AND state IS DISTINCT FROM 'idle'")
[[ "$active_dump" == 0 ]] || { echo 'A dump/restore is active or its state is unknown; recovery refused.' >&2; exit 1; }
digest=$(printf '%s\n%s\n' "$snapshot" "$stopped_at" | sha256sum | awk '{print $1}')
if [[ "$apply" != true ]]; then
  printf 'PREVIEW: %s\nOWNER_STOPPED_AT: %s\nCONFIRM: %s\nNo record or file changed.\n' "$snapshot" "$stopped_at" "$digest"
  exit 0
fi
[[ "$confirmation" == "$digest" ]] || { echo 'State changed since preview; no record changed.' >&2; exit 1; }
control fail --execution-id "$id" --error-code INTERRUPTED
echo 'Execution marked interrupted. All local and remote files were preserved.'
