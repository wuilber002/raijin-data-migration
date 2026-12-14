#!/usr/bin/env bash
# Download for review; this script never modifies the running database.
set -euo pipefail
umask 077
[[ $# -eq 6 && "$1" == --region && "$3" == --bucket && "$5" == --object ]] || {
  echo 'Usage: download-postgres-backup --region REGION --bucket BUCKET --object OBJECT' >&2; exit 2;
}
recovery_root=/var/lib/raijin-data-migration/backups/recovery
[[ ! -L "$recovery_root" ]] || { echo 'Recovery directory must not be a symlink.' >&2; exit 1; }
install -d -m 0700 "$recovery_root"
image=$(podman inspect raijin-app --format '{{.ImageName}}')
[[ "$image" =~ ^localhost/raijin-data-migration:[A-Za-z0-9_.-]+$ ]] || {
  echo 'Could not identify the installed Raijin application image.' >&2; exit 1;
}
output_id=$(python3 -c 'import uuid; print(uuid.uuid4().hex)')
podman run --rm --network raijin-data-migration \
  -e OCI_RUNTIME_CONFIG_FILE=/run/oci-runtime/oci-runtime.json \
  -v /etc/raijin-data-migration/oci-runtime.json:/run/oci-runtime/oci-runtime.json:ro,z \
  -v /usr/local/lib/raijin-backup-recovery:/opt/raijin-backup-recovery:ro,z \
  -v "$recovery_root:/run/raijin-backup-recovery:rw,z" \
  "$image" env PYTHONPATH=/opt/raijin-backup-recovery python3 /opt/raijin-backup-recovery/download-postgres-backup.py \
  --region "$2" --bucket "$4" --object "$6" --output-id "$output_id"
echo "Backup downloaded and verified: $recovery_root/$output_id.dump"
echo 'A successful checksum does not prove that a full restore will succeed.'
