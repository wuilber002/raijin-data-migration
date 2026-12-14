#!/usr/bin/env bash
# Keep a self-contained downloader independent of the currently checked-out
# release. Its only third-party dependency, the OCI SDK, runs in the Raijin
# image, which is also present in older compatible releases.
set -euo pipefail
release=/opt/raijin-data-migration/release
destination=/usr/local/lib/raijin-backup-recovery
install -d -m 0755 "$destination/app"
install -m 0644 "$release/app/backup_integrity.py" "$destination/app/backup_integrity.py"
install -m 0644 "$release/app/backup_oci_transfer.py" "$destination/app/backup_oci_transfer.py"
install -m 0644 "$release/app/backup_oci_identity.py" "$destination/app/backup_oci_identity.py"
install -m 0755 "$release/scripts/download-postgres-backup.py" "$destination/download-postgres-backup.py"
