#!/usr/bin/env bash
# Dispatch by the checked-out release so a rollback cannot run new backup
# code against an incompatible image/schema.
set -euo pipefail
release=/opt/raijin-data-migration/release
if [[ -f "$release/scripts/backup-postgres-oci.sh" ]]; then
  exec bash "$release/scripts/backup-postgres-oci.sh" "$@"
fi
reason=${2:-daily}
if [[ "$reason" == update ]]; then
  exec bash "$release/scripts/backup-postgres.sh" --reason update
fi
if [[ "$reason" == restore ]]; then
  exec bash "$release/scripts/backup-postgres.sh" --reason daily
fi
# An every-minute timer must never run an old daily script every minute. The
# service reports failure so the operator knows rollback needs reconciliation.
echo 'The previous release has no OCI schedule; restore its backup timer before resuming daily backups.' >&2
exit 1
