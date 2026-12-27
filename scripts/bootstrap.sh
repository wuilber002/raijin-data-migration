#!/usr/bin/env bash
set -euo pipefail

install_root=/opt/raijin-data-migration/release
data_root=/var/lib/raijin-data-migration
secret_root=/etc/raijin-data-migration/secrets
runtime_root=/run/raijin-data-migration
application_log_control_root=/var/lib/raijin-data-migration/application-log-control
oci_runtime_config=/etc/raijin-data-migration/oci-runtime.json
web_bind_config=/etc/raijin-data-migration/web-bind.env
web_auth_config=/etc/raijin-data-migration/web-auth.env
update_config=/etc/raijin-data-migration/update.env
temporary_local_secrets_marker=/etc/raijin-data-migration/temporary-local-secrets
bootstrap_complete=false
source "$install_root/scripts/runtime-resource-limits.sh"
# Fail before installing cleanup traps if the host cannot support finite budgets.
raijin_resource_limits postgres

service_version="${RAIJIN_SERVICE_VERSION:-$(tr -d '[:space:]' <"$install_root/VERSION")}"
build_revision="${RAIJIN_BUILD_REVISION:-}"
if [[ -z "$build_revision" ]]; then
  build_revision="$(git -C "$install_root" rev-parse HEAD 2>/dev/null || basename "$(readlink -f "$install_root")")"
fi
[[ -n "$service_version" && -n "$build_revision" ]] || {
  echo "Release version and revision must not be empty" >&2
  exit 1
}
release_image="localhost/raijin-data-migration:$build_revision"

cleanup_failed_bootstrap() {
  local exit_status=$?
  trap - EXIT
  if (( exit_status == 0 )) || [[ "$bootstrap_complete" == true ]]; then
    exit "$exit_status"
  fi

  echo "RAIJIN bootstrap failed; stopping partially started containers" >&2
  if command -v podman >/dev/null 2>&1; then
    local containers=(
      raijin-console-detailed-export
      raijin-governance-worker
      raijin-raikou-shin
      raijin-raikou-sei
      raijin-raikou-ko
      raijin-raikou-kai
      raijin-raikou-kei
      raijin-transfer-worker
      raijin-app
      raijin-postgres
    )
    # Explicit stop overrides each container's restart policy and releases the
    # systemd service cgroup. Persistent PostgreSQL data remains on the host
    # volume and the next start can retry safely.
    podman stop -t 10 --ignore "${containers[@]}" >/dev/null 2>&1 || true
    podman rm -f --ignore "${containers[@]}" >/dev/null 2>&1 || true
  fi
  exit "$exit_status"
}

trap cleanup_failed_bootstrap EXIT

if [[ ! -e "$web_bind_config" ]]; then
  install -d -m 0755 "$(dirname "$web_bind_config")"
  cat >"$web_bind_config" <<'EOF'
# Raijin web console host publication. The container continues to listen on
# port 8080 internally; only this host endpoint is configurable.
WEB_BIND_HOST=127.0.0.1
WEB_BIND_PORT=1604
WEB_TRANSPORT=http
WEB_TRUSTED_UPSTREAM_IPS=
EOF
  chmod 0600 "$web_bind_config"
fi
if [[ ! -e "$web_auth_config" ]]; then
  install -d -m 0755 "$(dirname "$web_auth_config")"
  cat >"$web_auth_config" <<'EOF'
# Web-console authentication remains opt-in during the compatibility release.
# Do not use local mode with a public bind before configuring HTTPS and the
# exact CIDR(s) of the trusted reverse proxy.
RAIJIN_WEB_AUTH_MODE=disabled
RAIJIN_WEB_EXTERNAL_HTTPS=false
RAIJIN_WEB_AUTH_TRUSTED_PROXY_CIDRS=
RAIJIN_WEB_AUTH_SESSION_IDLE_MINUTES=30
RAIJIN_WEB_AUTH_SESSION_ABSOLUTE_MINUTES=720
RAIJIN_WEB_AUTH_BOOTSTRAP_USERNAME=admin
EOF
  chmod 0600 "$web_auth_config"
fi
if [[ ! -e "$update_config" ]]; then
  cat >"$update_config" <<'EOF'
# Root-owned source update policy. The web console cannot edit this file,
# select a repository, or supply a Git ref. `origin/main` is intentionally
# fixed here until signed release tags become the configured channel.
RAIJIN_UPDATE_ENABLED=true
RAIJIN_UPDATE_REMOTE=origin
RAIJIN_UPDATE_REF=refs/remotes/origin/main
# Selective rollout is a root-owned opt-in. It only applies to a candidate
# whose immutable Git manifest authorizes WEB_UI_ONLY and whose changed paths
# are exclusively static assets. All other updates retain the full protocol.
RAIJIN_UPDATE_SELECTIVE_WEB_ONLY=true
RAIJIN_UPDATE_SELECTIVE_CONTROLLER=true
RAIJIN_UPDATE_SELECTIVE_RESTORE=true
RAIJIN_UPDATE_SELECTIVE_DISCOVERY=true
RAIJIN_UPDATE_SELECTIVE_AUDIT=true
RAIJIN_UPDATE_SELECTIVE_TRANSFER=true
EOF
  chmod 0600 "$update_config"
fi
# Existing deployments retain their administrator-owned update policy. Add the
# new conservative default once, rather than replacing that file.
if ! grep -q '^RAIJIN_UPDATE_SELECTIVE_WEB_ONLY=' "$update_config"; then
  printf '\n# Permit only manifest-authorized static UI rollouts; every other update remains full.\nRAIJIN_UPDATE_SELECTIVE_WEB_ONLY=true\n' >>"$update_config"
fi
if ! grep -q '^RAIJIN_UPDATE_SELECTIVE_CONTROLLER=' "$update_config"; then
  printf '\n# Permit only manifest-authorized controller entrypoint rollouts.\nRAIJIN_UPDATE_SELECTIVE_CONTROLLER=true\n' >>"$update_config"
fi
if ! grep -q '^RAIJIN_UPDATE_SELECTIVE_RESTORE=' "$update_config"; then
  printf '\n# Permit only manifest-authorized isolated worker-entrypoint rollouts.\nRAIJIN_UPDATE_SELECTIVE_RESTORE=true\nRAIJIN_UPDATE_SELECTIVE_DISCOVERY=true\nRAIJIN_UPDATE_SELECTIVE_AUDIT=true\nRAIJIN_UPDATE_SELECTIVE_TRANSFER=true\n' >>"$update_config"
fi
source "$install_root/scripts/web-auth.sh"
source "$install_root/scripts/console-auth-lifecycle.sh"
raijin_load_web_auth
runtime_complete=true
runtime_images=(raijin-app raijin-raikou-shin raijin-raikou-sei raijin-raikou-ko raijin-raikou-kai raijin-transfer-worker raijin-raikou-kei)
native_export_expected=0
if [[ -e /etc/raijin-data-migration/console-export-native.enabled || -L /etc/raijin-data-migration/console-export-native.enabled ]]; then
  native_export_expected=1
  runtime_images+=(raijin-console-detailed-export)
fi
for container in raijin-postgres "${runtime_images[@]}"; do
  if [[ "$(podman inspect --format '{{.State.Running}}' "$container" 2>/dev/null || true)" != true ]]; then
    runtime_complete=false
    break
  fi
done
if [[ "$runtime_complete" == true ]]; then
  native_web_requirement="$(podman inspect --format '{{range .Config.Env}}{{println .}}{{end}}' raijin-app 2>/dev/null | sed -n 's/^RAIJIN_CONSOLE_EXPORT_NATIVE_REQUIRED=//p')" || native_web_requirement=invalid
  if [[ "$native_export_expected" == 1 && "$native_web_requirement" != 1 ]] || \
     [[ "$native_export_expected" == 0 && -n "$native_web_requirement" && "$native_web_requirement" != 0 ]] || \
     [[ "$native_export_expected" == 0 && "$(podman inspect --format '{{.State.Running}}' raijin-console-detailed-export 2>/dev/null || true)" == true ]]; then
    runtime_complete=false
  fi
fi
if [[ "$runtime_complete" == true ]]; then
  for container in "${runtime_images[@]}"; do
    if [[ "$(podman inspect --format '{{.ImageName}}' "$container" 2>/dev/null || true)" != "$release_image" ]]; then
      runtime_complete=false
      break
    fi
  done
fi
if [[ "$runtime_complete" == true ]]; then
  bootstrap_complete=true
  trap - EXIT
  exit 0
fi

web_bind_control_root="$data_root/web-bind-control"
update_control_root="$data_root/update-control"
mkdir -p "$data_root/postgres" "$secret_root" "$runtime_root" "$web_bind_control_root" "$update_control_root" "$application_log_control_root"
chmod 0750 "$web_bind_control_root"
chmod 0750 "$update_control_root"
chmod 0750 "$application_log_control_root"
chmod 700 "$secret_root"
# The web service is loopback-only. SSH is the sole administrative entrypoint,
# and it accepts only the public key provisioned by Terraform/cloud-init.
install -d -m 0755 /etc/ssh/sshd_config.d
cat >/etc/ssh/sshd_config.d/99-raijin-key-only.conf <<'EOF'
PasswordAuthentication no
KbdInteractiveAuthentication no
ChallengeResponseAuthentication no
PubkeyAuthentication yes
PermitRootLogin no
EOF
sshd -t && systemctl reload sshd
if [[ ! -f "$oci_runtime_config" ]]; then
  printf '{"secret_ocids":{}}\n' >"$oci_runtime_config"
fi
# The runtime config contains only secret references (Vault OCIDs or protected
# local file paths), never secret values. Keep metadata and local paths
# root-only; all Raijin containers run with the required read access.
chmod 600 "$oci_runtime_config"

# A host that starts from a protected local password needs an explicit durable
# marker. On a later restart, changing only oci-runtime.json from
# secret_file_paths to secret_ocids is enough for bootstrap to rotate the
# database role to Vault and retire this marker safely.
postgres_secret_source="$(python3 - "$oci_runtime_config" <<'PY'
import json
import sys

with open(sys.argv[1], encoding="utf-8") as source:
    runtime = json.load(source)
ocid = (runtime.get("secret_ocids") or {}).get("postgres_password")
local_path = (runtime.get("secret_file_paths") or {}).get("postgres_password")
if bool(ocid) == bool(local_path):
    raise SystemExit(
        "Configure exactly one postgres_password source: secret_ocids or secret_file_paths"
    )
print("vault" if ocid else "local")
PY
)"

# Vault is the source of truth. A first boot materializes the Terraform-created
# password locally without writing its value to a command line or service log.
if [[ ! -s "$secret_root/postgres_password" ]]; then
  python3 "$install_root/scripts/fetch-oci-secret.py" \
    --runtime-config "$oci_runtime_config" \
    --secret-name postgres_password \
    --output "$secret_root/postgres_password"
fi
if [[ "$postgres_secret_source" == local ]]; then
  install -o root -g root -m 0600 /dev/null "$temporary_local_secrets_marker"
fi
PYTHONPATH="$install_root" python3 -m app.postgres_rebalance
raijin_resource_limits postgres
postgres_resource_arguments=("${raijin_resource_arguments[@]}")
postgres_profile="$(PYTHONPATH="$install_root" python3 -m app.postgres_profile "${postgres_resource_arguments[1]}" "$data_root/postgres")"
postgres_options=()
postgres_statistics=false
while IFS= read -r setting; do
  [[ -n "$setting" ]] || continue
  postgres_options+=(-c "$setting")
  if [[ "$setting" == shared_preload_libraries=pg_stat_statements ]]; then
    postgres_statistics=true
  fi
done <<<"$postgres_profile"
podman network exists raijin-data-migration 2>/dev/null || podman network create raijin-data-migration
podman rm -f raijin-console-detailed-export raijin-app raijin-postgres raijin-governance-worker raijin-raikou-shin raijin-raikou-sei raijin-raikou-ko raijin-raikou-kai raijin-transfer-worker raijin-raikou-kei 2>/dev/null || true

podman run -d --name raijin-postgres --replace --restart unless-stopped \
  "${postgres_resource_arguments[@]}" \
  --shm-size=512m \
  --network raijin-data-migration --network-alias postgres \
  -e POSTGRES_DB=migration \
  -e POSTGRES_USER=migration \
  -e POSTGRES_PASSWORD_FILE=/run/secrets/postgres_password \
  -v "$data_root/postgres:/var/lib/postgresql/data:Z" \
  -v "$secret_root/postgres_password:/run/secrets/postgres_password:ro,z" \
  docker.io/library/postgres:16-alpine postgres "${postgres_options[@]}"

raijin_verify_resource_limits raijin-postgres postgres

postgres_ready=false
for attempt in $(seq 1 30); do
  # Do not target initdb's temporary Unix-socket-only server.
  if podman exec raijin-postgres pg_isready -h 127.0.0.1 -U migration -d migration >/dev/null 2>&1; then
    postgres_ready=true
    break
  fi
  sleep 2
done
if [[ "$postgres_ready" != true ]]; then
  echo "PostgreSQL did not become ready" >&2
  exit 1
fi

if [[ "$postgres_statistics" == true ]]; then
  timeout 10 podman exec -e 'PGOPTIONS=-c lock_timeout=1500 -c statement_timeout=5000' raijin-postgres \
    psql -X -v ON_ERROR_STOP=1 -U migration -d migration -qc \
    'CREATE EXTENSION IF NOT EXISTS pg_stat_statements WITH SCHEMA public' \
    || echo 'Optional PostgreSQL statement statistics unavailable.' >&2
fi

if [[ "$RAIJIN_WEB_AUTH_MODE" == local && "$(raijin_console_auth_lifecycle_state)" == BOOTSTRAP_REQUIRED ]]; then
  # Initial administrator material is intentionally never fetched from Vault:
  # it must originate from a root-owned local file and the launcher will bind
  # the console to loopback for this one-time ceremony.
  python3 - "$oci_runtime_config" <<'PY'
import json
import os
import sys

with open(sys.argv[1], encoding="utf-8") as source:
    runtime = json.load(source)
local_path = (runtime.get("secret_file_paths") or {}).get("console_bootstrap_password")
ocid = (runtime.get("secret_ocids") or {}).get("console_bootstrap_password")
if ocid or not isinstance(local_path, str) or not os.path.isabs(local_path):
    raise SystemExit(
        "Initial console bootstrap requires secret_file_paths.console_bootstrap_password; Vault is not allowed"
    )
PY
  python3 "$install_root/scripts/fetch-oci-secret.py" \
    --runtime-config "$oci_runtime_config" \
    --secret-name console_bootstrap_password \
    --output "$secret_root/console_bootstrap_password"
fi

if [[ "$postgres_secret_source" == vault && -f "$temporary_local_secrets_marker" ]]; then
  "$install_root/scripts/adopt-vault-secrets.sh"
fi

if ! podman image exists "$release_image"; then
  # Some Podman releases do not include changed ARG values in every cached
  # layer key. A release image is built only once, without cache, and then
  # addressed by its immutable revision on every subsequent boot.
  raijin_resource_limits build true
  podman build --no-cache "${raijin_resource_arguments[@]}" \
    --label io.raijin.image-retention=1 --label "io.raijin.revision=$build_revision" \
    --build-arg "RAIJIN_SERVICE_VERSION=$service_version" \
    --build-arg "RAIJIN_BUILD_REVISION=$build_revision" \
    -t "$release_image" "$install_root"
fi
install -m 0750 "$install_root/scripts/start-runtime.sh" /usr/local/sbin/raijin-start-runtime
install -m 0750 "$install_root/scripts/stop-runtime.sh" /usr/local/sbin/raijin-stop-runtime
install -m 0750 "$install_root/scripts/console-admin.sh" /usr/local/sbin/raijin-console-admin
install -m 0750 "$install_root/scripts/console-auth-preflight.sh" /usr/local/sbin/raijin-console-auth-preflight
install -m 0750 "$install_root/scripts/process-web-bind-request.sh" /usr/local/sbin/raijin-process-web-bind-request
install -m 0750 "$install_root/scripts/process-update-request.sh" /usr/local/sbin/raijin-process-update-request
install -m 0750 "$install_root/scripts/runtime_image_retention.py" /usr/local/sbin/raijin-image-retention
install -m 0750 "$install_root/scripts/maintenance-preflight.sh" /usr/local/sbin/raijin-maintenance-preflight
install -d -m 0750 /var/lib/raijin-data-migration/update-control
printf '%s\n' 1 >/var/lib/raijin-data-migration/update-control/maintenance-protocol-required
chmod 0600 /var/lib/raijin-data-migration/update-control/maintenance-protocol-required
/usr/local/sbin/raijin-maintenance-preflight
install -m 0750 "$install_root/scripts/process-application-log-request.sh" /usr/local/sbin/raijin-process-application-log-request
RAIJIN_IMAGE="$release_image" /usr/local/sbin/raijin-start-runtime

cat >/etc/systemd/system/raijin-data-migration.service <<'EOF'
[Unit]
Description=Raijin Data Migration platform
After=network-online.target
Wants=network-online.target

[Service]
Type=oneshot
RemainAfterExit=yes
ExecStartPre=/usr/local/sbin/raijin-maintenance-preflight
ExecStart=/opt/raijin-data-migration/release/scripts/bootstrap.sh
ExecStop=/usr/local/sbin/raijin-stop-runtime

[Install]
WantedBy=multi-user.target
EOF

systemctl daemon-reload
systemctl enable raijin-data-migration.service

cat >/etc/systemd/system/raijin-web-bind-request.service <<'EOF'
[Unit]
Description=Process a validated RAIJIN console endpoint request
After=raijin-data-migration.service

[Service]
Type=oneshot
ExecStart=/usr/local/sbin/raijin-process-web-bind-request
EOF
cat >/etc/systemd/system/raijin-web-bind-request.timer <<'EOF'
[Unit]
Description=Watch for RAIJIN console endpoint requests

[Timer]
OnBootSec=10
OnUnitActiveSec=5
AccuracySec=1
Persistent=true

[Install]
WantedBy=timers.target
EOF
systemctl daemon-reload
systemctl enable --now raijin-web-bind-request.timer

cat >/etc/systemd/system/raijin-application-log-request.service <<'EOF'
[Unit]
Description=Collect RAIJIN application logs
After=raijin-data-migration.service

[Service]
Type=oneshot
ExecStart=/usr/local/sbin/raijin-process-application-log-request
EOF
cat >/etc/systemd/system/raijin-application-log-request.timer <<'EOF'
[Unit]
Description=Watch for RAIJIN application log requests

[Timer]
OnBootSec=15
OnUnitActiveSec=3
AccuracySec=1
Persistent=true

[Install]
WantedBy=timers.target
EOF
systemctl daemon-reload
systemctl enable --now raijin-application-log-request.timer

cat >/etc/systemd/system/raijin-update-request.service <<'EOF'
[Unit]
Description=Process a validated RAIJIN source update request
After=raijin-data-migration.service network-online.target
Wants=network-online.target

[Service]
Type=oneshot
ExecStart=/usr/local/sbin/raijin-process-update-request
EOF
cat >/etc/systemd/system/raijin-update-request.timer <<'EOF'
[Unit]
Description=Watch for RAIJIN source update requests

[Timer]
OnBootSec=20
OnUnitActiveSec=5
AccuracySec=1
Persistent=true

[Install]
WantedBy=timers.target
EOF
systemctl daemon-reload
systemctl enable --now raijin-update-request.timer

install -m 0750 "$install_root/scripts/backup-postgres-dispatch.sh" /usr/local/sbin/raijin-backup-postgres
install -m 0750 "$install_root/scripts/restore-postgres.sh" /usr/local/sbin/raijin-restore-postgres
install -m 0750 "$install_root/scripts/download-postgres-backup.sh" /usr/local/sbin/raijin-download-postgres-backup
install -m 0750 "$install_root/scripts/recover-backup-execution.sh" /usr/local/sbin/raijin-recover-backup-execution
bash "$install_root/scripts/install-backup-recovery.sh"
install -m 0750 "$install_root/scripts/verify-postgres-backup.sh" /usr/local/sbin/raijin-verify-postgres-backup
install -m 0644 "$install_root/scripts/raijin-backup-postgres.service" /etc/systemd/system/raijin-backup-postgres.service
install -m 0644 "$install_root/scripts/raijin-backup-postgres.timer" /etc/systemd/system/raijin-backup-postgres.timer
systemctl daemon-reload
systemctl enable --now raijin-backup-postgres.timer

install -m 0750 "$install_root/scripts/write-platform-status.sh" /usr/local/sbin/raijin-write-platform-status
cat >/etc/systemd/system/raijin-platform-status.service <<'EOF'
[Unit]
Description=Write S3 to OCI migration platform status
After=raijin-data-migration.service

[Service]
Type=oneshot
ExecStart=/usr/local/sbin/raijin-write-platform-status
EOF
cat >/etc/systemd/system/raijin-platform-status.timer <<'EOF'
[Unit]
Description=Refresh S3 to OCI migration platform status

[Timer]
OnActiveSec=30
OnUnitActiveSec=60
AccuracySec=5
Persistent=true

[Install]
WantedBy=timers.target
EOF
systemctl daemon-reload
systemctl enable raijin-platform-status.timer
systemctl restart raijin-platform-status.timer
/usr/local/sbin/raijin-write-platform-status

bootstrap_complete=true
trap - EXIT
