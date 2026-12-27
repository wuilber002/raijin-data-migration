#!/usr/bin/env bash
set -euo pipefail

install_root=/opt/raijin-data-migration/release
secret_root=/etc/raijin-data-migration/secrets
runtime_root=/run/raijin-data-migration
web_bind_control_root=/var/lib/raijin-data-migration/web-bind-control
update_control_root=/var/lib/raijin-data-migration/update-control
application_log_control_root=/var/lib/raijin-data-migration/application-log-control
oci_runtime_config=/etc/raijin-data-migration/oci-runtime.json
image="${RAIJIN_IMAGE:-localhost/raijin-data-migration:latest}"
network=raijin-data-migration
runtime_component="${RAIJIN_RUNTIME_COMPONENT:-full}"
source "$install_root/scripts/runtime-resource-limits.sh"
raijin_resource_limits web
web_resource_arguments=("${raijin_resource_arguments[@]}")
raijin_resource_limits export
export_resource_arguments=("${raijin_resource_arguments[@]}")
[[ "$runtime_component" == full || "$runtime_component" == web || "$runtime_component" == controller || "$runtime_component" == restore || "$runtime_component" == discovery || "$runtime_component" == audit || "$runtime_component" == transfer ]] || {
  echo "RAIJIN_RUNTIME_COMPONENT must be full, web, or controller" >&2
  exit 2
}

# Generated exports are an explicit deployment opt-in, independent from DB
# enrollment. Default deployments add no mounts/envs or initialization work.
console_export_web=()
console_export_controller=()
console_export_native=()
console_export_native_enabled=0
if [[ "$runtime_component" == full || "$runtime_component" == web || "$runtime_component" == controller ]]; then
  source "$install_root/scripts/console-export-mounts.sh"
  raijin_console_export_mounts
fi

# The log collector and console exchange only bounded request/result files in
# this root. Ensure a release that introduces the mount can start on an
# existing host before the collector timer has had a chance to create it.
install -d -m 0750 "$application_log_control_root"

# The web console is loopback-only by default. Operators can persist a
# different host interface/port in /etc/raijin-data-migration/web-bind.env.
# See scripts/web-bind.sh for validation and supported values.
# shellcheck source=web-bind.sh
source "$install_root/scripts/web-bind.sh"
raijin_load_web_bind
source "$install_root/scripts/console-auth-lifecycle.sh"
# Older release directories can be used by the pre-auth update workflow. Keep
# their launcher usable with the compatibility-safe disabled defaults.
if [[ -r "$install_root/scripts/web-auth.sh" ]]; then
  # shellcheck source=web-auth.sh
  source "$install_root/scripts/web-auth.sh"
  raijin_load_web_auth
else
  RAIJIN_WEB_AUTH_MODE=disabled
  RAIJIN_WEB_EXTERNAL_HTTPS=false
  RAIJIN_WEB_AUTH_TRUSTED_PROXY_CIDRS=
  RAIJIN_WEB_AUTH_SESSION_IDLE_MINUTES=30
  RAIJIN_WEB_AUTH_SESSION_ABSOLUTE_MINUTES=720
  RAIJIN_WEB_AUTH_BOOTSTRAP_USERNAME=admin
fi

console_auth_lifecycle=READY
if [[ "$RAIJIN_WEB_AUTH_MODE" == local ]]; then
  console_auth_lifecycle="$(raijin_console_auth_lifecycle_state)"
  if [[ "$console_auth_lifecycle" == BOOTSTRAP_REQUIRED ]]; then
    # The first administrator credential is intentionally local-only even if
    # web-bind.env already asks for a public/private interface.
    raijin_force_loopback_web_bind "$RAIJIN_WEB_BIND_PORT"
  elif [[ -e "$secret_root/console_bootstrap_password" ]]; then
    # A completed bootstrap cannot expose a host interface until the temporary
    # local bootstrap file has been retired by the administrator.
    echo "Console bootstrap file is still present; keeping the web bind on 127.0.0.1." >&2
    raijin_force_loopback_web_bind "$RAIJIN_WEB_BIND_PORT"
  fi
fi

web_auth_environment=(
  -e "RAIJIN_WEB_BIND_HOST=$RAIJIN_WEB_BIND_HOST"
  -e "RAIJIN_WEB_BIND_PORT=$RAIJIN_WEB_BIND_PORT"
  -e "RAIJIN_WEB_TRANSPORT=$RAIJIN_WEB_TRANSPORT"
  -e "RAIJIN_WEB_TRUSTED_UPSTREAM_IPS=$RAIJIN_WEB_TRUSTED_UPSTREAM_IPS"
  -e "RAIJIN_WEB_AUTH_MODE=$RAIJIN_WEB_AUTH_MODE"
  -e "RAIJIN_WEB_AUTH_SESSION_IDLE_MINUTES=$RAIJIN_WEB_AUTH_SESSION_IDLE_MINUTES"
  -e "RAIJIN_WEB_AUTH_SESSION_ABSOLUTE_MINUTES=$RAIJIN_WEB_AUTH_SESSION_ABSOLUTE_MINUTES"
  -e "RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED=$([[ "$console_auth_lifecycle" == BOOTSTRAP_REQUIRED ]] && echo true || echo false)"
  -e "RAIJIN_WEB_AUTH_BOOTSTRAP_USERNAME=$RAIJIN_WEB_AUTH_BOOTSTRAP_USERNAME"
)

# The endpoint configuration is authoritative for transport security.  An
# HTTP publication is accepted only from its TLS terminator, which is also the
# only peer permitted to supply forwarded client headers.
if [[ "$RAIJIN_WEB_TRANSPORT" == https ]]; then
  web_auth_environment+=( -e RAIJIN_WEB_EXTERNAL_HTTPS=true -e RAIJIN_WEB_AUTH_TRUSTED_PROXY_CIDRS= )
elif [[ -n "$RAIJIN_WEB_TRUSTED_UPSTREAM_IPS" ]]; then
  web_auth_environment+=( -e RAIJIN_WEB_EXTERNAL_HTTPS=true -e "RAIJIN_WEB_AUTH_TRUSTED_PROXY_CIDRS=$RAIJIN_WEB_TRUSTED_UPSTREAM_IPS" )
else
  web_auth_environment+=( -e "RAIJIN_WEB_EXTERNAL_HTTPS=$RAIJIN_WEB_EXTERNAL_HTTPS" -e "RAIJIN_WEB_AUTH_TRUSTED_PROXY_CIDRS=$RAIJIN_WEB_AUTH_TRUSTED_PROXY_CIDRS" )
fi

web_server_command=()
web_tls_mounts=()
if [[ "$RAIJIN_WEB_TRANSPORT" == https ]]; then
  web_tls_root=/etc/raijin-data-migration/web-tls
  [[ -s "$web_tls_root/cert.pem" && -s "$web_tls_root/key.pem" ]] || {
    echo "HTTPS console publication requires host TLS certificate material" >&2; exit 2;
  }
  web_tls_mounts+=( -v "$web_tls_root:/run/web-tls:ro,z" )
  web_server_command=(uvicorn app.main:app --host 0.0.0.0 --port 8080 --ssl-certfile /run/web-tls/cert.pem --ssl-keyfile /run/web-tls/key.pem)
fi

web_probe() {
  local body
  if [[ "$RAIJIN_WEB_TRANSPORT" == https ]]; then
    body="$(curl --max-time 5 --insecure --fail --silent "$RAIJIN_WEB_BIND_PROBE_URL/healthz")" || return 1
  else
    body="$(curl --max-time 5 --fail --silent "$RAIJIN_WEB_BIND_PROBE_URL/healthz")" || return 1
  fi
  python3 -c 'import json,sys; value=json.loads(sys.argv[1]); sys.exit(0 if value.get("status")=="ok" and value.get("revision")==sys.argv[2] else 1)' "$body" "$image_revision"
}

worker_heartbeat_ready() {
  local heartbeat_file="$1" expected_role="$2"
  [[ -s "$heartbeat_file" ]] || return 1
  local container="raijin-$expected_role"
  [[ "$expected_role" == raiju ]] && container=raijin-transfer-worker
  [[ "$(podman inspect --format '{{.State.Running}}' "$container" 2>/dev/null)" == true ]] || return 1
  PYTHONPATH="$install_root" python3 - "$heartbeat_file" "$expected_role" "$image_revision" <<'PY'
import sys
from app.update_readiness import heartbeat_ready
raise SystemExit(0 if heartbeat_ready(*sys.argv[1:]) else 1)
PY
}

image_revision="$(podman image inspect --format '{{range .Config.Env}}{{println .}}{{end}}' "$image" | sed -n 's/^RAIJIN_BUILD_REVISION=//p')"
[[ -n "$image_revision" && "$image_revision" != *$'\n'* ]] || { echo "Image has no unambiguous build revision" >&2; exit 1; }

# Optional UI evidence only. A normal startup or rollback must not overwrite
# another update's evidence, and a telemetry failure must never block startup.
runtime_progress_enabled="$(python3 - "$update_control_root/result.json" "$image_revision" <<'PY' || true
import json, re, sys
try:
    with open(sys.argv[1], encoding='utf-8') as source:
        raw = source.read(32769)
    if len(raw) > 32768:
        raise ValueError('Update result too large')
    data = json.loads(raw)
    if (data.get('state') == 'VERIFYING' and data.get('available_revision') == sys.argv[2]
            and re.fullmatch(r'[0-9a-f]{32}', str(data.get('request_id') or ''))):
        print('1')
except (OSError, ValueError, AttributeError):
    pass
PY
)"
runtime_progress() {
  [[ "$runtime_progress_enabled" == 1 ]] || return 0
  PYTHONPATH="$install_root" python3 -m app.update_runtime_progress "$update_control_root" "$image_revision" \
    "$runtime_component" "$console_export_native_enabled" "$@" >/dev/null 2>&1 || true
}
runtime_progress_exit() {
  local result="$1"
  if (( result != 0 )); then runtime_progress fail-current; fi
}
runtime_progress init
trap 'runtime_progress_exit "$?"' EXIT

web_auth_secret_mounts=()
if [[ "$RAIJIN_WEB_AUTH_MODE" == local && "$console_auth_lifecycle" == BOOTSTRAP_REQUIRED ]]; then
  [[ -s "$secret_root/console_bootstrap_password" ]] || {
    echo "Local web authentication requires console_bootstrap_password" >&2
    exit 2
  }
  web_auth_environment+=( -e RAIJIN_WEB_AUTH_BOOTSTRAP_PASSWORD_FILE=/run/secrets/console_bootstrap_password )
  web_auth_secret_mounts+=( -v "$secret_root/console_bootstrap_password:/run/secrets/console_bootstrap_password:ro,z" )
fi

# Raijin has one production runtime. separado is a separate provider project and
# is never started by this launcher.
    runtime_progress start database-startup
    echo "Applying database migrations before API startup; legacy data repairs may take several minutes."
    previous_schema="$(podman exec raijin-postgres psql -U migration -d migration -Atc 'SELECT coalesce(max(version),0) FROM raijin_schema_revisions' 2>/dev/null || true)"
    podman run --rm --network "$network" \
      "${web_resource_arguments[@]}" \
      -e DATABASE_URL=postgresql+psycopg://migration@postgres:5432/migration \
      -e POSTGRES_PASSWORD_FILE=/run/secrets/postgres_password \
      -v "$secret_root/postgres_password:/run/secrets/postgres_password:ro,z" \
      "$image" env PYTHONPATH=/app python3 scripts/migrate-production.py
    echo "Database migrations completed; starting requested runtime components."
    # Bootstrap of the barrier itself: older executors cannot acknowledge it.
    # The supervised CLI runbook stops those executors before this launcher.
    # A pre-protocol, new or unidentifiable database comes up HELD. An unknown
    # baseline must never silently authorize processing after migration.
    if [[ ! "$previous_schema" =~ ^[0-9]+$ ]] || (( previous_schema < 19 )); then
      podman run --rm --network "$network" \
        "${web_resource_arguments[@]}" \
        -e DATABASE_URL=postgresql+psycopg://migration@postgres:5432/migration \
        -e POSTGRES_PASSWORD_FILE=/run/secrets/postgres_password \
        -v "$secret_root/postgres_password:/run/secrets/postgres_password:ro,z" \
        "$image" env PYTHONPATH=/app python3 scripts/maintenance-control.py enter --confirm
    fi
    runtime_progress complete database-startup
    if [[ "$runtime_component" == full || "$runtime_component" == web ]]; then
      runtime_progress start api-startup
      restart_context=()
      if [[ -r /run/raijin-manual-restart.json && "$runtime_component" == full ]]; then
        restart_context+=(-e "RAIJIN_MANUAL_RESTART=$(</run/raijin-manual-restart.json)")
      fi
      if [[ -r /proc/sys/kernel/random/boot_id ]]; then
        restart_context+=(-e "RAIJIN_HOST_BOOT_ID=$(</proc/sys/kernel/random/boot_id)")
      fi
      podman run -d --name raijin-app --replace --restart unless-stopped \
      "${restart_context[@]}" \
      -e RAIJIN_MANAGED_WEB=1 \
      "${web_resource_arguments[@]}" \
      --network "$network" -p "$RAIJIN_WEB_BIND_PUBLISH" \
 \
      -e DATABASE_URL=postgresql+psycopg://migration@postgres:5432/migration \
      -e POSTGRES_PASSWORD_FILE=/run/secrets/postgres_password \
      "${web_auth_environment[@]}" \
      "${web_auth_secret_mounts[@]}" \
      "${console_export_web[@]}" \
      -e OCI_RUNTIME_CONFIG_FILE=/run/oci-runtime/oci-runtime.json \
      -e RAIJIN_WEB_BIND_REQUEST_FILE=/run/web-bind-control/request.json \
      -e RAIJIN_WEB_BIND_RESULT_FILE=/run/web-bind-control/result.json \
      -e RAIJIN_UPDATE_REQUEST_FILE=/run/update-control/request.json \
      -e RAIJIN_UPDATE_RESULT_FILE=/run/update-control/result.json \
      -e RAIJIN_APPLICATION_LOG_REQUEST_FILE=/run/application-log-control/request.json \
      -e RAIJIN_APPLICATION_LOG_RESULT_FILE=/run/application-log-control/result.json \
      -v "$secret_root/postgres_password:/run/secrets/postgres_password:ro,z" \
      -v "$runtime_root:/run/platform-status:ro,z" \
      -v "$web_bind_control_root:/run/web-bind-control:rw,z" \
      -v "$update_control_root:/run/update-control:rw,z" \
      -v "$application_log_control_root:/run/application-log-control:rw,z" \
      -v "$oci_runtime_config:/run/oci-runtime/oci-runtime.json:ro,z" \
      "${web_tls_mounts[@]}" \
        "$image" "${web_server_command[@]}"
      raijin_verify_resource_limits raijin-app web
      for attempt in $(seq 1 30); do
        web_probe >/dev/null && break
        [[ "$attempt" -lt 30 ]] || { echo "REAL API did not become healthy" >&2; exit 1; }
        sleep 2
      done
      runtime_progress complete api-startup
      if [[ "$runtime_component" == full ]]; then
        # Upgrade host-side dispatcher and schedule together with the full
        # runtime. Dispatcher is release-aware for rollback safety.
        # Replace the updater atomically: the previous revision may still be
        # executing from the old inode during this controlled restart.
        update_install_tmp="/usr/local/sbin/.raijin-process-update-request.$$"
        install -m 0750 "$install_root/scripts/process-update-request.sh" "$update_install_tmp"
        mv -f -- "$update_install_tmp" /usr/local/sbin/raijin-process-update-request
        install -m 0750 "$install_root/scripts/backup-postgres-dispatch.sh" /usr/local/sbin/raijin-backup-postgres
        install -m 0750 "$install_root/scripts/restore-postgres.sh" /usr/local/sbin/raijin-restore-postgres
        install -m 0750 "$install_root/scripts/download-postgres-backup.sh" /usr/local/sbin/raijin-download-postgres-backup
        install -m 0750 "$install_root/scripts/recover-backup-execution.sh" /usr/local/sbin/raijin-recover-backup-execution
        status_install_tmp="/usr/local/sbin/.raijin-write-platform-status.$$"
        install -m 0750 "$install_root/scripts/write-platform-status.sh" "$status_install_tmp"
        mv -f -- "$status_install_tmp" /usr/local/sbin/raijin-write-platform-status
        bash "$install_root/scripts/install-backup-recovery.sh"
        install -m 0644 "$install_root/scripts/raijin-backup-postgres.service" /etc/systemd/system/raijin-backup-postgres.service
        install -m 0644 "$install_root/scripts/raijin-backup-postgres.timer" /etc/systemd/system/raijin-backup-postgres.timer
        systemctl daemon-reload
        systemctl enable raijin-backup-postgres.timer
        systemctl restart raijin-backup-postgres.timer
      fi
    fi
    # A Phase 2 WEB_UI_ONLY update replaces precisely this independently
    # health-checked web/API container. The durable worker containers retain
    # their existing image and continue their in-flight work.
    [[ "$runtime_component" == web ]] && exit 0
    runtime_progress start workers-startup
    worker_roles=(raikou-shin raikou-sei raikou-ko raikou-kai raiju raikou-kei)
    case "$runtime_component" in
      controller) worker_roles=(raikou-shin) ;;
      restore) worker_roles=(raikou-sei) ;;
      discovery) worker_roles=(raikou-ko) ;;
      audit) worker_roles=(raikou-kai) ;;
      transfer) worker_roles=(raiju) ;;
    esac
    for worker_role in "${worker_roles[@]}"; do
      container="raijin-${worker_role}"
      [[ "$worker_role" == raiju ]] && container=raijin-transfer-worker
      rm -f "$runtime_root/${worker_role}.json"
      worker_command=(python3 -m app.component_worker)
      worker_runtime=(-e "RAIJIN_COMPONENT_HEARTBEAT_FILE=/run/platform-status/${worker_role}.json" -v "$runtime_root:/run/platform-status:rw,z")
      if [[ "$worker_role" == raikou-shin ]]; then
        worker_command=(python3 -m app.controller_worker)
        worker_runtime+=("${console_export_controller[@]}")
      elif [[ "$worker_role" == raikou-kei ]]; then
        worker_command=(python3 -m app.statistics_worker)
        worker_runtime+=(
          -e "RAIJIN_CONSOLE_READ_BATCH_SIZE=${RAIJIN_CONSOLE_READ_BATCH_SIZE-200}"
          -e "RAIJIN_CONSOLE_READ_MAX_BATCH_SIZE=${RAIJIN_CONSOLE_READ_MAX_BATCH_SIZE-1000}"
          -e "RAIJIN_CONSOLE_READ_BUDGET_SECONDS=${RAIJIN_CONSOLE_READ_BUDGET_SECONDS-2}"
          -e "RAIJIN_CONSOLE_READ_IDLE_SECONDS=${RAIJIN_CONSOLE_READ_IDLE_SECONDS-5}"
        )
      elif [[ "$worker_role" == raikou-sei ]]; then
        worker_command=(python3 -m app.restore_worker)
      elif [[ "$worker_role" == raikou-ko ]]; then
        worker_command=(python3 -m app.discovery_worker)
      elif [[ "$worker_role" == raikou-kai ]]; then
        worker_command=(python3 -m app.audit_worker)
      elif [[ "$worker_role" == raiju ]]; then
        worker_command=(python3 -m app.transfer_worker)
      fi
      case "$worker_role" in
        raikou-shin) resource_role=controller ;;
        raikou-kei) resource_role=statistics ;;
        raikou-sei) resource_role=restore ;;
        raikou-ko) resource_role=discovery ;;
        raikou-kai) resource_role=audit ;;
        raiju) resource_role=transfer ;;
      esac
      if [[ "$worker_role" != raikou-kei ]]; then
        worker_runtime+=(
          -e OCI_RUNTIME_CONFIG_FILE=/run/oci-runtime/oci-runtime.json
          -v "$oci_runtime_config:/run/oci-runtime/oci-runtime.json:ro,z"
        )
      fi
      raijin_resource_limits "$resource_role"
      podman run -d --name "$container" --replace --restart unless-stopped \
        "${raijin_resource_arguments[@]}" \
        --stop-timeout 120 \
        --network "$network" \
        -e "RAIJIN_WORKER_ID=${worker_role}-vm" -e "RAIJIN_WORKER_ROLE=$worker_role" \
 \
        -e DATABASE_URL=postgresql+psycopg://migration@postgres:5432/migration \
        -e POSTGRES_PASSWORD_FILE=/run/secrets/postgres_password \
        -v "$secret_root/postgres_password:/run/secrets/postgres_password:ro,z" \
        "${worker_runtime[@]}" \
        "$image" "${worker_command[@]}"
      raijin_verify_resource_limits "$container" "$resource_role"
    done
    if [[ "$runtime_component" == full && "$console_export_native_enabled" == 1 ]]; then
      # Optional, separate read-only-data exporter. No cloud credential/config
      # mount, host port or Root consolidator duty. Same immutable release image.
      podman run -d --name raijin-console-detailed-export --replace --restart unless-stopped \
        --stop-timeout 120 --pids-limit 128 "${export_resource_arguments[@]}" \
        --network "$network" \
        -e DATABASE_URL=postgresql+psycopg://migration@postgres:5432/migration \
        -e POSTGRES_PASSWORD_FILE=/run/secrets/postgres_password \
        -e RAIJIN_COMPONENT_HEARTBEAT_FILE=/run/platform-status/console-detailed-export.json \
        -v "$secret_root/postgres_password:/run/secrets/postgres_password:ro,z" \
        -v "$runtime_root:/run/platform-status:rw,z" \
        "${console_export_native[@]}" \
        "$image" python3 -m app.console_export_pg_supervisor
      raijin_verify_resource_limits raijin-console-detailed-export export
      # Remove AFTER replacement: an old process cannot rewrite a fresh READY
      # file between its removal and the replacement. New process pulses in 5s.
      rm -f "$runtime_root/console-detailed-export.json"
      worker_roles+=(console-detailed-export)
    fi
    runtime_progress complete workers-startup
    for worker_role in "${worker_roles[@]}"; do
      runtime_progress start "heartbeat:${worker_role}"
      # The controller's first reconciliation may inspect a large durable
      # backlog. Keep the readiness requirement, but do not tear down the
      # entire platform after the generic 30-second worker window.
      ready_attempts=30
      [[ "$worker_role" == raikou-shin ]] && ready_attempts=300
      for attempt in $(seq 1 "$ready_attempts"); do
        worker_heartbeat_ready "$runtime_root/${worker_role}.json" "$worker_role" && break
        [[ "$attempt" -lt "$ready_attempts" ]] || { echo "${worker_role} did not become ready" >&2; exit 1; }
        sleep 1
      done
      runtime_progress complete "heartbeat:${worker_role}"
    done
