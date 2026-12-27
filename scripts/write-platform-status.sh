#!/usr/bin/env bash
set -euo pipefail

runtime_root=/run/raijin-data-migration
status_file="$runtime_root/status.json"
backup_root=/var/lib/raijin-data-migration/backups
mkdir -p "$runtime_root"

unit_state() {
  if systemctl is-active --quiet "$1"; then
    printf 'active'
  else
    printf 'inactive'
  fi
}

container_state() {
  podman inspect --format '{{.State.Status}}' "$1" 2>/dev/null || printf 'absent'
}

latest_backup_json() {
  local pattern=$1 latest_backup_file='' latest_backup=''
  if latest_backup_file=$(find "$backup_root" -maxdepth 1 -type f -name "$pattern" -printf '%T@ %p\n' 2>/dev/null | sort -nr | head -n1); then
    latest_backup=${latest_backup_file#* }
  fi
  if [[ -z "$latest_backup" ]]; then
    printf 'null'
    return
  fi
  printf '{"path":"%s","modified_at":"%s","size_bytes":%s}' \
    "$latest_backup" \
    "$(date -u -r "$latest_backup" +%Y-%m-%dT%H:%M:%SZ)" \
    "$(stat -c %s "$latest_backup")"
}

real_backup_json=$(latest_backup_json 'migration-*.dump')
remote_backup_available=false
if remote_backup_json=$(podman exec -e 'PGOPTIONS=-c statement_timeout=1000' raijin-postgres \
  psql -U migration -d migration -Atqc \
  "SELECT json_build_object('storage','OCI','modified_at',finished_at,'size_bytes',size_bytes,'kind',kind)::text FROM postgres_backup_executions WHERE state='SUCCEEDED' ORDER BY finished_at DESC LIMIT 1" 2>/dev/null); then
  remote_backup_available=true
  if [[ -n "$remote_backup_json" ]]; then real_backup_json=$remote_backup_json; fi
fi
database_bytes=$(podman exec raijin-postgres psql -U migration -d migration -Atqc \
  'SELECT pg_database_size(current_database())' 2>/dev/null | tr -d '[:space:]' || true)
[[ "$database_bytes" =~ ^[0-9]+$ ]] || database_bytes=''
backup_inventory_json=$(python3 /opt/raijin-data-migration/release/scripts/backup-inventory.py "$backup_root" "$database_bytes" 2>/dev/null || printf '{}')
if ! image_retention_json=$(python3 /usr/local/sbin/raijin-image-retention status 2>/dev/null); then
  image_retention_json='{"state":"UNAVAILABLE"}'
fi

# CPU is calculated from consecutive host-wide /proc/stat samples. The status
# timer runs every minute, so this represents VM utilization during the last
# interval rather than container-only consumption.
read -r cpu_total cpu_idle < <(awk '/^cpu / {total=0; for(i=2;i<=NF;i++) total+=$i; print total, $5+$6}' /proc/stat)
cpu_state_file="$runtime_root/cpu-ticks"
cpu_percent=0
if [[ -f "$cpu_state_file" ]]; then
  read -r previous_total previous_idle <"$cpu_state_file" || true
  total_delta=$((cpu_total - ${previous_total:-cpu_total}))
  idle_delta=$((cpu_idle - ${previous_idle:-cpu_idle}))
  if (( total_delta > 0 )); then
    cpu_percent=$(awk -v total="$total_delta" -v idle="$idle_delta" 'BEGIN { printf "%.2f", (total-idle)*100/total }')
  fi
fi
printf '%s %s\n' "$cpu_total" "$cpu_idle" >"$cpu_state_file"
cpu_count=$(getconf _NPROCESSORS_ONLN 2>/dev/null || nproc 2>/dev/null || echo 0)
[[ "$cpu_count" =~ ^[1-9][0-9]*$ ]] || cpu_count=0

memory_total_kb=$(awk '/^MemTotal:/ {print $2}' /proc/meminfo)
memory_available_kb=$(awk '/^MemAvailable:/ {print $2}' /proc/meminfo)
memory_used_kb=$((memory_total_kb - memory_available_kb))
memory_percent=$(awk -v total="$memory_total_kb" -v used="$memory_used_kb" 'BEGIN { printf "%.2f", used*100/total }')

temporary_file=$(mktemp "$runtime_root/status.XXXXXX")
printf '{"available":true,"generated_at":"%s","resources":{"cpu_percent":%s,"cpu_count":%s,"memory_total_bytes":%s,"memory_used_bytes":%s,"memory_percent":%s},"services":{"migration_systemd":"%s","postgres_container":"%s","app_container":"%s","raikou_shin_worker":"%s","raikou_sei_worker":"%s","raikou_ko_worker":"%s","raikou_kai_worker":"%s","raikou_kei_worker":"%s","transfer_worker":"%s","postgres_backup_timer":"%s","platform_status_timer":"%s"},"last_postgres_backups":{"REAL":%s},"postgres_remote_backup_available":%s,"postgres_backup_inventory":%s,"runtime_image_retention":%s}\n' \
  "$(date -u +%Y-%m-%dT%H:%M:%SZ)" \
  "$cpu_percent" \
  "$cpu_count" \
  "$((memory_total_kb * 1024))" \
  "$((memory_used_kb * 1024))" \
  "$memory_percent" \
  "$(unit_state raijin-data-migration.service)" \
  "$(container_state raijin-postgres)" \
  "$(container_state raijin-app)" \
  "$(container_state raijin-raikou-shin)" \
  "$(container_state raijin-raikou-sei)" \
  "$(container_state raijin-raikou-ko)" \
  "$(container_state raijin-raikou-kai)" \
  "$(container_state raijin-raikou-kei)" \
  "$(container_state raijin-transfer-worker)" \
  "$(unit_state raijin-backup-postgres.timer)" \
  "$(unit_state raijin-platform-status.timer)" \
  "$real_backup_json" \
  "$remote_backup_available" \
  "$backup_inventory_json" \
  "$image_retention_json" >"$temporary_file"
chmod 644 "$temporary_file"
mv "$temporary_file" "$status_file"

# Independent, bounded forensic snapshot. An unavailable container/probe must
# not prevent basic host status, log collection or maintenance recovery.
python3 /opt/raijin-data-migration/release/app/diagnostic_host.py \
  "$runtime_root/runtime-diagnostics.json" 2>/dev/null || true

# Keep a small host-pressure timeline for diagnostic bundles.  The web/API
# container has this directory mounted read-only, so this is both safer and
# more representative than asking the browser to infer VM pressure.  It is
# deliberately capped: one sample/minute for two hours is enough to correlate
# console stalls with CPU or memory pressure without becoming a local log.
history_file="$runtime_root/status-history.json"
history_temporary="$(mktemp "$runtime_root/status-history.XXXXXX")"
if python3 - "$status_file" "$history_file" "$history_temporary" <<'PY'
import json, sys
status_path, history_path, output_path = sys.argv[1:]
try:
    history = json.load(open(history_path, encoding="utf-8"))
    if not isinstance(history, list):
        history = []
except Exception:
    history = []
current = json.load(open(status_path, encoding="utf-8"))
try:
    from pathlib import Path
    evidence = json.load(open(str(Path(status_path).with_name('runtime-diagnostics.json')), encoding='utf-8'))
    if evidence.get('generated_at'):
        # Kernel events/clock are in the current snapshot; do not duplicate
        # those same 24h events in all 120 history samples.
        current['container_evidence'] = {key:evidence.get(key) for key in (
            'generated_at','boot_id','uptime_seconds','containers','swap','pressure','postgres')}
except Exception:
    pass
history.append(current)
json.dump(history[-120:], open(output_path, "w", encoding="utf-8"), separators=(",", ":"))
PY
then
  chmod 644 "$history_temporary"
  mv "$history_temporary" "$history_file"
else
  rm -f "$history_temporary"
fi
