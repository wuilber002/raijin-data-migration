#!/usr/bin/env bash
# Export application logs through a constrained, root-owned channel.
set -euo pipefail

control_root=/var/lib/raijin-data-migration/application-log-control
request="$control_root/request.json"
result="$control_root/result.json"
output="$control_root/application.log"
truncated=false
full_export=false
mkdir -p "$control_root"
chmod 0750 "$control_root"
[[ -s "$request" ]] || exit 0
mv "$request" "$request.processing"

finish() {
  local status="$1" message="$2" from="${3:-}" until="${4:-}" component="${5:-all}" level="${6:-all}"
  python3 - "$status" "$message" "$from" "$until" "$component" "$level" "$truncated" "$full_export" >"$result.tmp" <<'PY'
import datetime as dt, json, sys
print(json.dumps({"status":sys.argv[1],"message":sys.argv[2],"from":sys.argv[3],"until":sys.argv[4],"component":sys.argv[5],"level":sys.argv[6],"truncated":sys.argv[7] == "true","full_export":sys.argv[8] == "true","collected_at":dt.datetime.now(dt.timezone.utc).isoformat()}))
PY
  chmod 0640 "$result.tmp"; mv "$result.tmp" "$result"; rm -f "$request.processing"
  [[ -z "${temporary:-}" ]] || rm -f "$temporary" "$temporary.trimmed"
}
trap 'finish FAILED "The host could not collect application logs."' ERR

readarray -t range < <(python3 - "$request.processing" <<'PY'
import datetime as dt, json, sys
try:
    value=json.load(open(sys.argv[1], encoding="utf-8"))
    start=dt.datetime.fromisoformat(str(value["from"]).replace("Z", "+00:00"))
    end=dt.datetime.fromisoformat(str(value["until"]).replace("Z", "+00:00"))
    now=dt.datetime.now(dt.timezone.utc)
    if start.tzinfo is None or end.tzinfo is None or start >= end or end > now + dt.timedelta(minutes=1) or end-start > dt.timedelta(days=7): raise ValueError()
    print(start.astimezone(dt.timezone.utc).isoformat())
    print(end.astimezone(dt.timezone.utc).isoformat())
    print(f"@{start.timestamp():.6f}")
    print(f"@{end.timestamp():.6f}")
    component=str(value.get("component", "all")).strip().lower()
    if component not in {"all", "app", "controller", "restore", "discovery", "audit", "transfer", "statistics", "runtime"}: raise ValueError()
    print(component)
    level=str(value.get("level", "all")).strip().lower()
    if level not in {"all", "debug", "info", "warning", "error", "critical"}: raise ValueError()
    print(level)
    full_export=value.get("full_export", False)
    if not isinstance(full_export, bool): raise ValueError()
    print("true" if full_export else "false")
except Exception: raise SystemExit(2)
PY
)
[[ ${#range[@]} -eq 7 ]] || { finish REJECTED "Invalid log interval."; exit 0; }
from="${range[0]}"; until="${range[1]}"; journal_from="${range[2]}"; journal_until="${range[3]}"
component="${range[4]}"; level="${range[5]}"; full_export="${range[6]}"
if [[ "$full_export" == true ]]; then
  result="$control_root/bundle-result.json"
  output="$control_root/bundle.log"
fi
temporary="$(mktemp "$control_root/application.log.XXXXXX")"
filter_by_level() {
  case "$level" in
    all) cat ;;
    debug) grep -Ei '(^|[^[:alpha:]])DEBUG([^[:alpha:]]|$)' || true ;;
    info) grep -Ei '(^|[^[:alpha:]])INFO([^[:alpha:]]|$)' || true ;;
    warning) grep -Ei '(^|[^[:alpha:]])WARN(ING)?([^[:alpha:]]|$)' || true ;;
    error) grep -Ei '(^|[^[:alpha:]])(ERROR|ERR)([^[:alpha:]]|$)|exception|traceback' || true ;;
    critical) grep -Ei '(^|[^[:alpha:]])(CRITICAL|FATAL)([^[:alpha:]]|$)' || true ;;
  esac
}
{
  printf 'RAIJIN %s %s logs: %s to %s\n\n' "$component" "$level" "$from" "$until"
  declare -A containers=([app]=raijin-app [controller]=raijin-raikou-shin [restore]=raijin-raikou-sei [discovery]=raijin-raikou-ko [audit]=raijin-raikou-kai [transfer]=raijin-transfer-worker [statistics]=raijin-raikou-kei)
  selected=()
  if [[ "$component" == all ]]; then selected=("${containers[@]}"); elif [[ "$component" != runtime ]]; then selected=("${containers[$component]}"); fi
  for container in "${selected[@]}"; do
    podman container exists "$container" 2>/dev/null || continue
    printf '\n===== %s =====\n' "$container"
    if [[ "$full_export" == true ]]; then
      podman logs --timestamps --since "$from" --until "$until" "$container" 2>&1 || exit 1
    else
      podman logs --timestamps --since "$from" --until "$until" "$container" 2>&1 || true
    fi
  done
  if [[ "$component" == all || "$component" == runtime ]]; then
    printf '\n===== raijin-data-migration.service =====\n'
    if [[ "$full_export" == true ]]; then
      journalctl --no-pager --output=short-iso --since "$journal_from" --until "$journal_until" -u raijin-data-migration.service 2>&1 || exit 1
    else
      journalctl --no-pager --output=short-iso --since "$journal_from" --until "$journal_until" -u raijin-data-migration.service 2>&1 || true
    fi
  fi
# The UI preview is bounded; a diagnostic bundle must retain the full interval.
} | sed -E \
  -e 's/((password|secret|token|authorization)[=:][[:space:]]*)[^[:space:],}]+/\1[REDACTED]/Ig' \
  -e 's#https://[^[:space:]]*/p/[^[:space:]]+#[OCI PAR REDACTED]#g' | filter_by_level |
  if [[ "$full_export" == true ]]; then cat; else tail -c 4194305; fi >"$temporary"
if [[ "$full_export" != true && $(wc -c < "$temporary") -gt 4194304 ]]; then
  tail -c 4194304 "$temporary" >"$temporary.trimmed"
  mv "$temporary.trimmed" "$temporary"
  truncated=true
fi
chmod 0640 "$temporary"; mv "$temporary" "$output"
finish SUCCEEDED "Application logs collected." "$from" "$until" "$component" "$level"
