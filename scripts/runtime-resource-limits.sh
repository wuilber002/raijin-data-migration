#!/usr/bin/env bash
# Source only. Budgets are derived from host capacity, never from the web UI.
raijin_resource_limits() {
  local role="$1" building="${2:-false}" document
  local options=()
  [[ "$building" != true ]] || options+=(--building)
  document="$(PYTHONPATH="$install_root" python3 -m app.host_resources budgets --role "$role" "${options[@]}")" || {
    echo "Cannot validate finite Raijin service budgets; no unlimited fallback is permitted." >&2
    return 1
  }
  # mapfile alone hides the process-substitution exit code. A strict length
  # check also rejects errors, empty output and malformed helper responses.
  mapfile -t raijin_resource_arguments < <(python3 -c '
import json,math,sys
value=json.loads(sys.argv[1])
if not isinstance(value,list) or not all(isinstance(item,str) and "\n" not in item for item in value):
    raise SystemExit(2)
building=sys.argv[2]=="true"
flags=["--memory","--memory-swap","--cpu-period","--cpu-quota"] if building else ["--memory","--memory-swap","--cpus"]
if value[::2]!=flags or len(value)!=2*len(flags):raise SystemExit(2)
memory,swap=int(value[1]),int(value[3])
if memory<64*1024**2 or swap!=memory+(1024**2 if building else 0):raise SystemExit(2)
if building:
    if int(value[5])!=100000 or int(value[7])<1000:raise SystemExit(2)
elif not math.isfinite(float(value[5])) or float(value[5])<=0:raise SystemExit(2)
print("\n".join(value))' "$document" "$building")
  local expected=6
  [[ "$building" != true ]] || expected=8
  [[ "${#raijin_resource_arguments[@]}" == "$expected" ]] || {
    echo "Invalid Raijin resource arguments; refusing an unlimited service." >&2
    return 1
  }
}

raijin_verify_resource_limits() {
  local container="$1" role="$2" process_id
  if process_id="$(timeout --signal=TERM --kill-after=2 10 podman inspect --format '{{.State.Pid}}' "$container")" \
      && [[ "$process_id" =~ ^[1-9][0-9]*$ ]] \
      && timeout --signal=TERM --kill-after=2 10 env PYTHONPATH="$install_root" \
           python3 -m app.host_resources verify --role "$role" --pid "$process_id"; then
    return 0
  fi
  echo "Kernel resource limits not confirmed for $container; stopping this service, not continuing unlimited." >&2
  timeout --signal=TERM --kill-after=2 15 podman stop --time 10 "$container" >/dev/null || true
  return 1
}
