#!/usr/bin/env bash
# Sourced by start-runtime AFTER image selection. No source/eval of config.
# Merely deploying a release does not create storage, keys or opt-in markers.
raijin_console_export_mounts() {
  console_export_web=()
  console_export_controller=()
  console_export_native=()
  console_export_native_enabled=0
  local marker=/etc/raijin-data-migration/console-export-storage.enabled
  local native_marker=/etc/raijin-data-migration/console-export-native.enabled
  local store=/var/lib/raijin-data-migration/console-exports
  local key=/etc/raijin-data-migration/console-exports/signing.json
  [[ ! -e "$native_marker" && ! -L "$native_marker" ]] || console_export_native_enabled=1
  if [[ ! -e "$marker" && ! -L "$marker" ]]; then
    [[ "$console_export_native_enabled" == 0 ]] && return 0
    echo 'Native exports require an initialized, explicitly enabled export store.' >&2
    return 2
  fi
  local paths=("$marker" "$store" "$key")
  [[ "$console_export_native_enabled" == 0 ]] || paths+=("$native_marker")
  # Explicit root-owned empty marker, not arbitrary shell/environment input.
  python3 - "${paths[@]}" <<'PY' || return 2
import os
import pathlib
import stat
import sys

try:
    for index, raw in enumerate(sys.argv[1:]):
        path = pathlib.Path(raw)
        for parent in (*reversed(path.parents), path):
            info = parent.lstat()
            if (stat.S_ISLNK(info.st_mode) or info.st_uid != 0 or info.st_mode & 0o022):
                raise ValueError()
        info = path.lstat()
        if index == 1:
            if not stat.S_ISDIR(info.st_mode) or info.st_mode & 0o077:
                raise ValueError()
        elif (not stat.S_ISREG(info.st_mode) or info.st_mode & 0o077
                or index in (0, 3) and info.st_size != 0
                or index == 2 and not 0 < info.st_size <= 512):
            raise ValueError()
except (OSError, ValueError):
    print('Generated export mount opt-in is unsafe or incomplete; no storage was initialized.', file=sys.stderr)
    raise SystemExit(2)
PY
  # Full identity/key/format check inside the actual image, with no network,
  # DB, runtime flags, writable data mount, or automatic host-path creation.
  podman run --rm --network none \
    --mount "type=bind,src=$store,dst=/var/lib/raijin-console-exports,ro=true,relabel=shared" \
    --mount "type=bind,src=$key,dst=/run/secrets/console-export-key.json,ro=true,relabel=shared" \
    "$image" env PYTHONPATH=/app python3 scripts/console-export-storage.py check \
    --store /var/lib/raijin-console-exports --key-file /run/secrets/console-export-key.json >/dev/null || return 2
  local shared=(
    -e RAIJIN_CONSOLE_EXPORT_STORE=/var/lib/raijin-console-exports
    -e RAIJIN_CONSOLE_EXPORT_KEY_FILE=/run/secrets/console-export-key.json
    --mount "type=bind,src=$key,dst=/run/secrets/console-export-key.json,ro=true,relabel=shared"
  )
  console_export_web=( "${shared[@]}" --mount "type=bind,src=$store,dst=/var/lib/raijin-console-exports,ro=true,relabel=shared" )
  console_export_controller=( "${shared[@]}" --mount "type=bind,src=$store,dst=/var/lib/raijin-console-exports,relabel=shared" )
  if [[ "$console_export_native_enabled" == 1 ]]; then
    console_export_web+=( -e RAIJIN_CONSOLE_EXPORT_NATIVE_REQUIRED=1 )
    console_export_native=( "${console_export_controller[@]}" -e RAIJIN_CONSOLE_EXPORT_NATIVE_ENABLED=1 )
    # Fixed allowlist, not eval/source or arbitrary container options. The
    # service validates supplied limits before loading its database engine.
    local suffix setting
    for suffix in RATE_BYTES_PER_SECOND BATCH_ROWS LIFETIME_SECONDS STATEMENT_MS LOCK_MS IDLE_MS PHASE_SECONDS POLL_SECONDS IDLE_SECONDS; do
      setting="RAIJIN_CONSOLE_EXPORT_NATIVE_$suffix"
      [[ ! -v "$setting" ]] || console_export_native+=( -e "$setting=${!setting}" )
    done
  fi
}
