import os
from pathlib import Path
import subprocess


def test_restore_restarts_writers_if_protective_backup_fails(tmp_path):
    root = tmp_path / 'backups'; root.mkdir()
    archive = root / 'restore.dump'; archive.write_bytes(b'PGDMP')
    bin_dir = tmp_path / 'bin'; bin_dir.mkdir()
    calls = tmp_path / 'calls'
    podman = bin_dir / 'podman'
    podman.write_text('''#!/usr/bin/env bash
set -eu
printf '%s\\n' "$*" >> "$TEST_CALLS"
if [[ "$1" == inspect ]]; then
  case "${@: -1}" in raijin-postgres|raijin-app) echo true;; *) echo false;; esac
elif [[ "$1" == exec && "$*" == *'pg_restore --list'* ]]; then
  exit 0
elif [[ "$1" == stop || "$1" == start ]]; then
  exit 0
else exit 9
fi
'''); podman.chmod(0o755)
    backup = bin_dir / 'backup'; backup.write_text('#!/usr/bin/env bash\nexit 1\n'); backup.chmod(0o755)
    bind = tmp_path / 'web-bind.sh'; bind.write_text('raijin_load_web_bind() { :; }\n')
    script = Path('scripts/restore-postgres.sh').read_text()
    script = script.replace('/var/lib/raijin-data-migration/backups', str(root))
    script = script.replace('source "$install_root/scripts/web-bind.sh"', f'source "{bind}"')
    script = script.replace('/run/lock/raijin-postgres-restore.lock', str(tmp_path / 'restore.lock'))
    script = script.replace('/usr/local/sbin/raijin-backup-postgres', str(backup))
    path = tmp_path / 'restore.sh'; path.write_text(script)
    env = dict(os.environ, PATH=str(bin_dir) + ':' + os.environ['PATH'], TEST_CALLS=str(calls))
    result = subprocess.run(['bash', str(path), '--backup', str(archive), '--confirm-restore'],
                            env=env, capture_output=True, text=True)
    assert result.returncode != 0
    lines = calls.read_text().splitlines()
    assert any(line.startswith('stop ') and 'raijin-app' in line for line in lines)
    assert any(line.startswith('start ') and 'raijin-app' in line for line in lines)
    assert not any('dropdb' in line for line in lines)
    assert 'database' in result.stderr
