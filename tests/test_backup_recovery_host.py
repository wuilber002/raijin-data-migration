import os
from pathlib import Path
import re
import subprocess


def test_assisted_recovery_requires_exact_preview_and_no_active_process(tmp_path):
    root = tmp_path / 'raijin'
    for name in ('backup-control', 'backup-staging', 'update-control'):
        (root / name).mkdir(parents=True)
    bin_dir = tmp_path / 'bin'; bin_dir.mkdir()
    podman = bin_dir / 'podman'
    podman.write_text('''#!/usr/bin/env bash
set -eu
if [[ "$*" == *'inspect raijin-app'* ]]; then
  echo localhost/raijin-data-migration:version
elif [[ "$*" == *'scripts/backup-control.py inspect'* ]]; then
  echo '{"id":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","kind":"daily","state":"UPLOADING","configuration_revision":1,"started_at":"2020-01-01T00:00:00+00:00"}'
elif [[ "$*" == *'scripts/backup-control.py fail'* ]]; then
  touch "$TEST_MARKER"; echo FAILED
elif [[ "$*" == 'ps '* ]]; then
  [[ "$TEST_BUSY" == 1 ]] && echo container-id || true
elif [[ "$*" == *'psql'* ]]; then
  [[ "$*" == *'raijin_backup_'* ]] || exit 2
  [[ "${TEST_DUMP_BUSY:-0}" == 1 ]] && echo 1 || echo 0
else exit 2
fi
''')
    podman.chmod(0o755)
    script = Path('scripts/recover-backup-execution.sh').read_text().replace(
        '/var/lib/raijin-data-migration/', str(root) + '/')
    path = tmp_path / 'recover.sh'; path.write_text(script)
    marker = tmp_path / 'failed-marker'
    env = dict(os.environ, PATH=str(bin_dir) + ':' + os.environ['PATH'], TEST_BUSY='0', TEST_MARKER=str(marker))
    base = ['bash', str(path), '--execution-id', 'a' * 32, '--owner-stopped-at', '2020-01-02T00:00:00+00:00']
    preview = subprocess.run(base, env=env, capture_output=True, text=True)
    assert preview.returncode == 0, preview.stderr
    digest = re.search(r'CONFIRM: ([0-9a-f]{64})', preview.stdout).group(1)
    assert not marker.exists()
    wrong = subprocess.run(base + ['--apply', '--confirm', 'f' * 64], env=env, capture_output=True, text=True)
    assert wrong.returncode != 0 and not marker.exists()
    busy = subprocess.run(base + ['--apply', '--confirm', digest], env=env | {'TEST_BUSY':'1'}, capture_output=True, text=True)
    assert busy.returncode != 0 and not marker.exists()
    dump_busy = subprocess.run(base + ['--apply', '--confirm', digest], env=env | {'TEST_DUMP_BUSY':'1'}, capture_output=True, text=True)
    assert dump_busy.returncode != 0 and not marker.exists()
    applied = subprocess.run(base + ['--apply', '--confirm', digest], env=env, capture_output=True, text=True)
    assert applied.returncode == 0, applied.stderr
    assert marker.exists()
