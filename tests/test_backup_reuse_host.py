"""Exercise the actual host decision with a deterministic Podman boundary."""
import json
import os
from pathlib import Path
import subprocess

import pytest


@pytest.mark.parametrize('mode', ['ok', 'changed', 'missing', 'bad-oci', 'bad-wal', 'rolling', 'empty', 'different-id'])
def test_only_complete_double_check_skips_dump(tmp_path, mode):
    root = tmp_path / 'state'
    control = root / 'backup-control'
    control.mkdir(parents=True)
    scripts = tmp_path / 'scripts'
    scripts.mkdir()
    if mode == 'different-id':
        (tmp_path / 'app').mkdir()
        (tmp_path / 'app' / 'backup_reuse_wal.py').write_text(
            "import sys\nprint(('9' if '0/180' in sys.stdin.read() else '1') * 32)\n")
    else:
        (tmp_path / 'app').symlink_to(Path('app').resolve())
    script = scripts / 'backup-postgres-oci.sh'
    script.write_text(Path('scripts/backup-postgres-oci.sh').read_text().replace(
        '/var/lib/raijin-data-migration/', str(root) + '/'))
    receipt = dict(execution='1'*32, lsn='0/100', timeline=1, allowed=['1663/42/987'])
    if mode != 'missing':
        (control / 'update-window.json').write_text(json.dumps(receipt))
    podman = tmp_path / 'podman'
    podman.write_text("""#!/usr/bin/env python3
import json, os, sys
args = sys.argv[1:]
mode = os.environ['MODE']
if 'inspect' in args:
    print('localhost/raijin-data-migration:test')
elif 'pg_waldump' in args:
    if mode == 'bad-wal': sys.exit(1)
    if mode == 'empty': sys.exit(0)
    rel = '123' if mode == 'changed' and '0/180' in args else '987'
    print('rmgr: Heap len (rec/tot): 54/ 54, tx: 1, lsn: 0/100, prev 0/80, desc: UPDATE blkref #0: rel 1663/42/'+rel+' blk 0')
    if '0/180' in args:
        print('rmgr: Transaction len (rec/tot): 72/ 72, tx: 1, lsn: 0/138, prev 0/100, desc: COMMIT end')
else:
    action = args[args.index('scripts/backup-control.py')+1]
    with open(os.environ['TRACE'], 'a') as log:
        print(action, file=log)
    if action == 'begin': sys.exit(17)  # reached the fresh backup path
    if mode == 'bad-oci' and action == 'reuse-verify': sys.exit(1)
    receipt = json.loads(args[args.index('--receipt')+1])
    receipt['lsn'] = '0/138' if action == 'reuse-check' else '0/180'
    print(json.dumps(receipt))
""")
    podman.chmod(0o700)
    trace = tmp_path / 'trace'
    env = dict(os.environ, MODE=mode, TRACE=str(trace), PATH=str(tmp_path)+':'+os.environ['PATH'],
               RAIJIN_UPDATE_REQUEST_ID='2'*32, RAIJIN_REUSE_WINDOW='' if mode == 'rolling' else '3'*32,
               RAIJIN_REUSE_CURRENT='4'*40, RAIJIN_REUSE_TARGET='5'*40)
    result = subprocess.run(['bash', str(script), '--reason', 'update'], env=env, capture_output=True, text=True)
    calls = trace.read_text().splitlines()
    if mode == 'ok':
        assert result.returncode == 0 and 'BACKUP_REUSED' in result.stdout
        assert calls == ['reuse-check','reuse-verify']
    else:
        assert result.returncode == 17 and calls[-1] == 'begin'
        assert 'BACKUP_REUSED' not in result.stdout
        if mode in ('rolling','missing'):
            assert calls == ['begin']
