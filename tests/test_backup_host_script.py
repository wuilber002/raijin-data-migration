"""Exercise the host flow only inside an isolated temporary directory."""
import os
from pathlib import Path
import subprocess
import resource

import pytest
from datetime import datetime, timezone
from sqlalchemy import create_engine, select
from app import backup_config


def test_backup_size_telemetry_reports_file_size_without_reading_content(tmp_path):
    identity='a'*32
    dump=tmp_path/(identity+'.dump');dump.write_bytes(b'backup-test')
    output=tmp_path/'backup-size.json'
    script=Path('scripts/backup-size-telemetry.py')
    result=subprocess.run(['python3',str(script),'--file',str(dump),'--output',str(output),
        '--request-id','b'*32,'--execution-id',identity,'--once'],capture_output=True,text=True)
    assert result.returncode==0,result.stderr
    import json
    assert json.loads(output.read_text())['size_bytes']==len(b'backup-test')
    assert json.loads(output.read_text())['dump_complete'] is True
    assert dump.read_bytes()==b'backup-test'
    invalid=subprocess.run(['python3',str(script),'--file',str(dump),'--output',str(output),
        '--request-id','b'*32,'--execution-id','c'*32,'--once'],capture_output=True,text=True)
    assert invalid.returncode!=0


@pytest.mark.parametrize('scenario', ['success', 'catalog_failed', 'upload_failed', 'dump_failed', 'no_space',
                                      'local_changed', 'cleanup_failed', 'finalize_failed', 'skipped', 'not_due',
                                      'inherited_limit'])
def test_new_backup_flow_never_touches_legacy_files(tmp_path, scenario):
    root = tmp_path / 'raijin'
    (root / 'backups').mkdir(parents=True)
    legacy = root / 'backups' / 'migration-old.dump'
    legacy.write_bytes(b'untouched')
    bin_dir = tmp_path / 'bin'
    bin_dir.mkdir()
    podman = bin_dir / 'podman'
    podman.write_text('''#!/usr/bin/env bash
set -eu
if [[ "$*" == *'inspect raijin-app'* ]]; then
  echo localhost/raijin-data-migration:version
elif [[ "$*" == *'scripts/backup-control.py begin'* ]]; then
  [[ "$TEST_SCENARIO" == skipped ]] && echo SKIPPED || printf '%032d\\n' 1
elif [[ "$*" == *'scripts/backup-control.py upload'* ]]; then
  [[ "$TEST_SCENARIO" != upload_failed ]] || exit 1
  if [[ "$TEST_SCENARIO" == local_changed ]]; then echo changed >> "$TEST_STAGING_FILE"; fi
  echo VERIFIED
elif [[ "$*" == *'scripts/backup-control.py complete'* ]]; then
  [[ "$TEST_SCENARIO" != finalize_failed ]] || exit 1
  echo SUCCEEDED
elif [[ "$*" == *'scripts/backup-control.py fail'* ]]; then
  echo FAILED
elif [[ "$*" == *'psql'* ]]; then
  if [[ "$*" == *'SELECT EXISTS'* ]]; then [[ "$TEST_SCENARIO" == not_due ]] && echo f || echo t; else echo 100; fi
elif [[ "$*" == *'pg_dump'* ]]; then
  printf 'PGDMP-test-content'
  [[ "$TEST_SCENARIO" != dump_failed ]]
elif [[ "$*" == *'pg_restore'* ]]; then
  [[ "$TEST_SCENARIO" != catalog_failed ]]
else
  exit 2
fi
''')
    podman.chmod(0o755)
    if scenario == 'cleanup_failed':
        remover = bin_dir / 'rm'; remover.write_text('#!/usr/bin/env bash\nexit 1\n'); remover.chmod(0o755)
    script = Path('scripts/backup-postgres-oci.sh').read_text().replace(
        '/var/lib/raijin-data-migration/', str(root) + '/')
    staged_script = tmp_path / 'script.sh'
    staged_script.write_text(script)
    env = dict(os.environ, PATH=str(bin_dir) + ':' + os.environ['PATH'], TEST_SCENARIO=scenario,
               TEST_STAGING_FILE=str(root / 'backup-staging' / ('0' * 31 + '1.dump')),
               RAIJIN_LOGICAL_BACKUP_MIN_FREE_BYTES='999999999999999' if scenario == 'no_space' else '0',
               RAIJIN_LOGICAL_BACKUP_SIZE_MULTIPLIER_PERCENT='1')
    limit = (lambda: resource.setrlimit(resource.RLIMIT_FSIZE, (1024 * 1024, 1024 * 1024))) if scenario == 'inherited_limit' else None
    result = subprocess.run(['bash', str(staged_script), '--reason', 'daily'], env=env, capture_output=True, text=True, preexec_fn=limit)
    assert legacy.read_bytes() == b'untouched'
    staging = root / 'backup-staging'
    dumps = list(staging.glob('*.dump'))
    if scenario in ('success', 'skipped', 'not_due', 'inherited_limit'):
        assert result.returncode == 0, result.stderr
        assert dumps == []
    elif scenario in ('no_space', 'finalize_failed'):
        assert result.returncode != 0 and dumps == []
    elif scenario == 'local_changed':
        assert result.returncode != 0 and len(dumps) == 1 and dumps[0].read_bytes().endswith(b'changed\n')
    else:
        assert result.returncode != 0
        assert len(dumps) == 1 and dumps[0].read_bytes() == b'PGDMP-test-content'


@pytest.mark.parametrize('corrupt', [False, True])
def test_host_control_and_oci_pipeline_end_to_end(tmp_path, corrupt):
    root = tmp_path / 'raijin'
    (root / 'backups').mkdir(parents=True)
    (root / 'update-control').mkdir()
    (root / 'update-control' / 'result.json').write_text('{"state":"BACKING_UP","request_id":"' + 'a'*32 + '"}')
    legacy = root / 'backups' / 'migration-old.dump'
    legacy.write_bytes(b'legacy untouched')
    database = tmp_path / 'control.db'
    engine = create_engine('sqlite:///' + str(database))
    backup_config.metadata.create_all(engine)
    values = backup_config.validate(dict(region='sa-saopaulo-1', bucket='bucket', automatic_prefix='daily',
        update_prefix='update', restore_prefix='restore', automatic_enabled=False,
        cron='0 2 * * *', timezone='UTC'), discovered_namespace='ns', discovered_tenancy='tenancy')
    with engine.begin() as connection:
        backup_config.save(connection, values, expected_revision=0, actor_id=1,
                           now=datetime(2026, 1, 1, tzinfo=timezone.utc))
    bin_dir = tmp_path / 'bin'
    bin_dir.mkdir()
    podman = bin_dir / 'podman'
    podman.write_text('''#!/usr/bin/env python3
import base64,hashlib,io,os,sys
import crc32c
from pathlib import Path
from types import SimpleNamespace
from sqlalchemy import create_engine, select
from app import backup_runtime, backup_config
a=sys.argv[1:]
if a[:2]==['inspect','raijin-app']:
    print('localhost/raijin-data-migration:version')
elif 'psql' in a:
    print('100')
elif 'pg_dump' in a:
    engine=create_engine('sqlite:///'+os.environ['TEST_DB'])
    with engine.connect() as connection:
        execution=connection.execute(select(backup_config.executions.c.id)).scalar_one()
    assert '-e' in a and 'PGAPPNAME=raijin_backup_'+execution in a
    sys.stdout.buffer.write(b'PGDMP-fake-dump')
elif 'pg_restore' in a:
    assert sys.stdin.buffer.read().startswith(b'PGDMP')
elif 'scripts/backup-control.py' in a:
    pos=a.index('scripts/backup-control.py'); rest=a[pos+1:]
    engine=create_engine('sqlite:///'+os.environ['TEST_DB'])
    if rest[0]=='begin':
        request=rest[rest.index('--update-request-id')+1] if '--update-request-id' in rest else None
        print(backup_runtime.start(engine,rest[rest.index('--kind')+1],update_request_id=request) or 'SKIPPED')
    elif rest[0]=='upload':
        class Client:
            def __init__(self,*a,**k): pass
            def get_namespace(self): return SimpleNamespace(data='ns')
            def head_object(self,*a,**k):
                assert k['if_match']=='test-etag'
                data=Path(os.environ['TEST_REMOTE']).read_bytes()
                if os.environ['TEST_CORRUPT']=='1': data=b'corrupt'
                crc=base64.b64encode(crc32c.CRC32CHash(data).digest()).decode('ascii')
                return SimpleNamespace(headers={'etag':'test-etag','content-length':str(len(data)),
                    'opc-content-crc32c':crc,'opc-meta-raijin-crc32c':crc,
                    'opc-meta-raijin-sha256':hashlib.sha256(data).hexdigest(),'opc-meta-raijin-size':str(len(data))})
            def get_object(self,*a,**k):
                data=Path(os.environ['TEST_REMOTE']).read_bytes()
                if os.environ['TEST_CORRUPT']=='1': data=b'corrupt'
                return SimpleNamespace(data=SimpleNamespace(raw=io.BytesIO(data),close=lambda:None))
        class Manager:
            def __init__(self,*a,**k): pass
            def upload_file(self,*a,**k):
                Path(os.environ['TEST_REMOTE']).write_bytes(Path(a[3]).read_bytes())
                return SimpleNamespace(headers={'etag':'test-etag'})
        backup_runtime.upload(engine,rest[rest.index('--execution-id')+1],os.environ['TEST_STAGING'],
            signer_factory=lambda:SimpleNamespace(tenancy_id='tenancy'),client_factory=Client,manager_factory=Manager)
        print('VERIFIED')
    elif rest[0]=='fail':
        try: backup_runtime.mark(engine,rest[rest.index('--execution-id')+1],'FAILED',error_code=rest[rest.index('--error-code')+1])
        except Exception: pass
    elif rest[0]=='complete':
        backup_runtime.mark(engine,rest[rest.index('--execution-id')+1],'SUCCEEDED')
    else: raise RuntimeError('unexpected control action')
else: raise RuntimeError('unexpected podman invocation')
''')
    podman.chmod(0o755)
    script = Path('scripts/backup-postgres-oci.sh').read_text().replace(
        '/var/lib/raijin-data-migration/', str(root) + '/')
    # The production script lives in release/scripts; this test stages it in
    # a temporary directory and therefore supplies the real module root.
    script = script.replace('backup_progress_install="$(dirname "$(dirname "$script_path")")" || return 0',
                            'backup_progress_install="' + str(Path.cwd()) + '"')
    staged_script = tmp_path / 'script.sh'
    staged_script.write_text(script)
    (tmp_path / 'backup-size-telemetry.py').write_text(Path('scripts/backup-size-telemetry.py').read_text())
    # The temporary podman stand-in runs outside the checkout and imports app.
    env = dict(os.environ, PATH=str(bin_dir) + ':' + os.environ['PATH'], TEST_DB=str(database),
               PYTHONPATH=str(Path.cwd()),
               TEST_STAGING=str(root / 'backup-staging'), TEST_REMOTE=str(tmp_path / 'remote'),
               TEST_CORRUPT='1' if corrupt else '0', RAIJIN_LOGICAL_BACKUP_MIN_FREE_BYTES='0',
               RAIJIN_LOGICAL_BACKUP_SIZE_MULTIPLIER_PERCENT='1', OCI_RUNTIME_CONFIG_FILE='',
               RAIJIN_UPDATE_REQUEST_ID='a'*32)
    result = subprocess.run(['bash', str(staged_script), '--reason', 'update'], env=env,
                            capture_output=True, text=True)
    with engine.connect() as connection:
        job = connection.execute(select(backup_config.executions)).mappings().one()
        assert job['request_id']=='a'*32
        if job['state'] != ('FAILED' if corrupt else 'SUCCEEDED'):
            pytest.fail('Host output:\n' + result.stdout + result.stderr, pytrace=False)
    import json
    telemetry=json.loads((root/'update-control'/'backup-size.json').read_text())
    assert telemetry['execution_id']==job['id'] and telemetry['request_id']=='a'*32
    assert telemetry['size_bytes']==len(b'PGDMP-fake-dump') and telemetry['dump_complete'] is True
    progress=json.loads((root/'update-control'/'backup-progress.json').read_text())
    assert progress['request_id']=='a'*32 and progress['execution_id']==job['id']
    assert [entry['state'] for entry in progress['steps']] == (
        ['SUCCEEDED','SUCCEEDED','SUCCEEDED','FAILED','PENDING'] if corrupt
        else ['SUCCEEDED']*5)
    assert legacy.read_bytes() == b'legacy untouched'
    files = list((root / 'backup-staging').glob('*.dump'))
    if corrupt:
        assert result.returncode != 0 and len(files) == 1
        assert files[0].read_bytes() == b'PGDMP-fake-dump'
    else:
        assert result.returncode == 0, result.stderr
        import re
        phases = re.findall(r'BACKUP_TIMING phase=(\w+) elapsed_seconds=\d+', result.stdout)
        assert phases == ['dump', 'catalog', 'upload_and_verification']
        assert files == [] and (tmp_path / 'remote').read_bytes() == b'PGDMP-fake-dump'
    engine.dispose()
