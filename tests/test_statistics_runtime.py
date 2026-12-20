"""Execute exact host shell fragments with inert commands; no host mutation."""
import json
import os
from pathlib import Path
import subprocess
import sys
import pytest


def test_actual_launcher_starts_only_one_statistics_owner_without_cloud_config():
    launcher=Path('scripts/start-runtime.sh').read_text()
    fragment=launcher[launcher.index('    worker_roles='):launcher.index('    if [[ "$runtime_component" == full && "$console_export_native_enabled"')]
    script='''set -euo pipefail
runtime_component=full
runtime_root=/unused/heartbeats
secret_root=/unused/secrets
oci_runtime_config=/unused/oci.json
network=test-network
image=localhost/test:revision
console_export_controller=()
rm() { :; }
raijin_resource_limits() { raijin_resource_arguments=(--memory 1024000000 --memory-swap 1024000000 --cpus 1); }
raijin_verify_resource_limits() { :; }
podman() { printf '%s\\t' "$@"; printf '\\n'; }
'''+fragment
    result=subprocess.run(['bash','-c',script],capture_output=True,text=True,timeout=10)
    assert result.returncode==0,result.stderr
    calls=[line.split('\t') for line in result.stdout.splitlines()]
    assert len(calls)==6
    kei=next(row for row in calls if 'raijin-raikou-kei' in row)
    shin=next(row for row in calls if 'raijin-raikou-shin' in row)
    assert kei[-2]=='app.statistics_worker' and shin[-2]=='app.controller_worker'
    assert sum('app.statistics_worker' in row for row in calls)==1
    assert not any('oci-runtime' in arg for arg in kei)
    assert any('oci-runtime' in arg for arg in shin)
    for suffix in ('BATCH_SIZE','MAX_BATCH_SIZE','BUDGET_SECONDS','IDLE_SECONDS'):
        assert any(arg.startswith('RAIJIN_CONSOLE_READ_'+suffix+'=') for arg in kei)
        assert not any(arg.startswith('RAIJIN_CONSOLE_READ_'+suffix+'=') for arg in shin)
    assert '--stop-timeout' in kei and '--memory' in kei and '--cpus' in kei


def test_host_status_printf_keeps_each_service_in_the_correct_field(tmp_path):
    body=Path('scripts/write-platform-status.sh').read_text()
    fragment=body[body.index("printf '{\"available\""):body.index('\nchmod 644 "$temporary_file"')]
    path=tmp_path/'status.json'
    script='''set -euo pipefail
cpu_percent=0;cpu_count=8;memory_total_kb=100;memory_used_kb=10;memory_percent=10
real_backup_json=null;remote_backup_available=false;backup_inventory_json=null;image_retention_json=null
container_state() { printf '%s' "$1"; }
unit_state() { printf '%s' "$1"; }
'''+fragment
    result=subprocess.run(['bash','-c',script],env=dict(os.environ,temporary_file=str(path)),
        capture_output=True,text=True,timeout=10)
    assert result.returncode==0,result.stderr
    status=json.loads(path.read_text())
    assert status['postgres_remote_backup_available'] is False
    services=status['services']
    assert services['raikou_kei_worker']=='raijin-raikou-kei'
    assert services['transfer_worker']=='raijin-transfer-worker'
    assert services['raikou_kai_worker']=='raijin-raikou-kai'
    assert services['postgres_backup_timer']=='raijin-backup-postgres.timer'


@pytest.mark.parametrize('paths',[
    ['app/statistics_worker.py'], ['app/console_read_worker.py'],
    ['app/console_executive_readiness.py'],
    ['app/database_activity.py'],
    ['app/controller_worker.py','app/statistics_worker.py'],
])
def test_statistics_changes_require_full_update_not_controller_only(monkeypatch,capsys,paths):
    body=Path('scripts/process-update-request.sh').read_text()
    classifier=body.split("<<'PY'\n",1)[1].split('\nPY\n',1)[0]
    manifest=Path('release-manifest.json').read_text()
    def git(arguments,**kwargs):
        if 'diff' in arguments:return '\n'.join(paths)
        if 'log' in arguments:return ''
        if 'show' in arguments:return manifest
        raise AssertionError('Unexpected external call')
    monkeypatch.setattr(subprocess,'check_output',git)
    monkeypatch.setattr(sys,'argv',['classifier','/unused','a'*40,'b'*40]+['true']*6)
    exec(compile(classifier,'update-impact','exec'),{})
    result=json.loads(capsys.readouterr().out)
    assert result['classification']=='FULL_PLATFORM'
    assert result['installation_strategy']=='FULL_CONTROLLED_RESTART'
    assert result['transfer_impact']=='CONTROLLED_PAUSE'
    assert not result['rollout_eligible'] and 'WORKERS' in result['components']
