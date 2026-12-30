"""Bounded optional service heartbeat and host launch, no cloud/real Podman."""
import json
from pathlib import Path
import stat
import subprocess
import threading

import pytest

from app import console_export_pg_supervisor as supervisor
from app import console_export_jobs as jobs
from app.update_readiness import heartbeat_ready
from test_update_launcher import function


def test_heartbeat_is_explicit_atomic_private_and_stops_without_creating_directories(tmp_path,monkeypatch):
    path=tmp_path/'console-detailed-export.json'
    monkeypatch.setenv('RAIJIN_COMPONENT_HEARTBEAT_FILE',str(path))
    monkeypatch.setenv('RAIJIN_BUILD_REVISION','b'*40)
    pulse=supervisor.Heartbeat(threading.Event())
    pulse.start()
    try:
        assert not heartbeat_ready(path,'console-detailed-export','b'*40)
        pulse.write('READY')
        assert heartbeat_ready(path,'console-detailed-export','b'*40)
        assert stat.S_IMODE(path.stat().st_mode)==0o600
        assert set(json.loads(path.read_text()))=={'component','state','revision','updated_at'}
        assert [item.name for item in tmp_path.iterdir()]==[path.name]
        pulse.write('RETRYING')
        assert not heartbeat_ready(path,'console-detailed-export','b'*40)
    finally:pulse.close()
    assert json.loads(path.read_text())['state']=='STOPPED'
    assert not pulse.thread.is_alive()


def test_heartbeat_pulses_during_blocking_work_and_io_loss_requests_snapshot_stop(tmp_path,monkeypatch):
    path=tmp_path/'console-detailed-export.json'
    monkeypatch.setenv('RAIJIN_COMPONENT_HEARTBEAT_FILE',str(path))
    monkeypatch.setenv('RAIJIN_BUILD_REVISION','b'*40)
    stopped=threading.Event();pulse=supervisor.Heartbeat(stopped)
    # Drive the actual thread at two deterministic pulses, not a 5s sleep.
    class Schedule:
        def __init__(self):self.count=0
        def wait(self,_seconds):self.count+=1;return self.count>2
        def set(self):pass
    pulse.done=Schedule()
    write=pulse.write
    called=threading.Event()
    pulse.state='READY'  # Model preflight success; no DB in this thread test.
    initial=True
    def begin(state=None):
        nonlocal initial
        if initial:initial=False;return write(state)
        if state is not None:return write(state)
        assert pulse.state=='READY'
        called.set()
        raise OSError('private path and details must not escape')
    monkeypatch.setattr(pulse,'write',begin)
    pulse.start();pulse.thread.join(timeout=2)
    assert called.is_set() and stopped.is_set() and pulse.failed
    pulse.close()


@pytest.mark.parametrize('raw',['relative/console-detailed-export.json','/tmp/arbitrary.json'])
def test_heartbeat_rejects_wrong_or_relative_filename_without_io(monkeypatch,raw):
    monkeypatch.setenv('RAIJIN_COMPONENT_HEARTBEAT_FILE',raw)
    with pytest.raises((jobs.Unavailable,supervisor.files.Unavailable)):
        supervisor.Heartbeat(threading.Event())


def test_deployed_heartbeat_requires_bounded_full_revision(tmp_path,monkeypatch):
    monkeypatch.setenv('RAIJIN_COMPONENT_HEARTBEAT_FILE',str(tmp_path/'console-detailed-export.json'))
    monkeypatch.setenv('RAIJIN_BUILD_REVISION','unknown')
    with pytest.raises(jobs.Unavailable,match='HEARTBEAT_CONFIGURATION_INVALID'):
        supervisor.Heartbeat(threading.Event())
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize('component,enabled,expected',[
    ('full',1,True),('full',0,False),('web',1,False),('controller',1,False),('transfer',1,False)])
def test_optional_native_launch_has_limits_same_image_no_cloud_and_fresh_heartbeat(tmp_path,component,enabled,expected):
    launcher=Path('scripts/start-runtime.sh').read_text()
    start=launcher.index('    if [[ "$runtime_component" == full && "$console_export_native_enabled" == 1 ]]; then')
    end=launcher.index('    for worker_role in "${worker_roles[@]}"; do',start)
    block=launcher[start:end]
    from app import host_resources
    limits=host_resources.podman_arguments(host_resources.service_budgets(30*host_resources.GIB,16)['export'], building=False)
    commands=tmp_path/'commands'
    heartbeat=tmp_path/'console-detailed-export.json';heartbeat.write_text('old ready')
    script='''set -eu
runtime_component="$1"; console_export_native_enabled="$2"; runtime_root="$3"
export_resource_arguments=("${@:4}")
runtime_progress() { [[ "$*" == "complete workers-startup" ]]; }
raijin_verify_resource_limits() {
    [[ "$*" == "raijin-console-detailed-export export" ]] && touch "$runtime_root/verified"
}
secret_root=/run/secrets; network=private-db; image=localhost/raijin:full-release-sha
worker_roles=(); console_export_native=(-e RAIJIN_CONSOLE_EXPORT_NATIVE_ENABLED=1 --mount known-private-output)
podman() { printf '%s\\n' "$*" >"$runtime_root/commands"; [[ -f "$runtime_root/console-detailed-export.json" ]]; }
'''+block+'''
printf '%s' "${worker_roles[*]}"
'''
    result=subprocess.run(['bash','-c',script,'test',component,str(enabled),str(tmp_path),*limits],text=True,capture_output=True)
    assert (tmp_path/'verified').exists()==expected
    assert result.returncode==0,result.stderr
    assert commands.exists()==expected and heartbeat.exists()!=expected
    if expected:
        command=commands.read_text()
        assert '--name raijin-console-detailed-export' in command
        assert '--pids-limit 128 '+ ' '.join(limits) in command
        assert 'localhost/raijin:full-release-sha python3 -m app.console_export_pg_supervisor' in command
        assert 'console-detailed-export'==result.stdout
        assert not any(word in command for word in ('OCI','AWS','-p ','--publish'))


def test_native_heartbeat_gate_checks_running_container_and_release(tmp_path):
    path=tmp_path/'console-detailed-export.json'
    from datetime import datetime,timezone
    path.write_text(json.dumps({'component':'console-detailed-export','state':'READY','revision':'b'*40,
        'updated_at':datetime.now(timezone.utc).isoformat()}))
    launcher=Path('scripts/start-runtime.sh').read_text()
    script=f'''set -eu
install_root="{Path.cwd()}";image_revision={'b'*40}
podman() {{ [[ "${{@: -1}}" == raijin-console-detailed-export ]] || exit 91; echo true; }}
{function(launcher,'worker_heartbeat_ready')}
worker_heartbeat_ready "$1" console-detailed-export
'''
    result=subprocess.run(['bash','-c',script,'test',str(path)],text=True,capture_output=True)
    assert result.returncode==0,result.stderr


def test_every_full_stop_and_database_restore_accounts_for_native_even_if_opt_in_removed():
    for script in ('stop-runtime.sh','bootstrap.sh','restore-postgres.sh','install-raijin.sh'):
        assert 'raijin-console-detailed-export' in Path('scripts',script).read_text()
    bootstrap=Path('scripts/bootstrap.sh').read_text()
    assert 'podman rm -f raijin-console-detailed-export ' in bootstrap
    assert 'local containers=(\n      raijin-console-detailed-export' in bootstrap


@pytest.mark.parametrize('storage,native,expected',[(False,False,0),(True,False,0),(False,True,2),(True,True,0)])
def test_native_marker_is_separate_and_does_not_initialize_or_enable_default_storage(tmp_path,storage,native,expected):
    helper=Path('scripts/console-export-mounts.sh').read_text()
    for name,exists in (('storage',storage),('native',native)):
        path=tmp_path/name
        if exists:path.touch(mode=0o600)
        helper=helper.replace('/etc/raijin-data-migration/console-export-'+name+'.enabled',str(path))
    script=helper+'''
image=known-release
python3() { return 0; }; podman() { return 0; }
raijin_console_export_mounts
printf '%s\\n' "$console_export_native_enabled"
declare -p console_export_native console_export_web
'''
    result=subprocess.run(['bash','-eu','-c',script],text=True,capture_output=True)
    assert result.returncode==expected,result.stderr
    if expected==0:
        assert result.stdout.splitlines()[0]==str(int(native))
        assert ('RAIJIN_CONSOLE_EXPORT_NATIVE_ENABLED=1' in result.stdout)==native
        assert ('RAIJIN_CONSOLE_EXPORT_NATIVE_REQUIRED=1' in result.stdout)==native
        assert ('console-exports,relabel=shared' in result.stdout)==native


@pytest.mark.parametrize('native,running,web',[(0,'false',''),(0,'true','1'),(1,'true','1'),(1,'false',''),(0,'false','1')])
def test_bootstrap_reconciles_opt_in_removal_and_api_requirement(tmp_path,native,running,web):
    bootstrap=Path('scripts/bootstrap.sh').read_text()
    start=bootstrap.index('runtime_complete=true\nruntime_images=')
    end=bootstrap.index('if [[ "$runtime_complete" == true ]]; then\n  for container',start)
    block=bootstrap[start:end]
    marker=tmp_path/'native'
    if native:marker.touch()
    block=block.replace('/etc/raijin-data-migration/console-export-native.enabled',str(marker))
    script='''set -eu
podman() {
  if [[ "$*" == *Config.Env* ]]; then echo "RAIJIN_CONSOLE_EXPORT_NATIVE_REQUIRED=$3"; return; fi
  if [[ "${@: -1}" == raijin-console-detailed-export ]]; then echo "$2"; else echo true; fi
}
'''
    # Supply stable fake host state, not Podman's positional function args.
    script=script.replace('$3',web).replace('echo "$2"',f'echo "{running}"')
    result=subprocess.run(['bash','-c',script+block+'\nprintf "%s" "$runtime_complete"'],text=True,capture_output=True)
    expected=(native==1 and running=='true' and web=='1') or (native==0 and running=='false' and web in ('','0'))
    assert result.returncode==0,result.stderr
    assert result.stdout==str(expected).lower()


def test_host_forwards_only_explicit_allowlisted_native_limits_as_environment_not_shell(tmp_path):
    helper=Path('scripts/console-export-mounts.sh').read_text()
    for name in ('storage','native'):
        path=tmp_path/name;path.touch(mode=0o600)
        helper=helper.replace('/etc/raijin-data-migration/console-export-'+name+'.enabled',str(path))
    script=helper+'''
image=known-release
python3() { return 0; }; podman() { return 0; }
RAIJIN_CONSOLE_EXPORT_NATIVE_RATE_BYTES_PER_SECOND='1048576'
RAIJIN_CONSOLE_EXPORT_NATIVE_LIFETIME_SECONDS='12; exit 99'
RAIJIN_CONSOLE_EXPORT_NATIVE_UNKNOWN='must-not-forward'
raijin_console_export_mounts
declare -p console_export_native
'''
    result=subprocess.run(['bash','-eu','-c',script],text=True,capture_output=True)
    assert result.returncode==0,result.stderr
    assert 'RATE_BYTES_PER_SECOND=1048576' in result.stdout
    assert 'LIFETIME_SECONDS=12; exit 99' in result.stdout
    assert 'must-not-forward' not in result.stdout
