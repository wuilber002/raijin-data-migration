"""Execute the actual host functions with local shell fakes, never Podman/AWS."""
import json
import os
from pathlib import Path
import subprocess

import pytest

REVISION='b'*40
ROOT=Path(__file__).resolve().parents[1]


def function(script,name):
    start=script.index(name+'() {')
    return script[start:script.index('\n}',start)+2]


def test_host_stops_before_deploy_when_cancel_arrives_during_backup(tmp_path):
    source = (ROOT/'scripts/process-update-request.sh').read_text()
    backup = tmp_path/'backup'
    backup.write_text('#!/bin/bash\nprintf \'{"request_id":"%s"}\\n\' "$RAIJIN_UPDATE_REQUEST_ID" > "$RAIJIN_UPDATE_CANCEL_FILE"\nexit 75\n')
    backup.chmod(0o755)
    script = f'''set -euo pipefail
control_root={tmp_path}
install_root={tmp_path}
backup={backup}
request_id={'a'*32}
request_maintenance_id={'c'*32}
requested_revision={REVISION}
revision() {{ echo {'d'*40}; }}
check_update() {{ echo {REVISION}; }}
write_result() {{ printf '%s %s\\n' "$1" "${{backup_outcome:-}}"; }}
write_detail() {{ :; }}
update_strategy() {{ echo FULL_CONTROLLED_RESTART; }}
wait_for_maintenance() {{ :; }}
runtime_is_quiescent_for_update() {{ :; }}
host_resources_ready() {{ :; }}
image_retention() {{ :; }}
git() {{ [[ "$3" == status ]] || return 33; }}
{function(source,'update_cancel_requested')}
{function(source,'cancel_update_at_safe_boundary')}
{function(source,'apply_update')}
apply_update "$requested_revision"
'''
    outcome = subprocess.run(['bash','-c',script], capture_output=True, text=True, timeout=15)
    assert outcome.returncode == 0, outcome.stderr
    assert outcome.stdout.splitlines() == ['VALIDATING NOT_STARTED','DRAINING NOT_STARTED',
                                           'BACKING_UP NOT_STARTED','CANCELLED DISCARDED']


def test_dump_cancel_removes_only_unpublished_staging_after_dump_stops(tmp_path):
    source = (ROOT/'scripts/backup-postgres-oci.sh').read_text()
    (tmp_path/'other.dump').write_text('existing backup')
    podman = tmp_path/'podman'
    podman.write_text(f'''#!/bin/bash
if [[ "$3" == PGAPPNAME=* ]]; then
    echo partial
    printf '{{"request_id":"%s"}}\\n' "$RAIJIN_UPDATE_REQUEST_ID" > "$RAIJIN_UPDATE_CANCEL_FILE"
    while [[ ! -f {tmp_path}/stop ]]; do sleep .1; done
    exit 1
fi
[[ "$*" == *"application_name='raijin_backup_{'e'*32}'"* ]] || exit 33
touch {tmp_path}/stop
''')
    podman.chmod(0o755)
    script = f'''set -euo pipefail
reason=update
RAIJIN_UPDATE_CANCEL_FILE={tmp_path}/cancel.json
RAIJIN_UPDATE_REQUEST_ID={'a'*32}
execution_id={'e'*32}
backup_file={tmp_path}/current.dump
max_dump_blocks=100
export PATH={tmp_path}:"$PATH"
stop_size_telemetry() {{ :; }}
backup_progress() {{ :; }}
backup_control() {{ echo "$*"; }}
export RAIJIN_UPDATE_REQUEST_ID RAIJIN_UPDATE_CANCEL_FILE
{function(source,'cancel_requested')}
{function(source,'discard_unpublished_backup')}
{function(source,'dump_postgres')}
dump_postgres
'''
    outcome = subprocess.run(['bash','-c',script], capture_output=True, text=True, timeout=15)
    assert outcome.returncode == 75, outcome.stderr
    assert (tmp_path/'stop').exists()
    assert not (tmp_path/'current.dump').exists()
    assert (tmp_path/'other.dump').read_text() == 'existing backup'


def test_host_records_correlated_step_transitions_and_preserves_intermediate_updates(tmp_path):
    source=(ROOT/'scripts/process-update-request.sh').read_text()
    writer=source[source.index('write_result() {'):source.index('\n\n# Optional display-only marker')]
    result=tmp_path/'result.json'
    script=f'''set -eu
result={result}
request_id={'a'*32}
request_maintenance_id=
podman() {{ return 1; }}
update_impact() {{ echo '{{}}'; }}
{writer}
write_result VALIDATING start
write_result AVAILABLE checking
write_result DRAINING drain
write_result BACKING_UP backup
write_result DEPLOYING deploy
write_result RESTARTING restart
write_result VERIFYING verify
write_result SUCCEEDED done
'''
    # No host container, database, network, or image retention is invoked.
    script=script.replace('write_result SUCCEEDED done', "image_retention() { :; }\nwrite_result SUCCEEDED done")
    completed=subprocess.run(['bash','-c',script],capture_output=True,text=True)
    assert completed.returncode==0,completed.stderr
    steps=json.loads(result.read_text())['step_times']
    assert set(steps)==set(map(str,range(5)))
    assert all(item['started_at'] and item['finished_at'] for item in steps.values())
    initial=steps['0']['started_at']
    script=script.replace('request_id='+'a'*32,'request_id='+'b'*32)
    assert subprocess.run(['bash','-c',script],capture_output=True,text=True).returncode==0
    assert json.loads(result.read_text())['step_times']['0']['started_at'] != initial


def test_optional_host_detail_is_correlated_and_never_changes_phase(tmp_path):
    source=(ROOT/'scripts/process-update-request.sh').read_text()
    result=tmp_path/'result.json'
    original={'request_id':'a'*32,'state':'DEPLOYING','progress':55,'detail_code':'CHECKOUT'}
    result.write_text(json.dumps(original))
    script=f'''set -eu
result={result}
request_id={'a'*32}
{function(source,'write_detail')}
write_detail BUILD_IMAGE
'''
    run=subprocess.run(['bash','-c',script],capture_output=True,text=True)
    assert run.returncode==0,run.stderr
    current=json.loads(result.read_text())
    assert current['detail_code']=='BUILD_IMAGE' and current['state']=='DEPLOYING' and current['progress']==55
    before=result.read_text()
    wrong=script.replace('request_id='+'a'*32,'request_id='+'b'*32).replace('write_detail BUILD_IMAGE','write_detail FINAL_CHECK')
    assert subprocess.run(['bash','-c',wrong],capture_output=True,text=True).returncode==0
    assert result.read_text()==before
    missing=script.replace(str(result),str(tmp_path/'missing.json'))
    assert subprocess.run(['bash','-c',missing],capture_output=True,text=True).returncode==0
    assert not (tmp_path/'missing.json').exists()


def test_host_detail_times_survive_phase_changes_and_distinguish_two_checks(tmp_path):
    source=(ROOT/'scripts/process-update-request.sh').read_text()
    writer=source[source.index('write_result() {'):source.index('\n\n# Optional display-only marker')]
    result=tmp_path/'result.json'
    script=f'''set -eu
result={result}
request_id={'a'*32}
request_maintenance_id=
podman() {{ return 1; }}
update_impact() {{ echo '{{}}'; }}
{writer}
{function(source,'write_detail')}
write_result VALIDATING start
write_detail VALIDATE_FETCH
write_detail VALIDATE_REFERENCE
write_detail VALIDATE_ANCESTRY
write_detail VALIDATE_AUTHORIZATION
write_result DRAINING drain
write_result DEPLOYING checkout '' '' '' 55 CHECKOUT
write_detail BUILD_IMAGE
write_detail FINAL_CHECK_PRE
write_result DEPLOYING migrate '' '' '' 60 DATABASE_MIGRATION
write_detail FINAL_CHECK_POST
write_result REJECTED interrupted
'''
    completed=subprocess.run(['bash','-c',script],capture_output=True,text=True)
    assert completed.returncode==0,completed.stderr
    details=json.loads(result.read_text())['detail_times']
    assert all(details[key]['outcome']=='SUCCEEDED' for key in (
        'VALIDATE_FETCH','VALIDATE_REFERENCE','VALIDATE_ANCESTRY','VALIDATE_AUTHORIZATION',
        'CHECKOUT','BUILD_IMAGE','FINAL_CHECK_PRE','DATABASE_MIGRATION'))
    assert details['FINAL_CHECK_POST']['outcome']=='INTERRUPTED'
    assert all(value['started_at'] and value['finished_at'] for value in details.values())


def test_prebuilt_image_has_the_same_full_tag_bootstrap_will_look_up(tmp_path):
    (tmp_path/'VERSION').write_text('1.0-test')
    bootstrap=(ROOT/'scripts/bootstrap.sh').read_text()
    version=bootstrap[bootstrap.index('service_version='):bootstrap.index('\ncleanup_failed_bootstrap()')]
    build=bootstrap[bootstrap.index('if ! podman image exists'):bootstrap.index('install -m 0750 "$install_root/scripts/start-runtime.sh"')]
    script=f'''set -eu
install_root={tmp_path}
git() {{ if [[ "$*" == *--short* ]]; then echo {REVISION[:7]}; else echo {REVISION}; fi; }}
podman() {{ [[ "$1 $2 $3" == "image exists localhost/raijin-data-migration:{REVISION}" ]] || exit 91; }}
{version}
{build}
echo "$release_image"
'''
    env={key:value for key,value in os.environ.items() if key not in {'RAIJIN_BUILD_REVISION','RAIJIN_SERVICE_VERSION'}}
    result=subprocess.run(['bash','-c',script],env=env,text=True,capture_output=True)
    assert result.returncode==0,result.stderr
    assert result.stdout.strip()=='localhost/raijin-data-migration:'+REVISION


@pytest.mark.parametrize('revision',[REVISION,'c'*40])
def test_web_liveness_must_match_the_expected_image_revision(revision):
    launcher=(ROOT/'scripts/start-runtime.sh').read_text()
    script=f'''image_revision={REVISION}
RAIJIN_WEB_TRANSPORT=http
RAIJIN_WEB_BIND_PROBE_URL=http://unused.local
curl() {{ echo '{{"status":"ok","revision":"{revision}"}}'; }}
{function(launcher,'web_probe')}
web_probe
'''
    result=subprocess.run(['bash','-c',script],capture_output=True,text=True)
    assert (result.returncode==0)==(revision==REVISION)


@pytest.mark.parametrize('running,revision,state,expected',[
    ('true',REVISION,'READY',True),('false',REVISION,'READY',False),
    ('true','c'*40,'READY',False),('true',REVISION,'STARTING',False)])
def test_worker_gate_requires_running_container_and_fresh_correct_heartbeat(tmp_path,running,revision,state,expected):
    from datetime import datetime,timezone
    path=tmp_path/'heartbeat.json'
    path.write_text(json.dumps({'component':'raiju','revision':revision,'state':state,'updated_at':datetime.now(timezone.utc).isoformat()}))
    launcher=(ROOT/'scripts/start-runtime.sh').read_text()
    script=f'''install_root={ROOT}
image_revision={REVISION}
podman() {{ echo {running}; }}
{function(launcher,'worker_heartbeat_ready')}
worker_heartbeat_ready {path} raiju
'''
    result=subprocess.run(['bash','-c',script],capture_output=True,text=True)
    assert (result.returncode==0)==expected,result.stderr


def test_runtime_progress_failure_is_advisory_and_preserves_exit_code(tmp_path):
    launcher=(ROOT/'scripts/start-runtime.sh').read_text()
    block=launcher[launcher.index('runtime_progress_enabled='):launcher.index('\n\nweb_auth_secret_mounts=')]
    (tmp_path/'result.json').write_text(json.dumps({'state':'VERIFYING','request_id':'a'*32,
                                                    'available_revision':REVISION}))
    script=f'''set -eu
install_root={ROOT}
update_control_root={tmp_path}
image_revision={REVISION}
runtime_component=transfer
console_export_native_enabled=0
{block}
runtime_progress start database-startup
exit 7
'''
    result=subprocess.run(['bash','-c',script],capture_output=True,text=True)
    assert result.returncode==7,result.stderr
    evidence=json.loads((tmp_path/'runtime-progress.json').read_text())
    assert evidence['steps'][0]['id']=='database-startup'
    assert evidence['steps'][0]['state']=='FAILED'
    assert all(item['state']=='PENDING' for item in evidence['steps'][1:])
    old=(tmp_path/'runtime-progress.json').read_bytes()
    # A rollback/normal startup must not overwrite evidence for this revision.
    (tmp_path/'result.json').write_text(json.dumps({'state':'VERIFYING','request_id':'a'*32,
                                                    'available_revision':'c'*40}))
    assert subprocess.run(['bash','-c',script],capture_output=True,text=True).returncode==7
    assert (tmp_path/'runtime-progress.json').read_bytes()==old
