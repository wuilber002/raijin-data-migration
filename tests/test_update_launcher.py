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
