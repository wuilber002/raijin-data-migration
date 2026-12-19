import json
import os
import subprocess

import pytest

from app.update_runtime_progress import COMPONENTS, plan, read_progress, write_progress

REQUEST = 'a' * 32
REVISION = 'b' * 40


def control(root, **changes):
    value = {'state': 'VERIFYING', 'request_id': REQUEST, 'available_revision': REVISION}
    value.update(changes)
    (root / 'result.json').write_text(json.dumps(value))


def test_full_runtime_records_order_and_survives_readers(tmp_path):
    control(tmp_path)
    write_progress(tmp_path, REVISION, 'full', False, 'init')
    ids = plan('full')
    assert ids == ['database-startup', 'api-startup', 'workers-startup', *('heartbeat:' + role for role in COMPONENTS)]
    path = tmp_path / 'runtime-progress.json'
    assert all(item['state'] == 'PENDING' for item in read_progress(path, REQUEST, REVISION)['steps'])
    write_progress(tmp_path, REVISION, 'full', False, 'start', 'database-startup')
    write_progress(tmp_path, REVISION, 'full', False, 'start', 'api-startup')  # cannot skip or overlap
    steps = read_progress(path, REQUEST, REVISION)['steps']
    assert [item['state'] for item in steps[:2]] == ['RUNNING', 'PENDING']
    write_progress(tmp_path, REVISION, 'full', False, 'complete', 'database-startup')
    write_progress(tmp_path, REVISION, 'full', False, 'start', 'api-startup')
    write_progress(tmp_path, REVISION, 'full', False, 'fail-current')
    steps = read_progress(path, REQUEST, REVISION)['steps']
    assert [item['state'] for item in steps[:3]] == ['SUCCEEDED', 'FAILED', 'PENDING']
    assert steps[1]['started_at'] and steps[1]['finished_at']


@pytest.mark.parametrize(('component', 'exporter', 'ids'), [
    ('web', False, ['database-startup', 'api-startup']),
    ('transfer', False, ['database-startup', 'workers-startup', 'heartbeat:raiju']),
    ('full', True, ['database-startup', 'api-startup', 'workers-startup',
                    *('heartbeat:' + role for role in COMPONENTS), 'heartbeat:console-detailed-export']),
])
def test_plan_matches_runtime_component(component, exporter, ids):
    assert plan(component, exporter) == ids


def test_other_update_normal_start_or_rollback_cannot_mutate_evidence(tmp_path):
    control(tmp_path)
    write_progress(tmp_path, REVISION, 'web', False, 'init')
    path = tmp_path / 'runtime-progress.json'
    before = path.read_bytes()
    control(tmp_path, state='SUCCEEDED')
    write_progress(tmp_path, REVISION, 'web', False, 'start', 'database-startup')
    assert path.read_bytes() == before
    control(tmp_path, available_revision='c' * 40)
    write_progress(tmp_path, REVISION, 'web', False, 'init')
    assert path.read_bytes() == before
    assert read_progress(path, 'c' * 32, REVISION) is None
    assert read_progress(path, REQUEST, 'c' * 40) is None


def test_untrusted_or_inconsistent_file_is_never_exposed(tmp_path):
    control(tmp_path)
    write_progress(tmp_path, REVISION, 'web', False, 'init')
    path = tmp_path / 'runtime-progress.json'
    data = json.loads(path.read_text())
    data['steps'][0]['private'] = 'not exposed'
    path.write_text(json.dumps(data))
    assert 'private' not in read_progress(path, REQUEST, REVISION)['steps'][0]
    data['steps'][1].update(state='SUCCEEDED', started_at='2026-12-18T00:00:00Z', finished_at='2026-12-18T00:00:01Z')
    path.write_text(json.dumps(data))
    assert read_progress(path, REQUEST, REVISION) is None
    path.write_text(' ' * 32769)
    assert read_progress(path, REQUEST, REVISION) is None


@pytest.mark.parametrize(('module','args'), [
    ('app.update_runtime_progress',[REVISION,'full','0','init']),
    ('app.update_backup_progress',[REQUEST,'c'*32,'init']),
])
def test_telemetry_cli_failure_never_propagates(module,args,tmp_path):
    env={**os.environ,'PYTHONPATH':'.'}
    result=subprocess.run(['python3','-m',module,str(tmp_path/'missing-directory'),*args],
                          env=env,capture_output=True,text=True)
    assert result.returncode==0
