import json

from app.update_backup_progress import STEPS, read_progress, write_progress

REQUEST='a'*32
EXECUTION='b'*32


def test_backup_timings_are_correlated_and_ordered(tmp_path):
    (tmp_path/'result.json').write_text(json.dumps({'state':'BACKING_UP','request_id':REQUEST}))
    write_progress(tmp_path, REQUEST, EXECUTION, 'init')
    path=tmp_path/'backup-progress.json'
    write_progress(tmp_path, REQUEST, EXECUTION, 'start', 'backup-dump')
    assert all(item['state']=='PENDING' for item in read_progress(path, REQUEST, EXECUTION))
    write_progress(tmp_path, REQUEST, EXECUTION, 'start', 'backup-space')
    write_progress(tmp_path, REQUEST, EXECUTION, 'complete', 'backup-space')
    write_progress(tmp_path, REQUEST, EXECUTION, 'start', 'backup-dump')
    write_progress(tmp_path, REQUEST, EXECUTION, 'fail-current')
    stages=read_progress(path, REQUEST, EXECUTION)
    assert [item['id'] for item in stages] == list(STEPS)
    assert [item['state'] for item in stages] == ['SUCCEEDED','FAILED','PENDING','PENDING','PENDING']
    assert stages[1]['started_at'] and stages[1]['finished_at']
    assert read_progress(path, REQUEST, 'c'*32) is None
    assert read_progress(path, 'c'*32, EXECUTION) is None
    before=path.read_bytes()
    (tmp_path/'result.json').write_text(json.dumps({'state':'DEPLOYING','request_id':REQUEST}))
    write_progress(tmp_path, REQUEST, EXECUTION, 'init')
    assert path.read_bytes()==before


def test_backup_timing_rejects_invalid_and_oversized_content(tmp_path):
    (tmp_path/'result.json').write_text(json.dumps({'state':'BACKING_UP','request_id':REQUEST}))
    write_progress(tmp_path, REQUEST, EXECUTION, 'init')
    path=tmp_path/'backup-progress.json'
    value=json.loads(path.read_text())
    value['steps'][0]['private']='not exposed'
    path.write_text(json.dumps(value))
    assert 'private' not in read_progress(path, REQUEST, EXECUTION)[0]
    value['steps'][1].update(state='SUCCEEDED', started_at='2026-12-18T00:00:00Z',finished_at='2026-12-18T00:00:01Z')
    path.write_text(json.dumps(value))
    assert read_progress(path, REQUEST, EXECUTION) is None
    path.write_text(' '*32769)
    assert read_progress(path, REQUEST, EXECUTION) is None
