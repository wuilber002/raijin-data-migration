"""Correlated restart readiness is read-only and survives expired console auth."""
from datetime import timedelta
import json

from fastapi.testclient import TestClient
import pytest
from sqlalchemy import event, text

from app import main, maintenance
from app.update_readiness import COMPONENTS, heartbeat_ready
from app.production_migrations import PRODUCTION_SCHEMA_VERSION
from test_maintenance_http import http_runtime, client_for
from test_maintenance_postgres import postgres

REQUEST='a'*32
REVISION='b'*40


@pytest.fixture
def ready(http_runtime,monkeypatch):
    engine,root=http_runtime
    monkeypatch.setattr(main,'RAIJIN_BUILD_REVISION',REVISION)
    monkeypatch.setenv('RAIJIN_BUILD_REVISION',REVISION)
    monkeypatch.setenv('RAIJIN_COMPONENT_HEARTBEAT_DIR',str(root))
    entry=maintenance.enter(engine,actor='test',reason='test update',revision=REVISION)
    for role in COMPONENTS:maintenance.admit(engine,role,worker=True)
    with engine.begin() as connection:
        connection.execute(text('CREATE TABLE raijin_schema_revisions (version INTEGER PRIMARY KEY)'))
        connection.execute(text('INSERT INTO raijin_schema_revisions VALUES (:version)'),{'version':PRODUCTION_SCHEMA_VERSION})
    state={'request_id':REQUEST,'maintenance_id':entry['execution_id'],'state':'SUCCEEDED',
           'progress':100,'current_revision':REVISION,'available_revision':REVISION,
           'previous_revision':'c'*40,'message':'PRIVATE ADMIN DETAIL','database_schema_revision':PRODUCTION_SCHEMA_VERSION}
    (root/'result.json').write_text(json.dumps(state))
    for role in COMPONENTS:
        (root/(role+'.json')).write_text(json.dumps({'component':role,'state':'READY','revision':REVISION,'updated_at':main.utcnow().isoformat()}))
    return engine,root,state


def probe(revision=REVISION,request=REQUEST):
    return TestClient(main.app).get(f'/api/update-readiness?request_id={request}&revision={revision}')


def test_ready_requires_all_proofs_without_releasing_maintenance_or_auth(ready):
    engine,root,state=ready;statements=[]
    def observe(_c,_cur,sql,*_args):statements.append(sql.strip().lower())
    event.listen(engine,'before_cursor_execute',observe)
    try:response=probe()
    finally:event.remove(engine,'before_cursor_execute',observe)
    assert response.status_code==200,response.text
    assert response.json()['ready'] is True and response.json()['safe_to_login'] is True
    assert response.headers['cache-control']=='no-store'
    assert 'PRIVATE' not in response.text and 'maintenance_id' not in response.json()
    assert all(not sql.startswith(('insert','update','delete','alter','create')) for sql in statements)
    assert maintenance.status(engine)['active']
    assert TestClient(main.app).get('/api/admin/updates').status_code==401


def test_cancel_before_drain_allows_console_only_after_correlated_host_completion(ready):
    engine, root, state = ready
    state.update(state='CANCELLED', backup_outcome='DISCARDED')
    (root/'result.json').write_text(json.dumps(state))
    (root/'request.json.processing').write_text('{}')
    (root/'raiju.json').unlink()
    with engine.begin() as connection:
        connection.execute(maintenance.participants.delete())
    assert probe().json()['safe_to_login'] is False
    (root/'request.json.processing').unlink()
    result = probe().json()
    assert result['safe_to_login'] is True and result['ready'] is False
    assert result['backup_outcome'] == 'DISCARDED'
    assert maintenance.status(engine)['active']
    assert probe(revision='f'*40).json()['safe_to_login'] is False


@pytest.mark.parametrize('phase',['VALIDATING','DRAINING','BACKING_UP','DEPLOYING','RESTARTING','VERIFYING'])
def test_healthy_api_and_target_revision_do_not_mean_the_update_finished(ready,phase):
    _,root,state=ready;state['state']=phase
    (root/'result.json').write_text(json.dumps(state))
    assert main.healthz()['revision']==REVISION
    assert probe().json()['ready'] is False


def test_readiness_only_exposes_allowlisted_host_step(ready):
    _,root,state=ready
    state.update(state='DEPLOYING',detail_code='BUILD_IMAGE')
    (root/'result.json').write_text(json.dumps(state))
    assert probe().json()['detail_code']=='BUILD_IMAGE'
    state['detail_code']='arbitrary private value'
    (root/'result.json').write_text(json.dumps(state))
    assert probe().json()['detail_code'] is None


def test_runtime_progress_is_correlated_bounded_and_does_not_release_readiness(ready):
    from app.update_runtime_progress import write_progress
    _, root, state = ready
    state['state'] = 'VERIFYING'
    (root / 'result.json').write_text(json.dumps(state))
    write_progress(root, REVISION, 'full', False, 'init')
    write_progress(root, REVISION, 'full', False, 'start', 'database-startup')
    value = probe().json()
    assert value['ready'] is False and value['safe_to_login'] is False
    assert value['runtime_progress']['steps'][0]['state'] == 'RUNNING'
    assert len(value['runtime_progress']['steps']) == 3 + len(COMPONENTS)
    path = root / 'runtime-progress.json'
    evidence = json.loads(path.read_text())
    evidence['request_id'] = 'f' * 32
    path.write_text(json.dumps(evidence))
    assert 'runtime_progress' not in probe().json()
    evidence['request_id'] = REQUEST
    evidence['revision'] = 'f' * 40
    path.write_text(json.dumps(evidence))
    assert 'runtime_progress' not in probe().json()


def test_readiness_checks_reflect_actual_database_and_executor_proofs(ready):
    engine, root, _ = ready
    checks = {item['id']: item for item in probe().json()['readiness_checks']}
    assert checks['api-revision']['state'] == 'CONFIRMED'
    assert checks['database']['state'] == 'CONFIRMED'
    assert checks['schema']['state'] == 'CONFIRMED'
    assert checks['maintenance']['state'] == 'CONFIRMED'
    assert checks['executor-acknowledgements']['state'] == 'CONFIRMED'
    assert all(checks['heartbeat:' + role]['state'] == 'CONFIRMED' for role in COMPONENTS)
    assert all(item['elapsed_ms'] is None or item['elapsed_ms'] >= 0 for item in checks.values())
    (root / 'raiju.json').unlink()
    with engine.begin() as connection:
        connection.execute(text('UPDATE raijin_schema_revisions SET version=:version'), {'version': PRODUCTION_SCHEMA_VERSION - 1})
    data = probe().json()
    checks = {item['id']: item for item in data['readiness_checks']}
    assert data['ready'] is False
    assert checks['schema']['state'] == 'WAITING'
    assert checks['heartbeat:raiju']['state'] == 'WAITING'


def test_readiness_exposes_only_valid_step_times_for_correlated_request(ready):
    _,root,state=ready
    state.update(state='BACKING_UP',step_times={
        '0':{'started_at':'2026-12-16T20:00:00+00:00','finished_at':'2026-12-16T20:01:00+00:00','secret':'ignored'},
        '1':{'started_at':'not a time','finished_at':None},
        '2':{'started_at':'2026-12-16T20:03:00Z','finished_at':None},
        '3':{'started_at':'2026-12-16T20:03:00','finished_at':None},
        '9':{'started_at':'2026-12-16T20:00:00Z'}})
    (root/'result.json').write_text(json.dumps(state))
    data=main.console_update_readiness(REQUEST, REVISION)
    assert set(data['step_times'])=={'0','2'}
    assert set(data['step_times']['0'])=={'started_at','finished_at'}
    assert data['step_times']['2']['finished_at'] is None


def test_detail_times_are_allowlisted_and_time_validated(ready):
    _, root, state = ready
    state.update(state='DEPLOYING', detail_code='FINAL_CHECK_POST', detail_times={
        'FINAL_CHECK_POST': {'started_at':'2026-12-18T00:00:00Z','finished_at':None,'outcome':'RUNNING','secret':'ignored'},
        'FINAL_CHECK_PRE': {'started_at':'2026-12-18T00:00:00Z','finished_at':'2026-12-18T00:00:02Z','outcome':'SUCCEEDED'},
        'BUILD_IMAGE': {'started_at':'2026-12-18T00:00:00Z','finished_at':None,'outcome':'SUCCEEDED'},
        'UNTRUSTED': {'started_at':'2026-12-18T00:00:00Z','finished_at':None,'outcome':'RUNNING'}})
    (root/'result.json').write_text(json.dumps(state))
    data=probe().json()
    assert data['detail_code']=='FINAL_CHECK_POST'
    assert set(data['detail_times'])=={'FINAL_CHECK_PRE','FINAL_CHECK_POST'}
    assert set(data['detail_times']['FINAL_CHECK_POST'])=={'started_at','finished_at','outcome'}
    assert data['full_maintenance'] is True


def test_wrong_request_wrong_revision_and_pending_host_never_release(ready):
    _,root,_=ready
    assert probe(request='d'*32).status_code==409
    assert probe(revision='e'*40).json()['blockers']==['revision_mismatch']
    (root/'request.json.processing').write_text('{}')
    assert probe().json()['ready'] is False
    assert probe(request='wrong').status_code==422


@pytest.mark.parametrize('failure',['missing','stale','future','wrong_revision','STARTING','RETRYING','STOPPED','malformed','oversize'])
def test_each_missing_worker_proof_holds_the_platform(ready,failure):
    _,root,_=ready;path=root/'raiju.json';body=json.loads(path.read_text())
    if failure=='missing':path.unlink()
    elif failure=='malformed':path.write_text('invalid')
    elif failure=='oversize':path.write_text(' '*4097)
    else:
        if failure in {'stale','future'}:body['updated_at']=(main.utcnow()+timedelta(seconds=-90 if failure=='stale' else 60)).isoformat()
        elif failure=='wrong_revision':body['revision']='c'*40
        else:body['state']=failure
        path.write_text(json.dumps(body))
    response=probe().json()
    assert response['ready'] is False and 'raiju' in response['blockers']


def test_schema_database_or_maintenance_mismatch_is_not_ready(ready):
    engine,root,state=ready
    with engine.begin() as connection:connection.execute(text('UPDATE raijin_schema_revisions SET version=:version'),{'version':PRODUCTION_SCHEMA_VERSION-1})
    assert 'database_schema' in probe().json()['blockers']
    with engine.begin() as connection:
        connection.execute(text('UPDATE raijin_schema_revisions SET version=:version'),{'version':PRODUCTION_SCHEMA_VERSION})
        connection.execute(text("UPDATE maintenance_control SET execution_id='wrong'"))
    assert 'maintenance_identity' in probe().json()['blockers']
    with engine.begin() as connection:connection.execute(text('DROP TABLE raijin_schema_revisions'))
    data=probe().json()
    assert 'database' in data['blockers']
    checks={item['id']:item['state'] for item in data['readiness_checks']}
    assert checks['database']=='CONFIRMED' and checks['schema']=='WAITING'
    assert 'maintenance' not in checks and 'executor-acknowledgements' not in checks


def test_pending_client_identity_recovers_even_before_first_host_result(http_runtime):
    _,root=http_runtime
    response=main.request_console_update('apply',revision=REVISION,request_id=REQUEST,maintenance_id='d'*32)
    assert response['request_id']==REQUEST
    assert json.loads((root/'request.json').read_text())['request_id']==REQUEST
    assert probe().json()=={'request_id':REQUEST,'state':'VALIDATING','progress':10,'ready':False,'safe_to_login':False,'expected_revision':REVISION}


def test_failed_update_can_only_offer_review_not_success(ready):
    _,root,state=ready;state['state']='ROLLED_BACK'
    (root/'result.json').write_text(json.dumps(state))
    result=probe().json()
    assert result['safe_to_login'] is True and result['ready'] is False


def test_host_result_is_rechecked_after_worker_probes(ready,monkeypatch):
    _,root,state=ready
    from app.update_runtime_progress import write_progress
    state['state']='VERIFYING';(root/'result.json').write_text(json.dumps(state))
    write_progress(root, REVISION, 'web', False, 'init')
    state['state']='SUCCEEDED';(root/'result.json').write_text(json.dumps(state))
    def changed(*_args):
        state['request_id']='e'*32;(root/'result.json').write_text(json.dumps(state));return True
    monkeypatch.setattr(main,'update_heartbeat_ready',changed)
    data=probe().json()
    assert 'update_changed' in data['blockers']
    assert data['readiness_checks']==[] and 'runtime_progress' not in data


def test_apply_preserves_admin_csrf_and_validates_client_correlation(http_runtime):
    body={'revision':REVISION,'enter_maintenance':True,'request_id':REQUEST}
    assert TestClient(main.app).post('/api/admin/updates/apply',json=body).status_code==401
    assert client_for('VIEWER').post('/api/admin/updates/apply',json=body).status_code==403
    assert client_for('ADMIN').post('/api/admin/updates/apply',json=body,headers={'x-raijin-csrf-token':'wrong'}).status_code==403
    body['request_id']='invalid'
    assert client_for('ADMIN').post('/api/admin/updates/apply',json=body).status_code==422


def test_real_postgres_readiness_works_in_a_read_only_transaction(postgres,tmp_path,monkeypatch):
    from sqlalchemy.orm import sessionmaker
    monkeypatch.setattr(main,'SessionLocal',sessionmaker(bind=postgres))
    monkeypatch.setattr(main,'RAIJIN_BUILD_REVISION',REVISION)
    monkeypatch.setenv('RAIJIN_BUILD_REVISION',REVISION)
    monkeypatch.setenv('RAIJIN_UPDATE_REQUEST_FILE',str(tmp_path/'request.json'))
    monkeypatch.setenv('RAIJIN_UPDATE_RESULT_FILE',str(tmp_path/'result.json'))
    monkeypatch.setenv('RAIJIN_COMPONENT_HEARTBEAT_DIR',str(tmp_path))
    entry=maintenance.enter(postgres,actor='test',reason='read-only probe',revision=REVISION)
    for role in COMPONENTS:maintenance.admit(postgres,role,worker=True)
    with postgres.begin() as connection:
        connection.execute(text('CREATE TABLE raijin_schema_revisions (version INTEGER PRIMARY KEY)'))
        connection.execute(text('INSERT INTO raijin_schema_revisions VALUES (:version)'),{'version':PRODUCTION_SCHEMA_VERSION})
    (tmp_path/'result.json').write_text(json.dumps({'request_id':REQUEST,'maintenance_id':entry['execution_id'],
        'state':'SUCCEEDED','current_revision':REVISION,'available_revision':REVISION,'progress':100}))
    for role in COMPONENTS:
        (tmp_path/(role+'.json')).write_text(json.dumps({'component':role,'state':'READY','revision':REVISION,'updated_at':main.utcnow().isoformat()}))
    def readonly(connection):connection.exec_driver_sql('SET TRANSACTION READ ONLY')
    event.listen(postgres,'begin',readonly)
    try:
        result=probe()
        assert result.status_code==200 and result.json()['ready'] is True,result.text
    finally:event.remove(postgres,'begin',readonly)
    assert maintenance.status(postgres,inspect_work=False)['active']


def test_ready_files_cannot_replace_current_generation_held_acknowledgements(ready):
    engine,_,_=ready
    with engine.begin() as connection:
        connection.execute(text("UPDATE maintenance_participants SET state='BUSY' WHERE component='raiju'"))
    assert 'executor_acknowledgements' in probe().json()['blockers']
    with engine.begin() as connection:
        connection.execute(text("UPDATE maintenance_participants SET state='HELD',generation=generation-1 WHERE component='raiju'"))
    assert 'executor_acknowledgements' in probe().json()['blockers']


@pytest.mark.parametrize('proof',['missing','stale','revision','RETRYING','valid'])
def test_native_export_is_required_only_when_explicitly_deployed_without_extra_participant(ready,monkeypatch,proof):
    engine,root,_=ready
    # OFF is the same mandatory runtime, even without optional exporter files.
    assert probe().json()['ready'] is True
    monkeypatch.setenv('RAIJIN_CONSOLE_EXPORT_NATIVE_REQUIRED','1')
    role='console-detailed-export'
    if proof!='missing':
        (root/(role+'.json')).write_text(json.dumps({'component':role,
            'revision':'c'*40 if proof=='revision' else REVISION,
            'state':'RETRYING' if proof=='RETRYING' else 'READY',
            'updated_at':(main.utcnow()-timedelta(seconds=90 if proof=='stale' else 0)).isoformat()}))
    response=probe().json()
    assert response['ready']==(proof=='valid')
    assert (role in response['blockers'])==(proof!='valid')
    with engine.connect() as connection:
        assert connection.scalar(text('SELECT count(*) FROM maintenance_participants'))==len(maintenance.COMPONENTS)
        assert connection.scalar(text("SELECT count(*) FROM maintenance_participants WHERE component='raikou-kei'"))==1
    assert maintenance.status(engine)['active']


@pytest.mark.parametrize('value',['true','', '2'])
def test_invalid_optional_exporter_requirement_never_silently_disables_readiness(ready,monkeypatch,value):
    monkeypatch.setenv('RAIJIN_CONSOLE_EXPORT_NATIVE_REQUIRED',value)
    result=probe().json()
    assert result['ready'] is False and 'exporter_configuration' in result['blockers']


def test_a_pending_database_probe_does_not_queue_more_database_work(ready):
    main.UPDATE_READINESS_DB_LOCK.acquire()
    try:
        result=probe().json()
        assert result['ready'] is False and result['blockers']==['probe_busy']
    finally:main.UPDATE_READINESS_DB_LOCK.release()
