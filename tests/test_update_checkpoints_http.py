from datetime import timedelta
import json

from app import main, maintenance
from test_maintenance_http import http_runtime, client_for
from app import backup_config
from test_maintenance_postgres import postgres


def test_installed_notes_ignore_available_and_stale_revisions(http_runtime, monkeypatch, tmp_path):
    path='/api/admin/updates/release-notes'
    result=tmp_path/'result.json'
    monkeypatch.setenv('RAIJIN_UPDATE_RESULT_FILE', str(result))
    monkeypatch.setattr(main,'RAIJIN_BUILD_REVISION','a'*40)
    result.write_text(json.dumps(dict(state='AVAILABLE',current_revision='a'*40,
        impact=dict(commits=[dict(revision='b'*40,subject='future')]))))
    assert client_for('VIEWER').get(path).status_code==403
    admin=client_for('ADMIN')
    assert admin.get(path).json()['impact'] is None
    rows=[dict(revision=f'{i:040x}',subject=str(i)) for i in range(105)]
    rows[0]['release_note'] = dict(title='Título', description='Descrição')
    rows[1]['release_skip'] = True
    (tmp_path/'last-success.json').write_text(json.dumps(dict(state='SUCCEEDED',
        current_revision='a'*40,impact=dict(commits=rows,secret='ignored'))))
    response=admin.get(path)
    assert response.headers['cache-control']=='no-store'
    assert response.json()['impact']==dict(commits=rows,commit_count=105,commits_truncated=False)
    monkeypatch.setattr(main,'RAIJIN_BUILD_REVISION','c'*40)
    assert admin.get(path).json()['impact'] is None


def test_checkpoint_snapshot_is_admin_only_correlated_and_read_only(http_runtime, monkeypatch):
    engine, _ = http_runtime
    run = maintenance.enter(engine, actor='test', reason='update')
    maintenance.admit(engine, 'raikou-shin', worker=True)
    maintenance.admit(engine, 'raikou-sei', worker=True)
    with engine.begin() as connection:
        connection.execute(maintenance.operations.insert().values(id='c'*32, component='raikou-sei',
            process_id='d'*32, generation=run['generation']-1, started_at=main.utcnow()-timedelta(hours=1)))
        connection.execute(maintenance.participants.update().where(maintenance.participants.c.component=='raikou-sei')
            .values(last_seen_at=main.utcnow()-timedelta(hours=1)))
    monkeypatch.setattr(main, 'console_update_control_state', lambda: {'request_id':'a'*32,
        'maintenance_id':run['execution_id'], 'state':'DRAINING'})
    path='/api/admin/updates/checkpoints?request_id='+'a'*32
    assert client_for('VIEWER').get(path).status_code == 403
    result=client_for('ADMIN').get(path)
    assert result.status_code == 200, result.text
    states={item['component']:item['state'] for item in result.json()['workers']}
    assert states['raikou-shin']=='HELD'
    assert states['raikou-sei']=='WORKING'
    assert states['raikou-ko']=='UNKNOWN'
    assert result.json()['blockers']==[{'category':'operation'}]
    with engine.connect() as connection:
        assert connection.execute(maintenance.operations.select()).first() is not None
        assert connection.execute(maintenance.control.select()).mappings().one()['state']=='DRAINING'
    assert client_for('ADMIN').get('/api/admin/updates/checkpoints?request_id='+'b'*32).status_code==409
    monkeypatch.setattr(main, 'console_update_control_state', lambda: {'request_id':'a'*32,
        'maintenance_id':run['execution_id'], 'state':'BACKING_UP'})
    assert client_for('ADMIN').get(path).json()['workers']==result.json()['workers']
    assert not client_for('ADMIN').get(path).json()['blockers']
    monkeypatch.setattr(main, 'console_update_control_state', lambda: {'request_id':'a'*32,
        'maintenance_id':'f'*32, 'state':'BACKING_UP'})
    assert client_for('ADMIN').get(path).status_code==409
    monkeypatch.setattr(main, 'console_update_control_state', lambda: {'request_id':'a'*32,
        'maintenance_id':run['execution_id'], 'state':'DEPLOYING'})
    assert client_for('ADMIN').get(path).status_code==409


def test_backup_progress_is_correlated_read_only_and_admin_only(http_runtime,monkeypatch):
    engine,_=http_runtime
    monkeypatch.setattr(main,'console_update_control_state',lambda:{'request_id':'a'*32,'state':'BACKING_UP'})
    path='/api/admin/updates/backup-progress?request_id='+'a'*32
    assert client_for('VIEWER').get(path).status_code==403
    assert client_for('ADMIN').get(path).json()['backup'] is None
    with engine.begin() as connection:
        connection.execute(backup_config.executions.insert().values(id='c'*32,kind='update',state='UPLOADING',
            request_id='a'*32,configuration_revision=1,started_at=main.utcnow()))
        connection.execute(backup_config.executions.insert().values(id='d'*32,kind='update',state='SUCCEEDED',
            request_id='b'*32,configuration_revision=1,started_at=main.utcnow()))
    response=client_for('ADMIN').get(path)
    assert response.status_code==200
    assert response.json()['backup']['state']=='UPLOADING'
    assert response.json()['current_copy_bytes'] is None
    assert client_for('ADMIN').get('/api/admin/updates/backup-progress?request_id='+'b'*32).status_code==409
    monkeypatch.setattr(main, 'console_update_control_state', lambda: {'request_id':'a'*32,
        'state':'DEPLOYING'})
    assert client_for('ADMIN').get(path).status_code==409


def test_backup_copy_progress_only_uses_correlated_pg_dump(postgres,monkeypatch):
    import time
    from concurrent.futures import ThreadPoolExecutor
    from sqlalchemy import text
    from sqlalchemy.orm import Session
    backup_config.metadata.create_all(postgres)
    with postgres.begin() as connection:
        connection.execute(backup_config.executions.insert().values(id='c'*32,kind='update',state='PREPARING',
            request_id='a'*32,configuration_revision=1,started_at=main.utcnow()))
        connection.execute(backup_config.executions.insert().values(id='d'*32,kind='update',state='PREPARING',
            request_id='b'*32,configuration_revision=1,started_at=main.utcnow()))
    monkeypatch.setattr(main,'console_update_control_state',lambda:{'request_id':'a'*32,'state':'BACKING_UP'})
    def dump():
        with postgres.connect() as connection:
            connection.execute(text("SELECT set_config('application_name', :name, false)"),{'name':'raijin_backup_'+'c'*32})
            with connection.connection.driver_connection.cursor() as cursor:
                with cursor.copy('COPY (SELECT n, pg_sleep(0.01) FROM generate_series(1,600) n) TO STDOUT') as stream:
                    for _ in stream:pass
    with ThreadPoolExecutor(max_workers=1) as pool:
        future=pool.submit(dump)
        value=None
        for _ in range(100):
            with Session(postgres) as session:
                value=main.console_update_backup_progress('a'*32,session)
            if value['current_copy_bytes'] is not None:break
            time.sleep(.05)
        assert value['backup']['state']=='PREPARING'
        assert isinstance(value['current_copy_bytes'],int) and value['current_copy_bytes']>=0
        monkeypatch.setattr(main,'console_update_control_state',lambda:{'request_id':'b'*32,'state':'BACKING_UP'})
        with Session(postgres) as session:
            assert main.console_update_backup_progress('b'*32,session)['current_copy_bytes'] is None
        future.result(timeout=15)


def test_backup_staging_size_requires_matching_fresh_execution(http_runtime,monkeypatch):
    from sqlalchemy.orm import Session
    engine,root=http_runtime
    backup_config.metadata.create_all(engine)
    with engine.begin() as connection:
        connection.execute(backup_config.executions.insert().values(id='c'*32,kind='update',state='PREPARING',
            request_id='a'*32,configuration_revision=1,started_at=main.utcnow()))
    monkeypatch.setattr(main,'console_update_control_state',lambda:{'request_id':'a'*32,'state':'BACKING_UP'})
    metric={'request_id':'a'*32,'execution_id':'c'*32,'size_bytes':12345,'dump_complete':False,
            'observed_at':main.utcnow().isoformat()}
    path=root/'backup-size.json'
    def read():
        with Session(engine) as session:return main.console_update_backup_progress('a'*32,session)['dump_size']
    path.write_text(json.dumps(metric))
    assert read()=={'size_bytes':12345,'complete':False}
    metric['execution_id']='d'*32;path.write_text(json.dumps(metric));assert read() is None
    metric.update(execution_id='c'*32,observed_at=(main.utcnow()-timedelta(minutes=1)).isoformat())
    path.write_text(json.dumps(metric));assert read() is None
    metric['dump_complete']=True;path.write_text(json.dumps(metric))
    assert read()=={'size_bytes':12345,'complete':True}


def test_backup_host_stages_are_bound_to_request_and_backup_execution(http_runtime,monkeypatch):
    from sqlalchemy.orm import Session
    from app.update_backup_progress import write_progress
    engine,root=http_runtime
    backup_config.metadata.create_all(engine)
    with engine.begin() as connection:
        connection.execute(backup_config.executions.insert().values(id='c'*32,kind='update',state='PREPARING',
            request_id='a'*32,configuration_revision=1,started_at=main.utcnow()))
    monkeypatch.setattr(main,'console_update_control_state',lambda:{'request_id':'a'*32,'state':'BACKING_UP'})
    (root/'result.json').write_text(json.dumps({'request_id':'a'*32,'state':'BACKING_UP'}))
    write_progress(root,'a'*32,'c'*32,'init')
    write_progress(root,'a'*32,'c'*32,'start','backup-space')
    with Session(engine) as session:
        stages=main.console_update_backup_progress('a'*32,session)['stages']
        assert stages[0]['id']=='backup-space' and stages[0]['state']=='RUNNING'
    path=root/'backup-progress.json'
    data=json.loads(path.read_text());data['execution_id']='d'*32;path.write_text(json.dumps(data))
    with Session(engine) as session:
        assert main.console_update_backup_progress('a'*32,session)['stages'] is None
