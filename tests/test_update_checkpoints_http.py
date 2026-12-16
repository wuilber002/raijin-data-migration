from datetime import timedelta

from app import main, maintenance
from test_maintenance_http import http_runtime, client_for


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
    with engine.connect() as connection:
        assert connection.execute(maintenance.operations.select()).first() is not None
        assert connection.execute(maintenance.control.select()).mappings().one()['state']=='DRAINING'
    assert client_for('ADMIN').get('/api/admin/updates/checkpoints?request_id='+'b'*32).status_code==409
    monkeypatch.setattr(main, 'console_update_control_state', lambda: {'request_id':'a'*32,
        'maintenance_id':run['execution_id'], 'state':'BACKING_UP'})
    assert client_for('ADMIN').get(path).json()['workers']==result.json()['workers']
    monkeypatch.setattr(main, 'console_update_control_state', lambda: {'request_id':'a'*32,
        'maintenance_id':'f'*32, 'state':'BACKING_UP'})
    assert client_for('ADMIN').get(path).status_code==409
    monkeypatch.setattr(main, 'console_update_control_state', lambda: {'request_id':'a'*32,
        'maintenance_id':run['execution_id'], 'state':'DEPLOYING'})
    assert client_for('ADMIN').get(path).status_code==409
