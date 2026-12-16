"""Real HTTP auth, CSRF and maintenance for configuration mutations."""
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import func, select

from app import main as m, maintenance
from test_maintenance_http import client_for, http_runtime
from test_wave_configurations import imported, dynamic, edit_payload


@pytest.fixture
def configurations(http_runtime,monkeypatch):
    monkeypatch.setattr(m,'release_dynamic_restore_horizon',lambda *_:0)
    with m.SessionLocal() as session:
        connection=m.AwsConnection(label='http-config',secret_ocid='http-config-secret',
            aws_account_id='123456789012',default_region='us-east-1',control_bucket='control')
        profile=m.AwsConnectionRegion(aws_connection=connection,aws_region='us-east-1',
            control_bucket='control',active=True,s3_addressing_style='auto')
        source=m.Source(name='http-config',s3_bucket='config-bucket',aws_region='us-east-1',
            aws_bucket_region='us-east-1',aws_connection=connection,aws_connection_region=profile,destination_bucket='target')
        m.freeze_source_endpoint_configuration(source,connection)
        session.add(source);session.flush()
        objects=[m.ObjectRecord(source_id=source.id,object_key=f'object-{i}',size_bytes=6,
            storage_class='STANDARD',state=m.ObjectState.DISCOVERED) for i in range(10)]
        session.add_all(objects);session.commit()
        first,a=imported(session,source,objects[:5]);second,b=dynamic(session,source)
        return dict(source=source.id,active=a.id,queued=b.id,body=edit_payload(b).model_dump())


def test_readonly_get_operator_edit_csrf_and_maintenance(configurations,http_runtime):
    ids=configurations;path=f"/api/sources/{ids['source']}/wave-configurations"
    assert TestClient(m.app).get(path).status_code==401
    viewer=client_for('VIEWER')
    assert len(viewer.get(path).json()['items'])==2
    assert viewer.put(f"{path}/{ids['queued']}",json=ids['body']).status_code==403
    assert viewer.delete(f"{path}/{ids['queued']}?revision=1").status_code==403
    operator=client_for('OPERATOR')
    assert operator.put(f"{path}/{ids['queued']}",json=ids['body'],headers={'x-raijin-csrf-token':'wrong'}).status_code==403
    assert operator.put(f"{path}/{ids['queued']}",data=str(ids['body'])).status_code==422
    result=operator.put(f"{path}/{ids['queued']}",json=ids['body'])
    assert result.status_code==200,result.text
    assert result.json()['revision']==2
    assert operator.put(f"{path}/{ids['queued']}",json=ids['body']).status_code==409
    assert operator.delete(f"{path}/{ids['queued']}?revision=1").status_code==409
    engine,_=http_runtime
    maintenance.enter(engine,actor='test',reason='admission')
    assert operator.delete(f"{path}/{ids['queued']}?revision=2").status_code==423
    assert operator.put(f"{path}/{ids['queued']}",json={**ids['body'],'revision':2}).status_code==423
    assert viewer.get(path).status_code==200


def test_managed_list_waits_and_legacy_viewer_contract_is_preserved(configurations, monkeypatch):
    path=f"/api/sources/{configurations['source']}/wave-configurations"
    admitted=[]
    monkeypatch.setattr(m.console_read_admission,'try_admit',
        lambda _session,family,scope: admitted.append((family,scope)) or False)
    original=m.wave_configurations.data_totals.for_page
    calls=[]
    def counted(*args,**kwargs):
        calls.append(True)
        return original(*args,**kwargs)
    monkeypatch.setattr(m.wave_configurations.data_totals,'for_page',counted)
    viewer=client_for('VIEWER')
    result=viewer.get(path+'?managed_read=true')
    assert result.status_code==202 and result.json()['raijin_async_read']['state']=='WAITING'
    assert admitted==[('wave-configurations',configurations['source'])] and calls==[]
    legacy=viewer.get(path)
    assert legacy.status_code==200 and len(legacy.json()['items'])==2 and calls==[True]


def test_viewer_can_calculate_display_totals_but_not_bypass_csrf_or_maintenance(configurations,http_runtime):
    ids=configurations
    path=f"/api/sources/{ids['source']}/wave-configurations/{ids['queued']}/data-totals"
    assert TestClient(m.app).post(path).status_code==401
    viewer=client_for('VIEWER')
    assert viewer.post(path,headers={'x-raijin-csrf-token':'wrong'}).status_code==403
    response=viewer.post(path)
    assert response.status_code==200,response.text
    assert response.json()['objects']==5 and response.json()['size_bytes']==30
    assert viewer.post(path).json()==response.json()
    with m.SessionLocal() as current:
        config=current.get(m.WaveCreationConfiguration,ids['queued'])
        assert config.revision==1
        assert current.scalar(select(func.count(m.Wave.id)).where(m.Wave.pipeline_run_id==config.pipeline_run_id))==0
        assert current.scalar(select(func.count(m.Task.id)))==0
    engine,_=http_runtime
    maintenance.enter(engine,actor='test',reason='counting is admitted local work')
    assert viewer.post(path).status_code==423
    listing=viewer.get(f"/api/sources/{ids['source']}/wave-configurations").json()
    data=next(item['data_totals'] for item in listing['items'] if item['id']==ids['queued'])
    assert data['objects']==5 and data['size_bytes']==30


def test_remove_is_queued_only_and_does_not_create_restore_tasks(configurations):
    ids=configurations;path=f"/api/sources/{ids['source']}/wave-configurations";operator=client_for('OPERATOR')
    assert operator.delete(f"{path}/{ids['active']}?revision=1").status_code==409
    result=operator.delete(f"{path}/{ids['queued']}?revision=1")
    assert result.status_code==200,result.text
    assert len(operator.get(path).json()['items'])==1
    assert operator.delete(f"{path}/{ids['queued']}?revision=1").status_code==404
    with m.SessionLocal() as session:
        assert session.scalar(select(func.count(m.Task.id)))==0
        assert m.runtime_settings(session).continuous_transfer_drain_requested


def test_busy_response_is_explicit_and_next_http_request_rechecks_maintenance(configurations,http_runtime,monkeypatch):
    from sqlalchemy.exc import DBAPIError
    from types import SimpleNamespace
    ids=configurations;path=f"/api/sources/{ids['source']}/wave-configurations/{ids['queued']}?revision=1"
    original=m.wave_configurations.lock_source
    def busy(session, source_id, **kwargs):
        class BusySession:
            def scalar(self, _query):
                error=DBAPIError('held source',{},Exception('busy'))
                error.orig=SimpleNamespace(sqlstate='55P03')
                raise error
        return original(BusySession(),source_id,**kwargs)
    monkeypatch.setattr(m.wave_configurations,'lock_source',busy)
    operator=client_for('OPERATOR')
    first=operator.delete(path)
    assert first.status_code==409
    assert first.headers['X-Raijin-Error-Code']=='SOURCE_CONFIGURATION_BUSY'
    monkeypatch.setattr(m.wave_configurations,'lock_source',original)
    engine,_=http_runtime
    maintenance.enter(engine,actor='test',reason='maintenance between attempts')
    second=operator.delete(path)
    assert second.status_code==423 and 'X-Raijin-Error-Code' not in second.headers
    with m.SessionLocal() as session:
        assert session.get(m.WaveCreationConfiguration,ids['queued']) is not None
        assert session.scalar(select(func.count(m.Event.id)).where(m.Event.kind=='WAVE_CONFIGURATION_REMOVED'))==0


def test_extra_fields_and_foreign_source_cannot_change_selection(configurations):
    ids=configurations;operator=client_for('OPERATOR')
    path=f"/api/sources/{ids['source']}/wave-configurations/{ids['queued']}"
    assert operator.put(path,json={**ids['body'],'prefix':'steal/'}).status_code==422
    assert operator.get(f"/api/sources/{ids['source']}/wave-configurations?limit=100000").status_code==422
    with m.SessionLocal() as session:
        foreign=m.Source(name='foreign',s3_bucket='foreign',aws_region='us-east-1',destination_bucket='other')
        session.add(foreign);session.commit();source_id=foreign.id
    assert operator.put(f"/api/sources/{source_id}/wave-configurations/{ids['queued']}",json=ids['body']).status_code==404
    assert operator.delete(f"/api/sources/{source_id}/wave-configurations/{ids['queued']}?revision=1").status_code==404


def test_wave_history_returns_creation_timestamp_for_viewers(configurations):
    ids=configurations
    path=f"/api/sources/{ids['source']}/wave-configurations/{ids['active']}/waves?limit=1"
    assert TestClient(m.app).get(path).status_code==401
    response=client_for('VIEWER').get(path)
    assert response.status_code==200,response.text
    item=response.json()['items'][0]
    from datetime import datetime
    with m.SessionLocal() as session:
        wave=session.get(m.Wave,item['id'])
        assert datetime.fromisoformat(item['created_at'])==wave.created_at
        assert item['name']==wave.name
