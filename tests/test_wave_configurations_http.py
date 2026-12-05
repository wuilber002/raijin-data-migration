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
        source=m.Source(name='http-config',s3_bucket='config-bucket',aws_region='us-east-1',destination_bucket='target')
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
