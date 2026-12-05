"""The existing authenticated HTTP workflow serves the new native format."""
import time

from sqlalchemy import select

from app import console_read_models as rm,console_export_runtime as runtime,console_export_jobs as jobs
from app import console_export_inputs as inputs,console_export_report_integrity as integrity
from app import console_export_report_snapshot as frozen,console_export_report_values as values
from test_console_export_http import service,http_runtime,pricing_postgres,request,BASE
from test_maintenance_http import client_for


def test_viewer_native_request_download_and_owner_boundary_have_no_whole_report_fallback(service,monkeypatch):
    rm.facts.metadata.create_all(service.engine)
    with service.engine.begin() as connection:
        assert integrity.install(connection)
        current=rm.state(connection);tenant=current['tenant_id']
        for kind in ('sources','waves','objects','transfer_lane_segments'):
            connection.execute(rm.facts.checkpoint.insert().values(tenant_id=tenant,entity_type=kind,cursor_id=0,done=True))
        source=values.encode('sources',dict(id=11,name='dummy-source'))
        wave=values.encode('waves',dict(id=31,source_id=11,name='native-http-wave',status='TRANSFERRING',predicted_transfer_seconds=0))
        connection.execute(rm.ledger.insert(),[dict(tenant_id=tenant,entity_type=kind,entity_id=identity,payload_json=rm.dumps(payload))
            for kind,identity,payload in [('sources',11,dict(source,s=11,t='CONFIGURED')),('waves',31,dict(wave,s=11,t='TRANSFERRING'))]])
        connection.execute(rm.facts.facts.insert().values(tenant_id=tenant,entity_type='waves',entity_id=31,source_id=11,
            attempted=False,pending=False,scheduled=False,expiry_accounted=True))
        connection.execute(rm.cells.insert().values(tenant_id=tenant,scope_type='wave',scope_id=31,dimension='all:TRANSFERRED:STANDARD',
            metrics_json=rm.dumps(dict(objects=1,bytes=123,transferred_objects=1,transferred_bytes=123))))
    def forbidden(*_a,**_k):raise AssertionError('Native HTTP export revisited the whole JSON report')
    monkeypatch.setattr(inputs,'capture_source_report',forbidden)
    created=request(service);assert created.status_code==202,created.text
    identity=created.json()['job_id']
    for _ in range(30):
        with rm.projection_transaction(service.engine) as connection:
            deadline=time.monotonic()+10
            connection.info['console_projection_budget']=(connection.get_transaction(),deadline)
            connection.info['console_export_capture_boundary']=connection.get_transaction()
            runtime.guarded_advance(connection,rm.state(connection),jobs.now(),100,deadline=deadline)
        status=service.viewer.get(f'{BASE}/{identity}');assert status.status_code==200
        assert status.json()['state']!='FAILED',status.text
        if status.json()['state']=='READY':break
    else:raise AssertionError('Native HTTP job did not finish')
    response=service.viewer.get(f'{BASE}/{identity}/download')
    assert response.status_code==200,response.text
    assert response.headers['content-disposition']=='attachment; filename="source-11-report.csv"'
    assert int(response.headers['content-length'])==len(response.content)
    assert b'dummy-source,31,native-http-wave,TRANSFERRING,1,123,1,123,0,' in response.content
    assert client_for('ADMIN').get(f'{BASE}/{identity}/download').status_code==404
    with service.engine.connect() as connection:
        assert connection.execute(select(inputs.frames.c.input_id)).first() is None
        assert connection.scalar(select(frozen.frames.c.state).where(frozen.frames.c.input_id==identity))=='SEALED'
