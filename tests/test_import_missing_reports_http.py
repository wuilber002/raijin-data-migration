"""Real middleware/CSV body delivery, ownership, maintenance and audit links."""
import csv
import io
import json
import asyncio
from types import SimpleNamespace

from fastapi.testclient import TestClient
from sqlalchemy import func, select

from app import main as m, import_missing_reports as reports, maintenance
from test_maintenance_http import client_for, http_runtime, attach_import_route


def setup_source(monkeypatch):
    monkeypatch.setattr(m,'release_dynamic_restore_horizon',lambda *_:0)
    with m.SessionLocal() as session:
        source=m.Source(name='missing-consent',s3_bucket='missing-bucket',aws_region='us-east-1',destination_bucket='target',status='DISCOVERED')
        attach_import_route(source)
        session.add(source);session.flush()
        session.add(m.ObjectRecord(source_id=source.id,object_key='found',size_bytes=6,storage_class='DEEP_ARCHIVE',state=m.ObjectState.DISCOVERED))
        session.commit()
        return source.id,dict(content='s3://missing-bucket/found\ns3://missing-bucket/absent-a\ns3://missing-bucket/absent-b',
                              max_bytes=10,restore_days=4,restore_tier='BULK')


def test_complete_download_and_owner_consent_are_mandatory_and_auditable(http_runtime,monkeypatch):
    source_id,body=setup_source(monkeypatch)
    base=f'/api/sources/{source_id}/waves'
    prepare=f'{base}/import-pipeline/missing-report'
    assert TestClient(m.app).post(prepare,json=body).status_code==401
    assert client_for('VIEWER').post(prepare,json=body).status_code==403
    owner=client_for('OPERATOR');admin=client_for('ADMIN')
    assert owner.post(prepare,json=body,headers={'x-raijin-csrf-token':'wrong'}).status_code==403
    response=owner.post(prepare,json=body)
    assert response.status_code==200,response.text
    report=response.json();identity=report['report_id']
    with m.SessionLocal() as current:
        owner_id=current.scalar(select(m.ConsoleUser.id).where(m.ConsoleUser.username=='operator'))
        assert current.scalar(select(func.count(m.WaveCreationConfiguration.id)))==0
        assert current.scalar(select(func.count(m.DiscoveryJob.id)))==0
    creation={**body,'missing_report_id':identity,'accept_missing':True}
    confirm=f'{base}/import-pipeline/missing-reports/{identity}/confirm'
    assert owner.post(f'{base}/import-pipeline',json=creation).status_code==409
    assert owner.post(confirm,json=creation).status_code==409
    assert client_for('VIEWER').get(report['download_url']).status_code==404
    assert admin.get(report['download_url']).status_code==200
    assert owner.post(confirm,json=creation).status_code==409,'An auditor download is not the owner download'
    download=owner.get(report['download_url'])
    assert download.status_code==200 and 'attachment;' in download.headers['content-disposition']
    assert 'no-store' in download.headers['cache-control']
    records=list(csv.DictReader(io.StringIO(download.content.decode('utf-8-sig'))))
    assert len(records)==2 and records[1]['s3_uri'].endswith('/absent-b')
    with m.SessionLocal() as current:
        assert reports.get(current,source_id,identity,owner_id)['delivered_at'] is not None
    assert owner.post(f'{base}/import-pipeline',json=creation).status_code==409
    assert owner.post(confirm,json=creation,headers={'x-raijin-csrf-token':'wrong'}).status_code==403
    assert owner.post(confirm,json=creation).status_code==200
    result=owner.post(f'{base}/import-pipeline',json=creation)
    assert result.status_code==201,result.text
    assert result.json()['objects']==1
    with m.SessionLocal() as current:
        config=current.scalar(select(m.WaveCreationConfiguration))
        parameters=json.loads(config.parameters_json)
        assert parameters['missing_report_id']==identity and parameters['excluded_missing_objects']==2
        assert reports.get(current,source_id,identity,owner_id)['configuration_id']==config.id
        assert current.scalar(select(func.count(m.ObjectRecord.id)))==1
    # The exact CSV remains available for later audit after use/expiry.
    assert owner.get(report['download_url']).content==download.content
    assert admin.get(report['download_url']).content==download.content


def test_maintenance_blocks_new_work_but_allows_revoking_an_abandoned_consent(http_runtime,monkeypatch):
    source_id,body=setup_source(monkeypatch)
    owner=client_for('OPERATOR')
    base=f'/api/sources/{source_id}/waves'
    report=owner.post(f'{base}/import-pipeline/missing-report',json=body).json()
    maintenance.enter(http_runtime[0],actor='test',reason='update')
    assert owner.post(f'{base}/import-pipeline/missing-report',json=body).status_code==423
    assert owner.get(report['download_url']).status_code==423
    path=f"{base}/missing-reports/{report['report_id']}"
    assert owner.delete(path,headers={'x-raijin-csrf-token':'wrong'}).status_code==403
    assert owner.delete(path).status_code==200
    with m.SessionLocal() as current:
        assert current.scalar(select(reports.reports.c.cancelled_at)) is not None
        assert current.scalar(select(func.count(m.Wave.id)))==0
        assert current.scalar(select(func.count()).select_from(reports.reports))==1


def test_incomplete_csv_iterator_does_not_acknowledge_delivery(http_runtime,monkeypatch):
    source_id,body=setup_source(monkeypatch)
    owner=client_for('OPERATOR')
    report=owner.post(f'/api/sources/{source_id}/waves/import-pipeline/missing-report',json=body).json()
    with m.SessionLocal() as session:
        actor=session.scalar(select(m.ConsoleUser.id).where(m.ConsoleUser.username=='operator'))
        request=SimpleNamespace(state=SimpleNamespace(console_principal={'id':actor,'role':'OPERATOR'}))
        response=m.download_import_missing_report(source_id,report['report_id'],request,session)
        async def incomplete():
            chunk=await response.body_iterator.__anext__()
            assert chunk.startswith(b'\xef\xbb\xbf')
            await response.body_iterator.aclose()
        asyncio.run(incomplete())
    with m.SessionLocal() as session:
        assert reports.get(session,source_id,report['report_id'],actor)['delivered_at'] is None
