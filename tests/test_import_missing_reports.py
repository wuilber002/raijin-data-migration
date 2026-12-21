"""Missing imports need durable delivery AND consent; never a client-only flag."""
import csv
from datetime import timedelta
import hashlib
import io
import json
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from sqlalchemy import func, select, update

from app import main as m, import_missing_reports as reports
from test_restored_transfer_priority import session
from test_wave_configurations import inventory
from test_import_discovery import setup as targeted_setup, payload as discovery_payload, run as run_discovery


def test_managed_preview_matches_confirmation_without_loading_full_objects(session):
    from sqlalchemy import event
    from time import perf_counter

    source=m.Source(id=34,name='preview',s3_bucket='preview',aws_region='us-east-1',destination_bucket='dest')
    session.add(source)
    session.flush()
    session.add(m.DynamicPipelineRun(id=7,source_id=34,status='IN_PROGRESS'))
    session.flush()
    session.execute(m.ObjectRecord.__table__.insert(),[
        dict(id=i,source_id=34,object_key=f'file-{i}',size_bytes=i,version_id=str(i),etag='v',
             storage_class='GLACIER' if i%2 else 'STANDARD',is_current_revision=i!=6,
             state=m.ObjectState.WAVE_ASSIGNED if i==4 else m.ObjectState.DISCOVERED)
        for i in range(1,1289)])
    session.add(m.ImportPipelineItem(id=1,object_id=3,pipeline_run_id=7,sequence=1))
    now=m.utcnow()
    session.execute(m.import_discovery.drafts.insert().values(id='draft',source_id=34,owner_id=1,
        job_id=1,content_hash='x',source_hash='x',state='RUNNING',total=2,completed=2,found=2,
        created_at=now,expires_at=now+timedelta(minutes=5)))
    session.execute(m.import_discovery.holds.insert(),[
        dict(object_id=i,draft_id='draft',expires_at=now+timedelta(minutes=delay))
        for i,delay in [(1,5),(2,-5)]])
    session.commit()
    data=m.PrioritizedWaveImport(content='\n'.join(f's3://preview/file-{i}' for i in
        [*range(1288,0,-1),2,2000]),max_bytes=1024,restore_days=3,restore_tier='BULK')
    statements=[]
    def observe(_conn,_cursor,sql,*_args):
        statements.append(' '.join(sql.lower().split()))

    for storage in ('','GLACIER'):
        payload=data.model_copy(update={'storage_class':storage})
        expected=m.prioritized_wave_import_response(m.prioritized_wave_import_preview(session,source,payload,lock=True))
        session.rollback()
        statements.clear()
        event.listen(session.bind,'before_cursor_execute',observe)
        try:
            started=perf_counter()
            actual=m.preview_prioritized_wave_import(34,payload,session=session,managed_read=True)
            print(session.bind.dialect.name,storage or 'all',len(statements),round(perf_counter()-started,4))
        finally:
            event.remove(session.bind,'before_cursor_execute',observe)
        assert actual==expected
        assert actual['missing']==2 and actual['duplicates_ignored']==1
        assert actual['unavailable']==(2 if storage else 3)
        batches=[sql for sql in statements if 'objects.object_key in (' in sql]
        assert len(batches)==3
        assert all('objects.destination_object_key' not in sql and 'for update' not in sql for sql in batches)
        assert not any(' from import_discovery_holds where' in sql and ' from objects ' not in sql for sql in statements)
        session.rollback()


def request(actor=7):
    return SimpleNamespace(state=SimpleNamespace(console_principal={'id':actor,'username':f'user-{actor}','role':'OPERATOR'}))


def payload(source, objects):
    keys=[obj.object_key for obj in objects[:3]]+['missing-a','missing-b','missing-a']
    return m.PrioritizedWaveImport(content='\n'.join(f's3://{source.s3_bucket}/{key}' for key in keys),
        max_bytes=10,restore_days=4,restore_tier='BULK')


def approved(session,source,data,mode='import-pipeline'):
    report=reports.prepare(session,source.id,data,mode,7,'user-7')
    reports.delivered(session.bind,source.id,report['report_id'],7)
    data=data.model_copy(update={'missing_report_id':report['report_id'],'accept_missing':True})
    reports.confirm(session,source.id,report['report_id'],data,mode,7)
    return report,data


@pytest.mark.parametrize('mode',['import-pipeline','prioritized-import'])
def test_found_only_import_requires_csv_and_consent_and_keeps_durable_audit(inventory,mode):
    session,source,objects=inventory
    data=payload(source,objects)
    create=m.create_import_continuous_pipeline if mode=='import-pipeline' else m.create_prioritized_import_waves
    with pytest.raises(HTTPException) as error:create(source.id,data,session,request())
    assert error.value.status_code==409
    session.rollback()
    assert session.scalar(select(func.count(m.WaveCreationConfiguration.id)))==0
    report=reports.prepare(session,source.id,data,mode,7,'user-7')
    assert reports.prepare(session,source.id,data,mode,7,'user-7')['report_id']==report['report_id']
    selected=data.model_copy(update={'missing_report_id':report['report_id'],'accept_missing':True})
    with pytest.raises(HTTPException):reports.confirm(session,source.id,report['report_id'],selected,mode,7)
    session.rollback()
    with pytest.raises(HTTPException):create(source.id,selected,session,request())
    session.rollback()
    reports.delivered(session.bind,source.id,report['report_id'],7)
    with pytest.raises(HTTPException):create(source.id,selected,session,request())
    session.rollback()
    reports.confirm(session,source.id,report['report_id'],selected,mode,7)
    result=create(source.id,selected,session,request())
    assert result['objects']==3 and result['bytes']==18
    config=session.scalar(select(m.WaveCreationConfiguration))
    row=reports.get(session,source.id,report['report_id'],7)
    assert row['configuration_id']==config.id and row['delivered_at'] and row['confirmed_at'] and row['consumed_at']
    parameters=json.loads(config.parameters_json)
    assert parameters['excluded_missing_objects']==2 and parameters['missing_report_id']==row['id']
    assert parameters['exclusion_accepted_by']==7 and parameters['missing_report_sha256']==row['csv_hash']
    body=session.scalar(select(reports.reports.c.csv_body).where(reports.reports.c.id==row['id']))
    assert body.startswith(b'\xef\xbb\xbf') and hashlib.sha256(body).hexdigest()==row['csv_hash']
    records=list(csv.DictReader(io.StringIO(body.decode('utf-8-sig'))))
    assert [item['s3_uri'] for item in records]==[f's3://{source.s3_bucket}/missing-a',f's3://{source.s3_bucket}/missing-b']
    assert all(item['motivo']=='Não encontrado no discovery atual' for item in records)
    assert session.scalar(select(func.count(m.ObjectRecord.id)))==12
    assert session.scalar(select(func.count(m.Task.id)))==0
    events=list(session.scalars(select(m.Event).where(m.Event.kind.like('IMPORT_MISSING_%'))))
    assert {event.kind for event in events}=={'IMPORT_MISSING_REPORT_PREPARED','IMPORT_MISSING_CSV_DELIVERED',
        'IMPORT_MISSING_EXCLUSIONS_CONFIRMED','IMPORT_MISSING_EXCLUSIONS_APPLIED'}
    assert all('missing-a' not in event.message for event in events)
    with pytest.raises(HTTPException):create(source.id,selected,session,request())
    assert session.scalar(select(func.count(m.WaveCreationConfiguration.id)))==1


@pytest.mark.parametrize('change',['file','source-generation','selected-size','newly-found','expired','cancelled','owner','mode','withdrawn','unavailable'])
def test_changed_or_unapproved_selection_cannot_reuse_the_report(inventory,change):
    session,source,objects=inventory
    report,data=approved(session,source,payload(source,objects))
    actor=7
    if change=='file':data=data.model_copy(update={'content':data.content+'\n# changed file'})
    elif change=='source-generation':source.discovery_generation+=1
    elif change=='selected-size':objects[0].size_bytes+=1
    elif change=='newly-found':session.add(m.ObjectRecord(source_id=source.id,object_key='missing-a',size_bytes=1,state=m.ObjectState.DISCOVERED))
    elif change=='expired':session.execute(update(reports.reports).values(expires_at=m.utcnow()-timedelta(seconds=1)))
    elif change=='cancelled':reports.cancel(session,source.id,report['report_id'],7)
    elif change=='owner':actor=8
    elif change=='mode':session.execute(update(reports.reports).values(mode='prioritized-import'))
    elif change=='withdrawn':reports.confirm(session,source.id,report['report_id'],data.model_copy(update={'accept_missing':False}),'import-pipeline',7)
    elif change=='unavailable':objects[0].state=m.ObjectState.TRANSFERRED
    session.commit()
    with pytest.raises(HTTPException) as error:m.create_import_continuous_pipeline(source.id,data,session,request(actor))
    assert error.value.status_code in {404,409}
    assert session.scalar(select(func.count(m.WaveCreationConfiguration.id)))==0
    assert session.scalar(select(func.count(m.DynamicPipelineRun.id)))==0
    assert session.scalar(select(reports.reports.c.consumed_at)) is None


def test_full_csv_is_not_truncated_to_preview_examples_and_cannot_inject_formulas(inventory):
    session,source,objects=inventory
    data=payload(source,objects).model_copy(update={'content':'\n'.join(
        [f's3://{source.s3_bucket}/{objects[0].object_key}']+
        [f's3://{source.s3_bucket}/missing-{i}' for i in range(31)]+[f's3://{source.s3_bucket}/%3Devil%0Aunicode-%C3%A7'])})
    preview=m.prioritized_wave_import_preview(session,source,data)
    assert len(m.prioritized_wave_import_response(preview)['missing_examples'])==10
    report=reports.prepare(session,source.id,data,'import-pipeline',7,'user-7')
    body=session.scalar(select(reports.reports.c.csv_body).where(reports.reports.c.id==report['report_id']))
    rows=list(csv.DictReader(io.StringIO(body.decode('utf-8-sig'))))
    assert len(rows)==32 and '%3Devil%0Aunicode-%C3%A7' in rows[-1]['s3_uri']
    assert all(item['s3_uri'].startswith('s3://') for item in rows)
    assert reports.get(session,source.id,report['report_id'],7)['delivered_at'] is None


def test_report_storage_is_bounded_without_erasing_audit(inventory,monkeypatch):
    session,source,objects=inventory
    monkeypatch.setattr(reports,'MAX_STORED_BYTES',1)
    with pytest.raises(HTTPException) as error:reports.prepare(session,source.id,payload(source,objects),'import-pipeline',7,'user-7')
    assert error.value.status_code==409
    assert session.scalar(select(func.count()).select_from(reports.reports))==0


def test_partial_exact_key_discovery_can_import_found_only_after_missing_csv_consent(targeted_setup,monkeypatch):
    from uuid import uuid4
    from app import import_discovery as discovery
    session,source,original,calls,_=targeted_setup
    monkeypatch.setattr(m,'release_dynamic_restore_horizon',lambda *_:0)
    identity=str(uuid4())
    data=discovery_payload('allowed/new-a','allowed/missing')
    discovery.start(session,source.id,data,7,identity)
    run_discovery(session,source,identity)
    assert [item['Key'] for item in calls]==['allowed/new-a','allowed/missing']
    data=data.model_copy(update={'discovery_draft_id':identity})
    report,data=approved(session,source,data)
    assert report['missing']==1 and report['objects']==1
    result=m.create_import_continuous_pipeline(source.id,data,session,request())
    assert result['objects']==1 and result['bytes']==722
    assert discovery.get(session,source.id,identity)['state']=='CONSUMED'
    assert session.scalar(select(func.count()).select_from(discovery.holds))==0
    assert original.state=='TRANSFERRED'
