"""One failed/unknown source must not hold another source's summary or CSV."""
import csv
import io
import json
from uuid import uuid4

from sqlalchemy import event, select, update

from app import main, console_read_models as rm, executive_exports as exports
from app import executive_summary_csv as renderer
from test_executive_summary_view import summary_service, prepare, read_without_inventory
from test_maintenance_http import http_runtime
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_read_models import settle


def add_blocked():
    with main.SessionLocal.begin() as session:
        session.add(main.Source(id=100, name='<img src=x> blocked', migration_project_id=7,
            s3_bucket='wrong-endpoint', aws_region='sa-east-1', destination_bucket='dest',
            status='DISCOVERY_FAILED', discovery_error='An error occurred (PermanentRedirect) SECRET credential',
            discovery_requested_at=main.utcnow()))


def test_other_source_publishes_and_csv_keeps_failed_member_with_blank_numbers(summary_service):
    engine,client=summary_service
    add_blocked();prepare(engine)
    response=read_without_inventory(engine,client)
    assert response.status_code==200,response.text
    point=response.json()
    assert point['read_model']['availability']=='AVAILABLE'
    assert point['coverage']==dict(state='PARTIAL',available_sources=1,blocked_sources=1,preparing_sources=0,total_sources=2)
    assert point['total_files'] is None and point['available_totals']['total_files']==2
    assert point['available_totals']['total_size_bytes']==400
    assert point['available_totals']['total_oci_size_bytes']==100
    rows={row['source_id']:row for row in point['sources']}
    assert rows[17]['summary']['state']=='AVAILABLE' and rows[17]['aws']['bucket_files']==2
    assert rows[100]['summary']['state']=='BLOCKED'
    assert rows[100]['summary']['provider_code']=='PermanentRedirect'
    assert rows[100]['aws']['bucket_files'] is None and rows[100]['percentage']['size'] is None
    assert 'SECRET' not in response.text
    with engine.begin() as c:
        exports.install(c)
        job=exports.enqueue(c,7,1,uuid4().hex)
    assert exports.advance(engine)
    with engine.connect() as c:
        receipt=exports.get(c,job['id'],1)
        assert receipt['state']=='READY',receipt
        _,body=exports.download(c,job['id'],1)
    records=list(csv.DictReader(io.StringIO(body.decode('utf-8-sig'))))
    assert len(records)==2 and tuple(records[0])==renderer.HEADERS
    assert tuple(records[0])[-2:]==('ESTIMATED_REMAINING_SECONDS','ESTIMATED_TOTAL_COPY_SECONDS')
    good=next(row for row in records if row['AWS_BUCKET_NAME']=='test')
    bad=next(row for row in records if row['AWS_BUCKET_NAME']=='wrong-endpoint')
    assert good['AWS_BUCKET_TOTAL_FILES']=='2' and good['SOURCE_STATUS']=='AVAILABLE'
    assert bad['SOURCE_STATUS']=='BLOCKED' and 'PermanentRedirect' in bad['SOURCE_STATUS_REASON']
    for key in ('OCI_CONFIRMED_SIZE_PERCENT','AWS_BUCKET_TOTAL_FILES','AWS_BUCKET_TOTAL_SIZE_GB',
            'AWS_BUCKET_TOTAL_SIZE_DISPLAY','OCI_BUCKET_TOTAL_FILES','OCI_BUCKET_TOTAL_SIZE_GB',
            'OCI_BUCKET_TOTAL_SIZE_DISPLAY','SOURCE_LAST_TRANSFER_UNIX_TIMESTAMP'):
        assert bad[key]=='',key


def test_new_failed_and_missing_source_do_not_erase_existing_point_or_etag(summary_service):
    engine,client=summary_service
    prepare(engine)
    original=read_without_inventory(engine,client)
    add_blocked()
    # Before any consolidation turn, an existing member remains readable.
    partial=read_without_inventory(engine,client,headers={'if-none-match':original.headers['etag']})
    assert partial.status_code==200 and partial.headers['etag']!=original.headers['etag']
    point=partial.json()
    assert point['available_totals']['total_files']==2 and point['source_count']==2
    assert point['read_model']['version']==original.json()['read_model']['version']
    assert next(row for row in point['sources'] if row['source_id']==100)['summary']['state']=='BLOCKED'
    with main.SessionLocal.begin() as session:
        source=session.get(main.Source,100)
        source.status='DISCOVERED';source.discovery_error=None;source.discovery_completed_at=main.utcnow()
    preparing=read_without_inventory(engine,client).json()
    assert preparing['coverage']['preparing_sources']==1
    assert preparing['available_totals']['total_files']==2
    assert next(row for row in preparing['sources'] if row['source_id']==100)['summary']['reason_code']=='SUMMARY_PREPARING'
    settle(engine)
    complete=read_without_inventory(engine,client).json()
    assert complete['coverage']['state']=='COMPLETE' and complete['inventory_available']
    assert complete['total_files']==2
    empty=next(row for row in complete['sources'] if row['source_id']==100)
    assert empty['summary']['state']=='AVAILABLE' and empty['aws']['bucket_files']==0


def test_bad_persisted_numbers_are_isolated_and_all_blocked_never_total_zero(summary_service):
    engine,client=summary_service
    add_blocked();prepare(engine)
    with engine.begin() as c:
        where=(rm.snapshots.c.scope_type=='executive') & (rm.snapshots.c.scope_id==7)
        payload=json.loads(c.scalar(select(rm.snapshots.c.payload_json).where(where)))
        next(row for row in payload['sources'] if row['source_id']==17)['aws']['bucket_files']=None
        c.execute(rm.snapshots.update().where(where).values(payload_json=json.dumps(payload)))
    point=read_without_inventory(engine,client).json()
    assert point['coverage']['blocked_sources']==2 and point['coverage']['available_sources']==0
    assert point['available_totals']['total_files'] is None and point['total_files'] is None
    assert next(row for row in point['sources'] if row['source_id']==17)['summary']['reason_code']=='SUMMARY_INVALID'
    records=list(csv.DictReader(io.StringIO(renderer.render(point).body.decode('utf-8-sig'))))
    assert len(records)==2 and all(row['AWS_BUCKET_TOTAL_FILES']=='' for row in records)


def test_failure_after_complete_point_masks_only_that_member_and_can_recover(summary_service):
    engine,client=summary_service
    add_blocked()
    with main.SessionLocal.begin() as session:
        source=session.get(main.Source,100)
        source.status='DISCOVERED';source.discovery_completed_at=main.utcnow()
    prepare(engine)
    complete=read_without_inventory(engine,client).json()
    assert complete['coverage']['state']=='COMPLETE'
    with main.SessionLocal.begin() as session:
        session.execute(update(main.Source).where(main.Source.id==100).values(status='DISCOVERY_FAILED'))
    partial=read_without_inventory(engine,client).json()
    assert partial['available_totals']['total_files']==2
    failed=next(row for row in partial['sources'] if row['source_id']==100)
    assert failed['aws']['bucket_files'] is None and failed['summary']['state']=='BLOCKED'
    # Failed member's pending captured inputs cannot block the healthy member.
    with engine.connect() as c:
        current=rm.published_payload(c,'executive',7,require_current_at=main.utcnow(),isolate_sources=True)
    assert current['read_model']['availability']=='AVAILABLE'
    assert renderer.render(current).rows==2


def test_old_twelve_column_cache_cannot_satisfy_new_contract(summary_service):
    engine,_=summary_service
    with engine.begin() as c:
        exports.install(c)
        c.execute(exports.artifacts.insert().values(id='c'*32,project_id=7,generation='a'*32,data_version=1,
            computed_at='2026-12-08T12:00:00Z',created_at=exports.now(),expires_at=exports.now()+exports.RETENTION,
            filename='old.csv',rows=1,size_bytes=6,sha256='a'*64,body=b'old-v1'))
        assert exports.reusable(c,7,exports.now()) is None


def test_bundle_has_safe_readonly_per_source_checkpoints_and_explicit_missing_progress(summary_service,monkeypatch):
    engine,_=summary_service
    prepare(engine)
    add_blocked()
    with main.SessionLocal.begin() as s:
        s.add(main.Source(id=101,name='waiting',migration_project_id=7,s3_bucket='test',aws_region='sa-east-1',
            destination_bucket='dest',status='DISCOVERED',discovery_completed_at=main.utcnow()))
    statements=[]
    def guard(_c,_cursor,sql,*_args):
        sql=' '.join(sql.lower().split());statements.append(sql)
        assert not sql.startswith(('insert ','update ','delete ','create ','alter '))
        assert 'from objects' not in sql and 'join objects' not in sql and 'console_inventory_members' not in sql
    event.listen(engine,'before_cursor_execute',guard)
    try:
        with main.SessionLocal() as s:
            result=main.executive_diagnostic_snapshot(s)
    finally:
        event.remove(engine,'before_cursor_execute',guard)
    assert result['available'],result
    rows={row['source_id']:row for row in result['sources']}
    assert rows[17]['phase']=='INVENTORY_PUBLISHED'
    assert rows[17]['performance']['scope']=='LOCAL_PREPARATION_LANE'
    assert rows[17]['performance']['current_wait_seconds'] is None
    assert rows[100]['phase']=='BLOCKED' and rows[101]['phase']=='WAITING_PUBLICATION'
    assert rows[101]['last_progress_at'] is None
    assert rows[17]['last_source_publication_at']
    assert 'secret' not in str(result).lower() and 'cursor_key' not in str(result)
    if engine.dialect.name=='postgresql':
        assert 'set transaction read only' in statements
    with monkeypatch.context() as patch:
        patch.setattr(rm.executive_readiness,'source_diagnostics',lambda *_a,**_k:(_ for _ in ()).throw(RuntimeError('SECRET')))
        with main.SessionLocal() as s:
            failed=main.executive_diagnostic_snapshot(s)
    assert failed==dict(available=False,reason='EXECUTIVE_CHECKPOINT_COLLECTION_UNAVAILABLE')
