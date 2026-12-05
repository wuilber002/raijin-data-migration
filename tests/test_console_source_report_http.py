"""Authenticated read-only report paging; no original wave/inventory lookup."""
from datetime import timedelta
import json

from fastapi.testclient import TestClient
from sqlalchemy import delete,event,select,update

from app import main,console_read_models as rm,console_read_facts as facts,console_read_panels as panels
from app import console_source_report_pages as pages,console_export_jobs as jobs
from test_console_export_http import service,http_runtime,pricing_postgres,AT


def publish(service):
    rm.transfer_evidence.metadata.create_all(service.engine)
    timing=dict.fromkeys(pages.RESTORE_TIMES)
    timing.update(dict.fromkeys(pages.RESTORE_COUNTS,0),restore_elapsed_seconds=None,average_availability_interval_seconds=None)
    with service.engine.begin() as connection:
        current=rm.state(connection)
        with panels.building(connection,current['tenant_id']) as view:header=pages.header(view,11)
        rm._store(connection,current,'ui/source-report',11,17,header,computed_at=AT)
        for identity in (31,32):
            value=dict(report_protocol=2,source_id=11,wave=dict(wave_id=identity,wave_name=f'wave-{identity}',
                status='TRANSFERRING',objects=1,bytes=1000,transferred_objects=0,transferred_bytes=0,failed_objects=0,
                restore=timing,predicted_transfer_seconds=1,predicted_transfer_service_seconds=1,
                transfer_calendar_elapsed_seconds=None,transfer_forecast_basis='EXCLUSIVE_LANE_SERVICE',
                planned_restore_at=None,planned_transfer_start_at=None))
            rm._store(connection,current,pages.ROW_SCOPE,identity,17,value,computed_at=AT)
            connection.execute(facts.facts.insert().values(tenant_id=current['tenant_id'],entity_type='waves',
                entity_id=identity,source_id=11,attempted=False,pending=False,scheduled=False,expiry_accounted=True))
        rm._upsert(connection,rm.routes,dict(tenant_id=rm.route_owner(current),route='source-report',scope_id=11,
            enabled=True,verified_version=17,verified_at=AT),('tenant_id','route','scope_id'),('enabled',))
        rm._upsert(connection,rm.routes,dict(tenant_id=rm.route_owner(current),route=pages.proof_route(current),scope_id=11,
            enabled=True,verified_version=17,verified_at=AT),('tenant_id','route','scope_id'),('enabled',))


def test_authenticated_pages_read_derived_rows_only_and_do_not_create_exports(service):
    publish(service)
    assert TestClient(main.app).get('/api/sources/11/report').status_code==401
    statements=[]
    def observe(_c,_cur,sql,*_a):statements.append(' '.join(sql.lower().split()))
    event.listen(service.engine,'before_cursor_execute',observe)
    try:
        first=service.viewer.get('/api/sources/11/report?limit=1')
        assert first.status_code==200,first.text
        data=first.json();assert len(data['waves'])==1 and data['waves'][0]['wave_id']==31
        second=service.viewer.get('/api/sources/11/report',params={'after':data['pagination']['next'],'limit':1})
        assert second.status_code==200 and second.json()['waves'][0]['wave_id']==32
        assert second.json()['pagination']['next'] is None
        assert service.viewer.get('/api/sources/11/report?after=bad').status_code==409
        assert service.viewer.get('/api/sources/11/report?limit=21').status_code==422
        assert first.headers['cache-control']=='no-store'
        assert first.headers['x-raijin-read-version']=='17'
    finally:event.remove(service.engine,'before_cursor_execute',observe)
    assert not any(marker in sql for sql in statements for marker in (
        'from objects','from waves','from transfer_queue_items','from transfer_lane_segments','from console_read_cells','count(','sum('))
    with service.engine.connect() as connection:assert connection.execute(select(jobs.jobs)).first() is None


def test_malformed_row_never_becomes_an_empty_or_partially_valid_report(service):
    publish(service)
    with service.engine.begin() as connection:
        connection.execute(update(rm.snapshots).where(rm.snapshots.c.scope_type==pages.ROW_SCOPE,
            rm.snapshots.c.scope_id==31).values(payload_json='{"report_protocol":2,"source_id":11,"wave":{"wave_id":31}}'))
    result=service.viewer.get('/api/sources/11/report')
    assert result.status_code==503 and result.headers['retry-after']=='5'


def test_pending_header_keeps_prior_data_and_marks_it_stale(service):
    publish(service)
    with service.engine.begin() as connection:
        current=rm.state(connection)
        connection.execute(facts.panel_jobs.insert().values(tenant_id=current['tenant_id'],family='source-report',scope_id=11,
            queued_at=AT,due_at=AT,attempts=0,requested_version=18))
    result=service.viewer.get('/api/sources/11/report')
    assert result.status_code==200
    assert result.json()['read_model']['availability']=='STALE'
    assert 'REPORT_ROWS_PENDING' in result.json()['read_model']['reason_codes']
    assert len(result.json()['waves'])==2


def test_old_reader_flag_does_not_approve_new_protocol_or_replacement_generation(service):
    publish(service)
    with service.engine.begin() as connection:
        current=rm.state(connection)
        connection.execute(delete(rm.routes).where(rm.routes.c.route==pages.proof_route(current)))
    assert service.viewer.get('/api/sources/11/report').status_code==503
    with service.engine.connect() as connection:
        assert rm.route_enabled(connection,'source-report',11)  # No automatic flag repair/rollback.
        assert len(pages.proof_route(current))<=32
        assert pages.proof_route(current)!=pages.proof_route(dict(current,generation='f'*32))


def test_large_published_catalog_has_fixed_get_work_and_twenty_row_response(service):
    publish(service)
    statements=[]
    def observe(_c,_cur,sql,*_a):statements.append(' '.join(sql.lower().split()))
    with service.engine.begin() as connection:
        current=rm.state(connection)
        template=connection.execute(select(rm.snapshots).where(rm.snapshots.c.scope_type==pages.ROW_SCOPE,
            rm.snapshots.c.scope_id==31)).mappings().one()
        packet=json.loads(template['payload_json'])
        snapshots=[];members=[]
        for identity in range(1000,3000):
            packet['wave']['wave_id']=identity
            snapshots.append(dict(template,scope_id=identity,payload_json=json.dumps(packet)))
            members.append(dict(tenant_id=current['tenant_id'],entity_type='waves',entity_id=identity,
                source_id=11,attempted=False,pending=False,scheduled=False,expiry_accounted=True))
        connection.execute(rm.snapshots.insert(),snapshots)
        connection.execute(facts.facts.insert(),members)
    event.listen(service.engine,'before_cursor_execute',observe)
    try:result=service.viewer.get('/api/sources/11/report')
    finally:event.remove(service.engine,'before_cursor_execute',observe)
    assert result.status_code==200,result.text
    assert len(result.json()['waves'])==20 and result.json()['pagination']['next']
    assert len(result.content)<65536 and len(statements)<=75
    assert not any(marker in sql for sql in statements for marker in ('count(','sum(','from waves','from objects','from console_read_cells'))


def test_page_reference_never_looks_newer_than_its_oldest_published_wave(service):
    publish(service)
    with service.engine.begin() as connection:
        connection.execute(update(rm.snapshots).where(rm.snapshots.c.scope_type==pages.ROW_SCOPE,
            rm.snapshots.c.scope_id==31).values(version=16,computed_at=AT-timedelta(hours=1)))
    result=service.viewer.get('/api/sources/11/report')
    assert result.status_code==200
    assert result.headers['x-raijin-read-version']=='16'
    assert result.json()['read_model']['computed_at'].startswith((AT-timedelta(hours=1)).isoformat()[:19])


def test_full_supported_unicode_prefix_metadata_is_not_truncated_or_ascii_expanded(service):
    publish(service)
    prefixes=[f'{identity:04d}/'+('😀'*1019) for identity in range(1000)]
    with service.engine.begin() as connection:
        current=rm.state(connection)
        header=rm.published_payload(connection,'ui/source-report',11)
        header.pop('read_model')
        header['source']['s3_prefixes']=prefixes
        rm._store(connection,current,'ui/source-report',11,17,header,computed_at=AT)
        raw=connection.scalar(select(rm.snapshots.c.payload_json).where(rm.snapshots.c.scope_type=='ui/source-report',
            rm.snapshots.c.scope_id==11))
        assert '😀' in raw and '\\ud83d' not in raw and len(raw.encode('utf-8'))<=pages.MAX_HEADER
    result=service.viewer.get('/api/sources/11/report')
    assert result.status_code==200,result.text[:500]
    assert result.json()['source']['s3_prefixes']==prefixes
    assert len(result.content)<pages.MAX_HEADER


def test_explicit_demotion_overrides_inherited_policy_without_changing_other_sources(service):
    from app import maintenance
    publish(service)
    maintenance.metadata.create_all(service.engine)
    with service.engine.begin() as connection:
        current=rm.state(connection)
        connection.execute(update(rm.routes).where(rm.routes.c.route=='source-report',rm.routes.c.scope_id==11)
            .values(scope_id=0))
        assert rm.route_enabled(connection,'source-report',11,fallback_global=True)
    assert pages.configure_reader(service.engine,11,demote=True)['enabled'] is False
    with service.engine.connect() as connection:
        assert not rm.route_enabled(connection,'source-report',11,fallback_global=True)
        assert rm.route_enabled(connection,'source-report',12,fallback_global=True)
        assert connection.scalar(select(rm.routes.c.enabled).where(rm.routes.c.route==pages.proof_route(current),
            rm.routes.c.scope_id==11)) is False
        assert connection.execute(select(jobs.jobs)).first() is None
    with main.SessionLocal() as session:
        assert pages.read(session,11) is None  # Deliberate OFF, not a spurious503.
