"""HTTP only reads one signed resolution; admission never uses a GET oracle."""
from datetime import datetime,timezone,timedelta
import hashlib
import json
import asyncio
import time

import pytest
from fastapi import HTTPException
from sqlalchemy import BigInteger,Column,MetaData,Table,create_engine,delete,event,select,text,update
from sqlalchemy.orm import Session
from sqlalchemy.pool import StaticPool

from app import main,maintenance,console_read_models as rm,console_read_panels as panels
from app import console_source_series_reader as reader,console_source_series_publication as publication
from test_cost_pricing_reads_postgres import pricing_postgres

AT=datetime(2026,12,5,12,tzinfo=timezone.utc)
ROOT,POINT,TENANT='a'*32,'b'*32,'series-reader'


@pytest.fixture(params=['sqlite','postgres'])
def db(request,monkeypatch):
    engine=create_engine('sqlite+pysqlite:///:memory:',poolclass=StaticPool,connect_args={'check_same_thread':False}) if request.param=='sqlite' else request.getfixturevalue('pricing_postgres')
    monkeypatch.setattr(rm,'now',lambda:AT)
    with engine.begin() as connection:
        for metadata in (rm.metadata,rm.scopes.metadata,reader.driver.metadata,publication.common.signing.metadata,
                maintenance.metadata,rm.generation_rebuild.metadata):metadata.create_all(connection)
        sources=Table('sources',MetaData(),Column('id',BigInteger,primary_key=True));sources.create(connection)
        connection.execute(sources.insert(),[dict(id=1),dict(id=2)])
        connection.execute(rm.control.insert().values(id=1,tenant_id=TENANT,generation=ROOT,version=10,
            state='SHADOW',capture_enabled=True,baseline_complete=True,updated_at=AT))
        connection.execute(publication.common.signing.control.insert().values(id=1,protocol=1,generation='c'*32,signing_key='d'*64))
        connection.execute(reader.driver.jobs.insert().values(tenant_id=TENANT,source_id=1,protocol=1,root_generation=ROOT,
            enabled=True,state='CURRENT',desired_revision=1,captured_revision=1,last_generation=POINT,
            resolution=360,cleanup_cursor_json='[]',last_served=0,failures=0))
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
        for resolution in (24,180,360):
            raw=rm.dumps(dict(source_id=1,limit_mbps=0,samples=0,measurement_samples=0,points=[]))
            row=dict(tenant_id=TENANT,source_id=1,resolution=resolution,protocol=1,root_generation=ROOT,
                generation=POINT,input_revision=1,sampled_at=AT,computed_at=AT,payload_json=raw,
                checksum=hashlib.sha256(raw.encode('ascii')).hexdigest())
            connection.execute(reader.driver.parents.insert().values(**publication.bind(connection,rm.state(connection),row)))
        connection.execute(update(rm.control).values(version=11))
    yield engine
    if request.param=='sqlite':engine.dispose()


def enable(engine,source=1,*,family=reader.FAMILY):
    with engine.begin() as connection:
        control=rm.state(connection)
        rm._upsert(connection,rm.routes,dict(tenant_id=rm.route_owner(control),route=family,scope_id=source,enabled=True,
            verified_version=control['version'],verified_at=AT),('tenant_id','route','scope_id'),
            ('enabled','verified_version','verified_at'))


def read(engine,resolution=180,source=1):
    with Session(engine) as session:return main.source_throughput_samples(source,buckets=resolution,session=session)


def test_http_selected_parent_is_readonly_without_runtime_settings_history_or_producer(db,monkeypatch):
    enable(db)
    def forbidden(*_a,**_k):pytest.fail('GET attempted heavy legacy calculation or producer work')
    monkeypatch.setattr(main,'source_or_404',forbidden)
    monkeypatch.setattr(main,'runtime_settings',forbidden)
    monkeypatch.setattr(rm,'consume',forbidden)
    monkeypatch.setattr(reader.driver.series,'result',forbidden)
    statements=[]
    def record(_c,_cu,sql,*_a):statements.append(' '.join(sql.lower().split()))
    event.listen(db,'before_cursor_execute',record)
    try:
        with db.connect() as connection:
            transaction=connection.begin()
            if db.dialect.name=='postgresql':connection.exec_driver_sql('SET TRANSACTION READ ONLY')
            connection.info.pop('console_projection_budget',None)
            with Session(bind=connection) as session:
                result=main.source_throughput_samples(1,buckets=24,session=session)
                assert session.scalar(select(1))==1
            transaction.rollback()
    finally:event.remove(db,'before_cursor_execute',record)
    assert result['points']==[] and result['samples']==0
    assert result[reader.FIELD]['resolution']==24
    assert result['read_model']['availability']=='AVAILABLE'
    assert not any(sql.startswith(('insert ','update ','delete ')) for sql in statements)
    assert not any(' from '+name+' ' in sql for sql in statements for name in (
        'objects','waves','transfer_lane_segments','transfer_lane_measurements','runtime_settings',
        'console_source_series_input_rows','console_source_series_bins','console_source_reference_rows'))
    assert sum('substr(console_source_series_parents.payload_json' in sql for sql in statements)==1


@pytest.mark.parametrize('failure',['missing','signature','key','oversize'])
def test_missing_or_invalid_promoted_parent_is_503_never_falls_back(db,failure,monkeypatch):
    enable(db)
    with db.begin() as connection:
        where=reader.driver.parents.c.resolution==180
        if failure=='missing':connection.execute(delete(reader.driver.parents).where(where))
        elif failure=='signature':connection.execute(update(reader.driver.parents).where(where).values(signature='0'*64))
        elif failure=='key':connection.execute(update(publication.common.signing.control).values(generation='e'*32))
        else:connection.execute(update(reader.driver.parents).where(where).values(payload_json=' '*(reader.driver.MAX_BODY+1)))
    monkeypatch.setattr(main,'runtime_settings',lambda *_a:pytest.fail('No legacy fallback after promotion'))
    with pytest.raises(HTTPException) as error:read(db)
    assert error.value.status_code==503 and error.value.headers['Retry-After']=='5'


def test_global_or_other_source_flag_does_not_enable_exact_source(db):
    enable(db,0);enable(db,2)
    with Session(db) as session:assert reader.read(session,1,180) is None
    enable(db)
    with pytest.raises(HTTPException) as error:read(db,source=2)
    assert error.value.status_code==503


def test_operational_status_reports_real_exact_reader_flag_even_if_producer_is_disabled(db):
    with db.connect() as connection:assert not reader.driver.status(connection,rm.state(connection),1)['readers_enabled']
    enable(db)
    with db.begin() as connection:connection.execute(update(reader.driver.jobs).values(enabled=False,state='DISABLED'))
    with db.connect() as connection:
        current=rm.state(connection)
        status=reader.driver.status(connection,current,1)
        assert status['readers_enabled'] and not status['enabled']
        diagnostics=reader.driver.diagnostics(connection,current)
        assert diagnostics['readers_scope']=='DISPLAYED_SOURCES_ONLY'
        assert diagnostics['subscriptions']['items'][0]['readers_enabled']


def test_disabled_dirty_or_incompatible_policy_keeps_old_points_and_marks_stale(db):
    enable(db)
    original=read(db)
    with db.begin() as connection:connection.execute(update(reader.driver.jobs).values(state='BUILDING',desired_revision=20))
    stale=read(db)
    assert stale['points']==original['points']
    assert stale[reader.FIELD]==original[reader.FIELD]
    assert stale['read_model']['availability']=='STALE'
    assert 'SOURCE_INPUTS_CHANGED' in stale['read_model']['reason_codes']
    with db.begin() as connection:connection.execute(update(reader.driver.jobs).values(protocol=999))
    assert 'SOURCE_THROUGHPUT_INCOMPATIBLE' in read(db)['read_model']['reason_codes']


def test_unrelated_version_and_heartbeat_do_not_dirty_a_current_parent(db):
    enable(db)
    with db.begin() as connection:connection.execute(update(rm.control).values(version=999))
    assert read(db)['read_model']['availability']=='AVAILABLE'


def test_actual_http_preserves_bounds_viewer_policy_and_read_provenance_headers(db,monkeypatch):
    import httpx
    enable(db)
    def session():
        with Session(db) as value:yield value
    monkeypatch.setitem(main.app.dependency_overrides,main.get_session,session)
    monkeypatch.setattr(main,'runtime_settings',lambda *_a:pytest.fail('HTTP cannot fall back to legacy history'))
    async def scenario():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app),base_url='http://test') as client:
            for buckets in (24,180,360):
                response=await client.get('/api/sources/1/throughput-samples',params=dict(buckets=buckets))
                assert response.status_code==200,response.text
                assert response.json()[reader.FIELD]['resolution']==buckets
                assert response.headers['X-Raijin-Read-Version']=='11'
                assert response.headers['X-Raijin-Read-State']=='AVAILABLE'
                assert response.headers['Cache-Control']=='no-store'
            assert (await client.get('/api/sources/1/throughput-samples',params=dict(buckets=23))).status_code==422
            assert (await client.get('/api/sources/1/throughput-samples',params=dict(buckets=181))).status_code==503
    asyncio.run(scenario())
    assert main.auth_route_requirement('/api/sources/1/throughput-samples','GET')==main.ConsoleRole.VIEWER


def test_live_source_deletion_is_404_even_with_old_parent(db):
    enable(db)
    with db.begin() as connection:connection.execute(text('DELETE FROM sources WHERE id=1'))
    with pytest.raises(HTTPException) as error:read(db)
    assert error.value.status_code==404


def test_rollout_without_original_comparison_refuses_and_demotion_is_always_available(db):
    with pytest.raises(rm.ProjectionUnavailable,match='Comparação nativa'):
        panels.configure_reader(db,reader.FAMILY,1,promote=True)
    enable(db)
    assert panels.configure_reader(db,reader.FAMILY,1,demote=True)['enabled'] is False
    with Session(db) as session:assert reader.read(session,1,180) is None
    assert not panels.valid_scope(reader.FAMILY,0)


@pytest.mark.parametrize('mutation',['parent','key','flag'])
def test_concurrent_publication_or_policy_change_cannot_return_mixed_http_body(db,monkeypatch,mutation):
    if db.dialect.name!='postgresql':pytest.skip('Independent PostgreSQL connections at READ COMMITTED')
    enable(db)
    original=reader._header
    def changed(connection,current,source,resolution):
        with db.begin() as writer:
            if mutation=='parent':writer.execute(update(reader.driver.parents).where(reader.driver.parents.c.resolution==resolution)
                .values(computed_at=AT+timedelta(seconds=1)))
            elif mutation=='key':writer.execute(update(publication.common.signing.control).values(generation='f'*32))
            else:writer.execute(update(rm.routes).where(rm.routes.c.route==reader.FAMILY).values(enabled=False))
        return original(connection,current,source,resolution)
    monkeypatch.setattr(reader,'_header',changed)
    with pytest.raises(HTTPException) as error:read(db)
    assert error.value.status_code==503


def test_original_comparison_retry_selection_uses_natural_bounded_prefixes(db):
    if db.dialect.name!='postgresql':pytest.skip('Natural PostgreSQL retry index plan')
    from app import console_source_series_reference as reference
    with db.begin() as connection:
        reference.metadata.create_all(connection)
        current=rm.state(connection)
        sample=dict(tenant_id=TENANT,source_id=1,protocol=reference.VERSION,root_generation=ROOT,execution_id='1'*32,
            request_id='2'*32,binding_json='{}',state='WORKING',phase='INIT',resolution=24,after=-1,point_index=0,
            compared=0,digest=reference.INITIAL,last_served=0,failures=0,retry_at=AT+timedelta(days=1))
        connection.execute(reference.jobs.insert(),[dict(sample,source_id=identity) for identity in range(1,10001)])
        connection.execute(reference.jobs.insert(),[dict(sample,source_id=10001,retry_at=None),
            dict(sample,source_id=10002,retry_at=AT-timedelta(seconds=1))])
        connection.exec_driver_sql('ANALYZE console_source_series_references')
        queries=[]
        def capture(_c,_cu,sql,parameters,*_a):queries.append((sql,parameters))
        event.listen(connection,'before_cursor_execute',capture)
        try:assert reference.next_due(connection,current)['source_id']==10001
        finally:event.remove(connection,'before_cursor_execute',capture)
        assert len(queries)==2
        for statement,parameters in queries:
            plan=json.dumps(connection.exec_driver_sql('EXPLAIN (FORMAT JSON) '+statement,parameters).scalar_one())
            assert 'ix_source_series_reference_due' in plan
            assert 'Seq Scan' not in plan and 'Sort' not in plan


def test_shared_driver_commits_prior_reference_pages_when_the_next_page_hits_deadline(db,monkeypatch):
    from app import console_source_series_reference as reference
    with db.begin() as connection:
        reference.metadata.create_all(connection)
        connection.execute(reference.jobs.insert().values(tenant_id=TENANT,source_id=1,protocol=1,root_generation=ROOT,
            execution_id='1'*32,request_id='2'*32,binding_json='{}',state='WORKING',phase='INIT',resolution=24,
            after=-1,point_index=0,compared=0,digest=reference.INITIAL,last_served=0,failures=0))
    def page(connection,current,*,limit):
        count=connection.scalar(select(reference.jobs.c.compared))+1
        connection.execute(update(reference.jobs).values(compared=count))
        if count==3:
            connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()-1)
            raise rm.ProjectionUnavailable('Injected next-page deadline')
        return 1
    monkeypatch.setattr(reference,'_advance_one',page)
    monkeypatch.setattr(reference,'advance',lambda *_a,**_k:pytest.fail('Driver cannot wrap a whole nested burst in its page savepoint'))
    with db.begin() as connection:
        assert rm._lock(connection)
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
        assert reader.driver.advance(connection,rm.state(connection),limit=100)==2
        result=connection.execute(select(reference.jobs)).mappings().one()
        assert result['compared']==2 and result['failures']==0 and result['retry_at'] is None
