"""One MAC'd parent per read; one small frozen header per text fragment."""
from datetime import datetime,timezone,timedelta
import hashlib
import json
import time
import asyncio

import pytest
from fastapi import HTTPException
from sqlalchemy import BigInteger,Column,MetaData,Table,create_engine,delete,event,select,text,update
from sqlalchemy.orm import Session
from sqlalchemy.pool import StaticPool

from app import main,maintenance,console_read_models as rm,console_read_panels as panels
from app import console_source_completion_publication as publication
from app import console_source_completion_watch as watch,console_completion_texts as texts
from app import console_report_page_tokens as signing
from test_cost_pricing_reads_postgres import pricing_postgres

AT=datetime(2026,12,4,20,tzinfo=timezone.utc)
ROOT,POINT,TENANT='a'*32,'b'*32,'source-publication'


@pytest.fixture(params=['sqlite','postgres'])
def db(request,monkeypatch):
    engine=create_engine('sqlite+pysqlite:///:memory:',poolclass=StaticPool,connect_args={'check_same_thread':False}) if request.param=='sqlite' else request.getfixturevalue('pricing_postgres')
    monkeypatch.setattr(rm,'now',lambda:AT)
    with engine.begin() as connection:
        for metadata in (rm.metadata,rm.scopes.metadata,watch.metadata,publication.document.metadata,
                texts.metadata,signing.metadata,publication.retention.metadata,maintenance.metadata,rm.generation_rebuild.metadata): metadata.create_all(connection)
        sources=Table('sources',MetaData(),Column('id',BigInteger,primary_key=True));sources.create(connection)
        connection.execute(sources.insert(),[dict(id=1),dict(id=2)])
        connection.execute(rm.control.insert().values(id=1,tenant_id=TENANT,generation=ROOT,version=10,
            state='SHADOW',capture_enabled=True,baseline_complete=True,updated_at=AT))
        connection.execute(signing.control.insert().values(id=1,protocol=1,generation='c'*32,signing_key='d'*64))
        connection.execute(watch.policies.insert().values(tenant_id=TENANT,source_id=1,protocol=1,root_generation=ROOT,
            enabled=True,state='CURRENT',desired_revision=1,captured_revision=1,last_revision=1,last_generation=POINT,
            max_text_bytes=texts.DEFAULT_MAX_BYTES,last_served=0,failures=0))
        connection.execute(watch.dependencies.insert().values(tenant_id=TENANT,generation=POINT,entity_type=watch.MARKER,
            entity_id=0,protocol=1,root_generation=ROOT,source_id=1,input_revision=1))
        raw=json.dumps(dict(host_capacity_reason='host 😀 '*3000+' original tail',autoscale_reason=None),ensure_ascii=True,
            sort_keys=True,separators=(',',':'))
        checksum=texts.INITIAL_CHAIN
        for ordinal,start in enumerate(range(0,len(raw),texts.PART_CHARS)):
            body=raw[start:start+texts.PART_CHARS];digest=hashlib.sha256(body.encode('ascii')).hexdigest()
            checksum=texts.chain(checksum,ordinal,body,digest)
            connection.execute(texts.fragments.insert().values(artifact_id='e'*32,part_id=ordinal,body=body,checksum=digest))
        reference=dict(v=1,artifact_id='e'*32,batch_id=1,source_id=1,wave_id=1,tracking='f'*32,revision='1'*32,
            chars=len(raw),parts=(len(raw)+texts.PART_CHARS-1)//texts.PART_CHARS,checksum=checksum,signature='2'*64)
        connection.execute(texts.documents.insert().values(protocol=1,created_at=AT,**{k:v for k,v in reference.items() if k!='v'}))
        statistics=dict(available=True,configured_link_mbps=0,autoscaling=dict(curve=[dict(at=AT.isoformat(),workers=2,
            lane_mbps=100.,text_reference=reference)]))
        checksum='3'*64
        connection.execute(publication.document.documents.insert().values(tenant_id=TENANT,generation=POINT,protocol=1,
            root_generation=ROOT,source_id=1,source_version=3,sampled_at=AT,computed_at=AT,
            input_checksum='4'*64,checksum=checksum,body_json=rm.dumps(statistics)))
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
        assert publication.publish(connection,rm.state(connection),dict(source_id=1,generation=POINT,source_version=3,
            sampled_at=AT,computed_at=AT,checksum=checksum,statistics=statistics),frozen_series=dict(source_id=1,limit_mbps=0,
                samples=0,measurement_samples=0,points=[]))
        connection.execute(update(rm.control).values(version=11))
    yield engine
    if request.param=='sqlite': engine.dispose()


def enable(db,source=1):
    with db.begin() as connection:
        ctx=rm.state(connection)
        rm._upsert(connection,rm.routes,dict(tenant_id=rm.route_owner(ctx),route=publication.FAMILY,scope_id=source,
            enabled=True,verified_version=ctx['version'],verified_at=AT),('tenant_id','route','scope_id'),
            ('enabled','verified_version','verified_at'))


def read(db,source=1):
    with db.connect() as connection: return publication.payload(connection,rm.state(connection),source)


def capture(db):
    statements=[]
    def record(_c,_cu,sql,*_args): statements.append(' '.join(sql.lower().split()))
    event.listen(db,'before_cursor_execute',record)
    return statements,record


@pytest.mark.parametrize('generation',[POINT,'4'*32])
def test_diagnostic_partial_cannot_replace_last_complete_signed_parent(db,generation):
    with db.begin() as connection:
        current=rm.state(connection)
        before=list(connection.execute(select(rm.snapshots)))
        if generation!=POINT:
            connection.execute(watch.dependencies.insert().values(tenant_id=TENANT,generation=generation,entity_type=watch.MARKER,
                entity_id=0,protocol=1,root_generation=ROOT,source_id=1,input_revision=1))
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+10)
        point=dict(source_id=1,generation=generation,source_version=3,sampled_at=AT,computed_at=AT,
            checksum='5'*64,statistics=dict(available=False,reason=publication.document.NOT_COMPLETED))
        assert publication.publish(connection,current,point,frozen_series=dict(source_id=1,points=[])) is False
        assert list(connection.execute(select(rm.snapshots)))==before


def test_first_unavailable_parent_is_still_published_without_inventing_a_completed_point(db):
    with db.begin() as connection:
        current=rm.state(connection)
        connection.execute(delete(rm.snapshots))
        connection.execute(update(watch.policies).values(last_generation=None,last_revision=None))
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+10)
        point=dict(source_id=1,generation=POINT,source_version=3,sampled_at=AT,computed_at=AT,
            checksum='5'*64,statistics=dict(available=False,reason=publication.document.NO_WAVES))
        assert publication.publish(connection,current,point,frozen_series=dict(source_id=1,points=[])) is True
        value=json.loads(connection.scalar(select(rm.snapshots.c.payload_json)))
        assert value['statistics']==dict(available=False,reason=publication.document.NO_WAVES)


def test_http_serves_single_signed_parent_without_producer_original_inventory_or_normalization(db,monkeypatch):
    enable(db)
    def forbidden(*_a,**_k): pytest.fail('HTTP attempted original report, private recomposition or production')
    monkeypatch.setattr(main,'source_completion_statistics',forbidden)
    monkeypatch.setattr(publication.document,'result',forbidden)
    monkeypatch.setattr(rm,'consume',forbidden)
    monkeypatch.setattr(publication.series,'result',forbidden)
    statements,record=capture(db)
    try:
        with Session(db) as session:
            if db.dialect.name=='postgresql': session.execute(text('SET TRANSACTION READ ONLY'))
            report=main.source_completion_report(1,session)
    finally: event.remove(db,'before_cursor_execute',record)
    assert report['available'] and report['read_model']['availability']=='AVAILABLE'
    assert report[publication.FIELD]['generation']==POINT
    assert report['autoscaling']['curve'][0]['text_pages']['parts']>1
    bodies=[s for s in statements if 'payload_json' in s]
    assert len(bodies)==1 and 'substr(' in bodies[0]
    assert not any(word in s for s in statements for word in (' from objects ',' from waves ',' from transfer_dispatch_batches ',
        ' from console_completion_context_rows ',' from console_source_series_', 'count(', 'sum('))
    assert not any(s.startswith(('insert ','update ','delete ')) for s in statements)
    assert publication.FAMILY in panels.READERS and publication.FAMILY not in panels.FAMILIES
    assert report['throughput']['source_id']==1


def test_unpromoted_reads_remain_legacy_and_missing_promoted_parent_is_503_not_fallback(db,monkeypatch):
    with Session(db) as session: assert panels.read(session,publication.FAMILY,1) is None
    enable(db)
    monkeypatch.setattr(main,'source_completion_statistics',lambda *_a,**_k:pytest.fail('Promoted route must not fall back'))
    with db.begin() as connection: connection.execute(delete(rm.snapshots))
    with Session(db) as session:
        with pytest.raises(HTTPException) as error: main.source_completion_report(1,session)
        assert error.value.status_code==503


@pytest.mark.parametrize('mutation',['body','signature','point','key','oversized'])
def test_invalid_parent_fails_closed_without_repair_or_fallback(db,mutation):
    enable(db)
    with db.begin() as connection:
        row=connection.execute(select(rm.snapshots)).mappings().one()
        value=json.loads(row['payload_json'])
        if mutation=='body': value['statistics']['configured_link_mbps']=99999
        elif mutation=='signature': value[publication.FIELD]['signature']='f'*64
        elif mutation=='point': value[publication.FIELD]['generation']='f'*32
        elif mutation=='key': connection.execute(update(signing.control).values(generation='9'*32))
        if mutation=='oversized': raw=' '* (publication.MAX_BODY+1)
        else: raw=rm.dumps(value)
        connection.execute(update(rm.snapshots).values(payload_json=raw))
        before=list(connection.execute(select(rm.snapshots)))
    with pytest.raises(rm.ProjectionUnavailable): read(db)
    with db.connect() as connection: assert list(connection.execute(select(rm.snapshots)))==before


def test_relevant_source_change_is_stale_and_unrelated_root_revision_does_not_invalidate_parent(db):
    with db.begin() as connection: connection.execute(update(rm.control).values(version=9000))
    assert read(db)['read_model']['availability']=='AVAILABLE'
    with db.begin() as connection: connection.execute(update(watch.policies).values(desired_revision=20,state='BUILDING'))
    actual=read(db)
    assert actual['available'] and actual['read_model']['availability']=='STALE'
    assert 'SOURCE_INPUTS_CHANGED' in actual['read_model']['reason_codes']


@pytest.mark.parametrize('failure',['future','partial','missing_changes','shape'])
def test_raw_metadata_failure_preserves_parent_and_readonly_transaction(db,failure):
    if db.dialect.name!='postgresql':pytest.skip('Original raw metadata requires PostgreSQL')
    from app import console_source_raw_epochs as raw
    enable(db)
    with db.begin() as connection:
        raw.control.create(connection)
        connection.execute(raw.control.insert().values(id=1,protocol=raw.VERSION+(failure=='future'),
            tracking='9'*32,fanout_limit=128,installed_json=json.dumps([] if failure=='partial' else sorted(raw.TRACKED))))
        if failure=='shape':connection.execute(text('ALTER TABLE console_source_raw_epoch_control RENAME COLUMN id TO future_id'))
    with db.connect() as connection:
        transaction=connection.begin();connection.execute(text('SET TRANSACTION READ ONLY'))
        with Session(bind=connection) as session:
            result=main.source_completion_report(1,session)
            assert session.scalar(select(1))==1
        assert transaction.is_active
        transaction.rollback()
    assert result['available'] and result['read_model']['availability']=='STALE'
    assert 'SOURCE_ORIGINAL_CAPTURE_UNAVAILABLE' in result['read_model']['reason_codes']


@pytest.mark.parametrize('requested',[False,True])
def test_empty_installed_metadata_is_off_but_missing_requested_control_is_stale(db,requested):
    if db.dialect.name!='postgresql':pytest.skip('Original capture requires PostgreSQL')
    from app import console_source_raw_epochs as raw,console_source_raw_preparation as preparation
    enable(db)
    with db.begin() as connection:
        raw.install_metadata(connection)
        if requested:
            connection.execute(preparation.jobs.insert().values(id=1,protocol=preparation.VERSION,raw_protocol=raw.VERSION,
                tracking='9'*32,capture_owner=TENANT,execution_id='8'*32,state='WORKING',phase='GUARD',
                owner_index=0,child_index=0,coverage_json='{}',failures=0,retry_unix=0,last_served=0))
    with db.connect() as connection:
        transaction=connection.begin();connection.execute(text('SET TRANSACTION READ ONLY'))
        result=publication.payload(connection,rm.state(connection),1)
        assert raw.requested(connection) is requested
        assert transaction.is_active
        transaction.rollback()
    assert result['read_model']['availability']==('STALE' if requested else 'AVAILABLE')
    assert ('SOURCE_ORIGINAL_CAPTURE_UNAVAILABLE' in result['read_model']['reason_codes']) is requested


@pytest.mark.parametrize('pending_source,stale',[(0,True),(1,True),(2,False)])
def test_original_pending_freshness_is_scoped_and_does_not_scan_history(db,pending_source,stale):
    if db.dialect.name!='postgresql':pytest.skip('Original raw metadata requires PostgreSQL')
    from app import console_source_raw_epochs as raw
    enable(db)
    with db.begin() as connection:
        raw.control.create(connection);raw.changes.create(connection)
        connection.execute(raw.control.insert().values(id=1,protocol=raw.VERSION,
            tracking='9'*32,fanout_limit=128,installed_json=json.dumps(sorted(raw.TRACKED))))
        connection.execute(raw.changes.insert().values(source_id=pending_source,
            kind='runtime_settings' if pending_source==0 else 'objects',identity_id=1,
            protocol=raw.VERSION,tracking='9'*32,cookie='8'*32))
    statements,record=capture(db)
    try:result=read(db)
    finally:event.remove(db,'before_cursor_execute',record)
    assert result['available'] and result['read_model']['availability']==('STALE' if stale else 'AVAILABLE')
    assert ('SOURCE_ORIGINAL_INPUTS_PENDING' in result['read_model']['reason_codes']) is stale
    probes=[statement for statement in statements if ' from console_source_raw_changes ' in statement]
    assert probes and all('where console_source_raw_changes.source_id =' in statement and 'limit' in statement for statement in probes)
    assert not any('count(' in statement or 'sum(' in statement for statement in statements)


def test_text_fragments_only_read_one_small_parent_header_and_one_canonical_part(db,monkeypatch):
    enable(db);parent=read(db);access=parent['autoscaling']['curve'][0]['text_pages']
    def forbidden(*_a,**_k): pytest.fail('A fragment must not reread/recompose the parent')
    monkeypatch.setattr(publication,'payload',forbidden)
    monkeypatch.setattr(publication.document,'result',forbidden)
    statements,record=capture(db)
    try:
        with db.connect() as connection:
            result=publication.text_part(connection,rm.state(connection),1,access['token'],0)
    finally: event.remove(db,'before_cursor_execute',record)
    assert len(result['body'])==texts.PART_CHARS
    assert hashlib.sha256(result['body'].encode('ascii')).hexdigest()==result['checksum']
    assert not any(word in s for s in statements for word in ('payload_json','body_json','packet_json','summary_json',
        ' from objects ',' from transfer_dispatch_batches ',' from console_source_completion_curve','count(', 'sum('))
    assert not any(s.startswith(('insert ','update ','delete ')) for s in statements)


@pytest.mark.parametrize('failure',['tamper','source','expiry','generation','key','disabled'])
def test_text_token_cannot_cross_source_generation_policy_or_retirement_lifetime(db,monkeypatch,failure):
    enable(db);enable(db,2)
    token=read(db)['autoscaling']['curve'][0]['text_pages']['token'];source=1
    if failure=='tamper': token=token[:-1]+('a' if token[-1]!='a' else 'b')
    elif failure=='source': source=2
    elif failure=='expiry': monkeypatch.setattr(rm,'now',lambda:AT+timedelta(seconds=publication.TOKEN_SECONDS+1))
    else:
        with db.begin() as connection:
            if failure=='generation': connection.execute(update(rm.control).values(generation='9'*32))
            elif failure=='key': connection.execute(update(signing.control).values(generation='9'*32))
            else: connection.execute(update(rm.routes).values(enabled=False))
    with db.connect() as connection:
        with pytest.raises((publication.TextPageChanged,rm.ProjectionUnavailable)):
            publication.text_part(connection,rm.state(connection),source,token,0)
    assert publication.TOKEN_SECONDS<=retention_grace()


def retention_grace(): return publication.retention.GRACE_SECONDS


def test_old_text_token_survives_parent_replacement_within_short_grace_without_reading_current_body(db):
    enable(db);access=read(db)['autoscaling']['curve'][0]['text_pages']
    with db.begin() as connection: connection.execute(update(rm.snapshots).values(payload_json='changed parent'))
    with db.connect() as connection:
        # Historical authorization is pinned to the old signed point, not
        # redirected to a newer report/text. GC protects it longer than TTL.
        assert publication.text_part(connection,rm.state(connection),1,access['token'],access['parts']-1)['body']


def test_family_registration_never_enters_generic_builder_or_promotes_without_independent_reference(db,monkeypatch):
    monkeypatch.setattr(panels,'build_payload',lambda *_a,**_k:pytest.fail('No generic source serializer'))
    for promote in (False,True):
        with pytest.raises(rm.ProjectionUnavailable,match='independente'):
            panels.configure_reader(db,publication.FAMILY,1,promote=promote)
    with db.connect() as connection: assert connection.execute(select(rm.routes)).first() is None
    assert not panels.valid_scope(publication.FAMILY,0)


def test_text_token_renewal_cannot_outlive_an_existing_retirement_deadline(db):
    enable(db)
    with db.begin() as connection:
        connection.execute(publication.retention.retired.insert().values(tenant_id=TENANT,generation=POINT,protocol=1,
            root_generation=ROOT,source_id=1,table_contract=publication.retention.TABLE_CONTRACT,state='WORKING',
            table_index=0,cursor_json='[]',not_before=AT+timedelta(seconds=30),last_served=0,failures=0))
    access=read(db)['autoscaling']['curve'][0]['text_pages']
    assert access['expires_at']==int(AT.timestamp())+30
    with db.begin() as connection: connection.execute(update(publication.retention.retired).values(not_before=AT-timedelta(seconds=1)))
    with pytest.raises(rm.ProjectionUnavailable): read(db)


def test_full_original_unicode_null_and_tail_are_accessible_via_bounded_parts_without_parent_recomposition(db,monkeypatch):
    enable(db); access=read(db)['autoscaling']['curve'][0]['text_pages']
    monkeypatch.setattr(publication.document,'result',lambda *_a:pytest.fail('No private parent recomposition'))
    with db.connect() as connection:
        raw=''.join(publication.text_part(connection,rm.state(connection),1,access['token'],ordinal)['body']
            for ordinal in range(access['parts']))
    values=json.loads(raw)
    assert values==dict(host_capacity_reason='host 😀 '*3000+' original tail',autoscale_reason=None)


def test_actual_http_routes_expose_read_provenance_and_text_conflicts_without_writes(db,monkeypatch):
    import httpx
    enable(db)
    def session():
        with Session(db) as value: yield value
    monkeypatch.setitem(main.app.dependency_overrides,main.get_session,session)
    async def scenario():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app),base_url='http://test') as client:
            response=await client.get('/api/sources/1/completion-statistics')
            assert response.status_code==200,response.text
            assert response.headers['X-Raijin-Read-Version']=='11'
            assert response.headers['X-Raijin-Read-State']=='AVAILABLE'
            assert response.headers['Cache-Control']=='no-store'
            token=response.json()['autoscaling']['curve'][0]['text_pages']['token']
            part=await client.get('/api/sources/1/completion-statistics/text',params=dict(token=token,part=0))
            assert part.status_code==200 and len(part.json()['body'])==texts.PART_CHARS
            invalid=await client.get('/api/sources/1/completion-statistics/text',params=dict(token=token+'a',part=0))
            assert invalid.status_code==409
    asyncio.run(scenario())
    assert main.auth_route_requirement('/api/sources/1/completion-statistics/text','GET')==main.ConsoleRole.VIEWER


@pytest.mark.parametrize('change',['parent','key','source'])
def test_mid_read_publication_policy_or_source_change_is_rejected_not_merged(db,monkeypatch,change):
    original=publication._freshness
    calls=[]
    def changing(connection,current,source,stamp):
        result=original(connection,current,source,stamp)
        calls.append(source)
        if len(calls)==1:
            if change=='parent': connection.execute(update(rm.snapshots).values(version=current['version']+1))
            elif change=='key': connection.execute(update(signing.control).values(generation='9'*32))
            else: connection.execute(delete(main.Source.__table__).where(main.Source.id==source))
        return result
    monkeypatch.setattr(publication,'_freshness',changing)
    with pytest.raises(rm.ProjectionUnavailable): read(db)


def test_publication_replacement_and_source_pointer_are_atomic_when_root_unit_rolls_back(db):
    with db.begin() as connection:
        before=list(connection.execute(select(rm.snapshots)))
        row=dict(connection.execute(select(publication.document.documents)).mappings().one())
        with pytest.raises(RuntimeError):
            with connection.begin_nested():
                ctx=rm.state(connection)
                connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
                assert publication.publish(connection,ctx,dict(source_id=1,generation=POINT,source_version=row['source_version'],
                    sampled_at=row['sampled_at'],computed_at=row['computed_at'],checksum=row['checksum'],statistics=json.loads(row['body_json'])),
                    frozen_series=dict(source_id=1,limit_mbps=0,samples=0,measurement_samples=0,points=[]))
                raise RuntimeError('crash after public parent write')
        assert list(connection.execute(select(rm.snapshots)))==before
