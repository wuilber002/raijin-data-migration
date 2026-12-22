"""Co-owned history retirement runs on the existing Root collector, not a GC worker."""
import time
import json
from copy import deepcopy
from datetime import timedelta

import pytest
from sqlalchemy import event,select,text,update
from sqlalchemy.exc import OperationalError

from app import main,console_read_models as rm,console_flight_retention as gc
from app import console_flight_source_retention as source
from app import console_source_series as series,console_source_series_driver as driver
from app import console_source_series_replay as replay
from test_console_flight_capacity_basis import (model as basis_model,capacity_model,source_model,base_model,
    context_model,frame_model,receipt_model,pricing_postgres,root,AT,unit,begin,finish,replace,live_packet,
    fixture,pipeline_postgres,segment,payload,settle)
from test_console_flight_retention import prepare,collect

basis=source.basis


@pytest.fixture
def model(basis_model,monkeypatch):
    prepare(basis_model)
    with basis_model.begin() as c:
        for owner in (basis.lane,driver,replay):owner.metadata.create_all(c)
    clock=[AT];monkeypatch.setattr(rm,'now',lambda:clock[0])
    return basis_model,clock


def pair(model):
    engine,clock=model
    replace(engine,{('objects',1):live_packet()})
    old=begin(engine);finish(engine,old)
    clock[0]+=timedelta(seconds=1)
    new=begin(engine);expected,_=finish(engine,new)
    return old,new,expected


@pytest.mark.parametrize('limit',[1,8])
def test_source_coowners_are_collected_in_paid_pages_without_touching_replacement_or_domain(model,limit):
    engine,clock=model;old,new,expected=pair(model)
    due=unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new))
    assert unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new))==due
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:basis.result(c,s,old))
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:basis.calibration.result(c,s,old))
    with engine.connect() as c:assert c.scalar(select(gc.retired.c.protocol))==source.VERSION
    assert unit(engine,lambda c,s:gc.advance(c,s,limit))==0
    clock[0]=due+timedelta(seconds=1)
    statements=[]
    def trace(_c,_cur,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',trace)
    try:collect(engine,old,limit)
    finally:event.remove(engine,'before_cursor_execute',trace)
    assert unit(engine,lambda c,s:basis.result(c,s,new))==expected
    with engine.connect() as c:
        for table in source.tables():assert not c.execute(select(table).where(table.c.generation==old)).first()
    assert not any('from '+name+' ' in sql or 'join '+name+' ' in sql for sql in statements
        for name in ('objects','sources','waves','transfer_queue_items','console_read_contributions'))


def test_source_leases_are_immutable_and_no_new_series_or_replay_can_adopt_retired_inputs(model,monkeypatch):
    engine,clock=model;old,new,_expected=pair(model);token='b'*32
    monkeypatch.setattr(gc,'GRACE_SECONDS',0)
    expected=unit(engine,lambda c,s:basis.result(c,s,old))
    expiry=unit(engine,lambda c,s:gc.pin(c,s,old,token,seconds=90))
    unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new))
    assert unit(engine,lambda c,s:gc.pin(c,s,old,token,seconds=3600))==expiry
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:gc.pin(c,s,old,'c'*32))
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:series.begin(c,s,old,resolution=24,input_kind='throughput'))
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:replay.begin(c,s,old))
    assert unit(engine,lambda c,s:gc.advance(c,s,8))==1
    def read(c,s):
        if c.dialect.name=='postgresql':c.exec_driver_sql('SET TRANSACTION READ ONLY')
        def guard(_c,_cur,sql,*_args):assert sql.lstrip().lower().startswith('select')
        event.listen(c,'before_cursor_execute',guard)
        try:return basis.result(c,s,old,lease_id=token)
        finally:event.remove(c,'before_cursor_execute',guard)
    assert unit(engine,read)==expected
    clock[0]=expiry+timedelta(seconds=1);collect(engine,old)
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:basis.result(c,s,old,lease_id=token))


def test_last_complete_source_active_source_and_wrong_source_replacement_are_protected(model):
    engine,_clock=model;active=begin(engine)
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:gc.retire(c,s,active))
    finish(engine,active)
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:gc.retire(c,s,active))
    other=begin(engine);finish(engine,other)
    with engine.begin() as c:c.execute(update(basis.jobs).where(basis.jobs.c.generation==other).values(source_id=2))
    with pytest.raises((ValueError,rm.ProjectionUnavailable)):unit(engine,lambda c,s:gc.retire(c,s,active,replacement=other))
    with engine.connect() as c:assert not c.execute(select(gc.retired)).first()


@pytest.mark.parametrize('damage',['future-image','future-lease','history','successor','manifest','cursor'])
def test_unknown_or_changed_source_inputs_quarantine_without_deleting_the_page(model,damage):
    engine,clock=model;old,new,_=pair(model)
    due=unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new));clock[0]=due+timedelta(seconds=1)
    tenant,root_generation=unit(engine,lambda c,s:(s['tenant_id'],s['generation']))
    with engine.begin() as c:
        if damage=='future-image':c.execute(update(basis.copies).where(basis.copies.c.generation==old).values(protocol=99))
        elif damage=='future-lease':c.execute(gc.leases.insert().values(tenant_id=tenant,generation=old,lease_id='f'*32,
            protocol=99,root_generation=root_generation,expires_at=AT-timedelta(seconds=1)))
        elif damage=='history':c.execute(update(basis.capture.jobs).where(basis.capture.jobs.c.generation==old).values(limit_mbps=999))
        elif damage=='successor':c.execute(update(basis.jobs).where(basis.jobs.c.generation==new).values(configured_mbps=999))
        else:c.execute(update(gc.retired).values(**({'manifest_json':'{}'} if damage=='manifest' else {'cursor_json':'[true]'})))
        before=list(c.execute(select(basis.copies).where(basis.copies.c.generation==old)))
    unit(engine,lambda c,s:gc.advance(c,s,8))
    with engine.connect() as c:
        assert list(c.execute(select(basis.copies).where(basis.copies.c.generation==old)))==before
        assert c.scalar(select(gc.retired.c.state))=='BLOCKED'


def test_late_failure_rolls_back_source_rows_and_cursor_even_if_outer_work_commits(model,monkeypatch):
    engine,clock=model;old,new,_=pair(model)
    due=unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new));clock[0]=due+timedelta(seconds=1)
    with engine.connect() as c:before=list(c.execute(select(basis.copies).where(basis.copies.c.generation==old)))
    original=gc._page
    def late(c,*args):
        result=original(c,*args);c.info['console_projection_budget']=(c.get_transaction(),time.monotonic()-1)
        return result
    monkeypatch.setattr(gc,'_page',late)
    def caught(c,s):
        with pytest.raises(rm.ProjectionUnavailable):gc.advance(c,s,8)
        c.execute(update(rm.control).values(version=s['version']+1))
    unit(engine,caught)
    with engine.connect() as c:
        assert list(c.execute(select(basis.copies).where(basis.copies.c.generation==old)))==before
        row=c.execute(select(gc.retired)).mappings().one()
        assert row['state']=='WORKING' and row['table_index']==0 and row['cursor_json']=='[]'


def test_source_collection_retries_only_three_times_and_never_restarts_the_cursor(model,monkeypatch):
    engine,clock=model;old,new,_=pair(model)
    due=unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new));clock[0]=due+timedelta(seconds=1)
    original=gc._page
    def conflict(*args):
        original(*args);raise OperationalError('local-test',{},Exception('injected'))
    monkeypatch.setattr(gc,'_page',conflict)
    for n in (1,2,3):
        unit(engine,lambda c,s:gc.advance(c,s,8))
        with engine.connect() as c:
            row=c.execute(select(gc.retired)).mappings().one()
            assert row['failures']==n and row['table_index']==0 and row['cursor_json']=='[]'
            assert row['state']==('BLOCKED' if n==3 else 'WORKING')
        clock[0]+=timedelta(seconds=31)
    monkeypatch.setattr(gc,'_page',original)
    unit(engine,lambda c,s:gc.retry(c,s,old));collect(engine,old)


def test_source_automatic_supersession_releases_a_slot_but_keeps_last_complete(model,monkeypatch):
    engine,clock=model;old,new,expected=pair(model)
    monkeypatch.setattr(basis,'MAX_RETAINED',2)
    with pytest.raises(basis.BasisQuotaExceeded):begin(engine)
    assert unit(engine,lambda c,s:basis.advance(c,s,8))==(1,False)
    assert unit(engine,lambda c,s:basis.advance(c,s,8))==(1,True)
    with engine.connect() as c:due=basis.lane.timestamp(c.scalar(select(gc.retired.c.not_before)))
    clock[0]=due+timedelta(seconds=1);collect(engine,old)
    assert unit(engine,lambda c,s:basis.result(c,s,new))==expected
    third=begin(engine);finish(engine,third)
    assert third not in (old,new)


def test_owned_aborted_source_is_automatically_collectible_without_replacement(model,monkeypatch):
    engine,clock=model
    replace(engine,{('objects',i):live_packet() for i in (1,2)})
    old=begin(engine)
    with monkeypatch.context() as patch:
        patch.setattr(basis,'MAX_ROWS',1)
        unit(engine,lambda c,s:basis.advance(c,s,8))
    with engine.connect() as c:assert c.scalar(select(basis.jobs.c.state))=='ABORTED'
    assert unit(engine,lambda c,s:basis.advance(c,s,8))==(1,False)
    with engine.connect() as c:
        row=c.execute(select(gc.retired)).mappings().one()
        assert row['replacement'] is None
        clock[0]=basis.lane.timestamp(row['not_before'])+timedelta(seconds=1)
    collect(engine,old)
    with engine.connect() as c:assert not c.execute(select(basis.jobs)).first()


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_actual_root_automatically_supersedes_and_collects_source_bases_on_existing_queue(request,backend,monkeypatch):
    engine,factory,_project,source_id=request.getfixturevalue(backend)
    clock=[AT];monkeypatch.setattr(rm,'now',lambda:clock[0]);monkeypatch.setattr(main,'utcnow',lambda:clock[0])
    monkeypatch.setattr(gc,'GRACE_SECONDS',0)
    with factory() as s:
        main.runtime_settings(s).max_throughput_mbps=25
        obj=main.ObjectRecord(source_id=source_id,object_key='source-retention-live',size_bytes=10,state='TRANSFERRING',
            transfer_rate_mbps=10,transfer_progress_at=AT)
        s.add(obj);s.commit();object_id=obj.id
    settle(engine)
    points=[]
    for _ in range(2):
        point=unit(engine,lambda c,s:basis.begin(c,s,source_id));points.append(point)
        for _ in range(200):
            rm.consume(engine,batch_size=32)
            with engine.connect() as c:
                state=c.scalar(select(basis.jobs.c.state).where(basis.jobs.c.generation==point))
                assert state!='ABORTED'
                if state=='DONE':break
        else:pytest.fail('Root did not complete source basis')
        clock[0]+=timedelta(seconds=1)
    old,new=points
    for _ in range(200):
        rm.consume(engine,batch_size=32)
        with engine.connect() as c:
            if (not c.execute(select(basis.jobs).where(basis.jobs.c.generation==old)).first()
                    and not c.execute(select(gc.retired).where(gc.retired.c.generation==old)).first()):break
    else:pytest.fail('Root did not automatically collect old source basis')
    with engine.connect() as c:
        assert rm.state(c)['consecutive_failures']==0
        assert not c.execute(select(gc.retired)).first()
    assert unit(engine,lambda c,s:basis.result(c,s,new))['profile']['effective_mbps']==10
    with factory() as s:assert s.get(main.ObjectRecord,object_id).state=='TRANSFERRING'


@pytest.mark.parametrize('foreign',['series','driver','replay','lane'])
def test_source_retirement_never_adopts_another_producer_or_active_reference(model,foreign):
    engine,_clock=model;old,new,_=pair(model)
    with root(engine) as (c,s):
        if foreign=='series':series.begin(c,s,old,resolution=24,input_kind='throughput')
        elif foreign=='driver':
            c.execute(driver.retired.insert().values(tenant_id=s['tenant_id'],generation=old,protocol=1,
                root_generation=s['generation'],source_id=1,table_contract=driver.CONTRACT,table_index=0,
                cursor_json='[]',state='PENDING',not_before=AT))
        elif foreign=='replay':
            c.execute(replay.jobs.insert().values(tenant_id='candidate',generation='e'*32,protocol=99,
                root_generation='d'*32,source_tenant=s['tenant_id'],source_root=s['generation'],source_generation=old,
                source_id=1,source_checksum='a'*64,data_sha256='a'*64,header_sha256='a'*64,row_count=0,
                state='COPYING',cursor_kind='',cursor_id=0,copied=0))
        else:
            c.execute(basis.lane.copies.insert().values(tenant_id=s['tenant_id'],generation=old,entity_type='x',entity_id=1,
                parent_id=0,joined=False,protocol=99,present=False,payload_json='{}'))
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new))
    assert not unit(engine,lambda c,s:source.supersede(c,s))
    with engine.connect() as c:assert not c.execute(select(gc.retired)).first()


@pytest.mark.parametrize('damage',['foreign-calibration','foreign-seal','wrong-phase'])
def test_unknown_child_ownership_is_refused_before_recording_a_retirement(model,damage):
    engine,_clock=model;old,new,_=pair(model)
    with engine.begin() as c:
        table= {'foreign-calibration':basis.calibration.jobs,'foreign-seal':basis.capture.certificates.seals,
            'wrong-phase':basis.jobs}[damage]
        c.execute(update(table).where(table.c.generation==old).values(**({'phase':'LIVE'} if damage=='wrong-phase' else {'protocol':99})))
        before={t.name:list(c.execute(select(t))) for t in source.tables()}
    with pytest.raises((ValueError,rm.ProjectionUnavailable)):unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new))
    with engine.connect() as c:
        assert not c.execute(select(gc.retired)).first()
        assert all(list(c.execute(select(t)))==before[t.name] for t in source.tables())


@pytest.mark.parametrize('field,bad',[
    ('protocol',True),('protocol',99),('source_id',True),('source_id',0),
    ('source_version',True),('source_version',-1),('root_generation','f'*32),
    ('sampled_at',None),('sampled_at','x'*65),('fingerprint','not-a-digest'),('state','BUILDING'),
    ('seal-time',AT.isoformat()),('nested-successor',{}),('sibling-source',2),('sibling-version',0),('missing-calibration',None),
])
def test_source_manifest_strictly_rejects_future_ambiguous_or_nested_fields(field,bad):
    base=dict(protocol=1,root_generation='a'*32,source_id=1,source_version=1,
        sampled_at=AT.isoformat(),state='DONE',fingerprint='a'*64)
    point=dict(contract=source.contract(),valid=True,basis=base,
        history=dict(base,state='SEALED'),calibration=dict(base,protocol=2),seal=dict(base,state='SEALED',sampled_at=None))
    manifest=dict(point,successor=deepcopy(point))
    row=dict(generation='b'*32,replacement='c'*32,protocol=2,root_generation='a'*32,
        state='WORKING',table_index=0,failures=0,manifest_json=json.dumps(manifest))
    current=dict(tenant_id='source',generation='a'*32,version=1)
    assert gc._record(row,current)==manifest
    if field=='nested-successor':manifest['successor']['successor']=bad
    elif field=='seal-time':manifest['successor']['seal']['sampled_at']=bad
    elif field=='sibling-source':manifest['successor']['history']['source_id']=bad
    elif field=='sibling-version':manifest['successor']['history']['source_version']=bad
    elif field=='missing-calibration':manifest['successor']['calibration']=bad
    else:manifest['successor']['basis'][field]=bad
    row['manifest_json']=json.dumps(manifest)
    with pytest.raises((ValueError,TypeError,rm.ProjectionUnavailable)):gc._record(row,current)


def test_exact_source_retirement_pages_remain_indexed_deep_inside_frozen_inputs(pricing_postgres,record_testsuite_property):
    engine=pricing_postgres
    with engine.begin() as c:
        basis.metadata.create_all(c);basis.capture.metadata.create_all(c)
        c.execute(text('''INSERT INTO console_flight_basis_images
            (tenant_id,generation,entity_id,protocol,present)
            SELECT 'seek',:generation,n,1,false FROM generate_series(1,40000)n'''),dict(generation='b'*32))
        c.execute(text('''INSERT INTO console_source_series_input_rows
            (tenant_id,generation,entity_type,entity_id,protocol,present,payload_json)
            SELECT 'seek',:generation,'transfer_lane_segments',n,1,false,'{}' FROM generate_series(1,40000)n'''),dict(generation='b'*32))
        for table,cursor in ((basis.copies,[39000]),(basis.capture.rows,['transfer_lane_segments',39000])):
            c.exec_driver_sql('ANALYZE '+table.name)
            row=dict(generation='b'*32,cursor_json=json.dumps(cursor))
            query,_keys,_condition=gc._page_query(dict(tenant_id='seek'),row,table,8)
            sql=str(query.compile(dialect=c.dialect,compile_kwargs=dict(literal_binds=True)))
            plan=c.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+sql).scalar_one()[0]['Plan']
            def nodes(item):
                yield item
                for child in item.get('Plans',[]):yield from nodes(child)
            assert plan['Actual Rows']==8 and any('Index' in n['Node Type'] for n in nodes(plan)),plan
            assert all(n['Node Type'] not in ('Sort','Seq Scan') and not n.get('Rows Removed by Filter',0) for n in nodes(plan)),plan
            blocks=plan.get('Shared Hit Blocks',0)+plan.get('Shared Read Blocks',0)
            assert blocks<=8,plan
            record_testsuite_property('source_retirement_'+table.name+'_blocks',blocks)
