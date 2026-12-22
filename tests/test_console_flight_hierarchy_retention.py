"""Source-profile retirement releases owned points without deleting SOURCE history."""
import json
import time
from copy import deepcopy
from datetime import timedelta

import pytest
from sqlalchemy import event,select,update
from sqlalchemy.exc import OperationalError

from app import main,console_read_models as rm,console_flight_retention as gc
from app import console_flight_hierarchy_retention as retention
from test_console_flight_source_retention import (model as source_retention_model,basis_model,capacity_model,
    source_model,base_model,context_model,frame_model,receipt_model,pricing_postgres,root,AT,unit,
    fixture,pipeline_postgres,replace,live_packet,payload,segment,settle)
from test_console_flight_retention import collect

h=retention.hierarchy


@pytest.fixture
def model(source_retention_model):
    engine,clock=source_retention_model
    with root(engine) as (c,s):
        h.install(c);h.capacity.inputs.install(c);h.capacity.inputs.prepare(c,s,fresh=True)
        rm._upsert(c,rm.bootstrap,dict(tenant_id=s['tenant_id'],entity_type=h.capacity.inputs.RUNTIME,cursor_id=0,enumerated=True),
            ('tenant_id','entity_type'),('enumerated',))
        source_packet=json.loads(c.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id==s['tenant_id'],
            rm.ledger.c.entity_type=='sources',rm.ledger.c.entity_id==1)))
        source_packet.update(p=7,**h.capacity.inputs.encode('sources',dict(id=1,migration_project_id=7)))
        c.execute(update(rm.ledger).where(rm.ledger.c.tenant_id==s['tenant_id'],rm.ledger.c.entity_type=='sources',
            rm.ledger.c.entity_id==1).values(payload_json=rm.dumps(source_packet)))
        h.capacity.inputs.sync(c,s,{('sources',1):source_packet})
    replace(engine,{('objects',1):live_packet()})
    return engine,clock


def begin(model):return unit(model[0],lambda c,s:h.begin(c,s,1,[]))


def finish(model,point):
    engine,clock=model
    for _ in range(200):
        row=unit(engine,lambda c,s:h._get(c,s,point))
        assert row['state']!='ABORTED',row
        if row['state']=='DONE':return unit(engine,lambda c,s:h.result(c,s,point))
        clock[0]+=timedelta(seconds=1)
        for owner in (h.capacity.lane,h.capacity,h.source):unit(engine,lambda c,s:owner.advance(c,s,8))
        unit(engine,lambda c,s:h.advance(c,s,8))
    pytest.fail('Hierarchy did not finish from paid companion pages')


def pair(model):
    old=begin(model);finish(model,old)
    model[1][0]+=timedelta(seconds=1)
    new=begin(model);answer=finish(model,new)
    return old,new,answer


@pytest.mark.parametrize('limit',[1,8])
def test_paid_hierarchy_collection_preserves_substitute_and_separately_owned_source_history(model,limit):
    engine,clock=model;old,new,expected=pair(model)
    with engine.connect() as c:
        child=c.scalar(select(h.jobs.c.source_generation).where(h.jobs.c.generation==old))
        source_before={t.name:list(c.execute(select(t).where(t.c.generation==child))) for t in h.source.metadata.sorted_tables}
    due=unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new))
    assert unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new))==due
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:h.result(c,s,old))
    with engine.connect() as c:assert c.scalar(select(gc.retired.c.protocol))==3
    clock[0]=due+timedelta(seconds=1);collect(engine,old,limit)
    assert unit(engine,lambda c,s:h.result(c,s,new))==expected
    with engine.connect() as c:
        for t in retention.tables():assert not c.execute(select(t).where(t.c.generation==old)).first()
        assert all(list(c.execute(select(t).where(t.c.generation==child)))==source_before[t.name] for t in h.source.metadata.sorted_tables)
        assert c.execute(select(rm.facts.panel_jobs).where(rm.facts.panel_jobs.c.family==h.source.FAMILY)).first()


def test_last_complete_hierarchy_and_active_build_cannot_be_removed_without_substitute(model):
    engine,_=model;point=begin(model)
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:gc.retire(c,s,point))
    finish(model,point)
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:gc.retire(c,s,point))
    with engine.connect() as c:assert not c.execute(select(gc.retired)).first()


def test_existing_hierarchy_lease_survives_but_new_leases_and_unleased_reads_are_blocked(model,monkeypatch):
    engine,clock=model;old,new,_=pair(model);token='b'*32
    expected=unit(engine,lambda c,s:h.result(c,s,old))
    monkeypatch.setattr(gc,'GRACE_SECONDS',0)
    expiry=unit(engine,lambda c,s:gc.pin(c,s,old,token,seconds=90))
    unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new))
    assert unit(engine,lambda c,s:gc.pin(c,s,old,token,seconds=3600))==expiry
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:gc.pin(c,s,old,'c'*32))
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:h.result(c,s,old))
    assert unit(engine,lambda c,s:h.result(c,s,old,lease_id=token))==expected
    def read(c,s):
        if c.dialect.name=='postgresql':c.exec_driver_sql('SET TRANSACTION READ ONLY')
        def guard(_c,_cur,sql,*_args):
            sql=' '.join(sql.lower().split())
            assert sql.startswith('select') and all(k not in sql for k in ('sum(', 'count(', 'group by'))
            assert all('from '+t+' ' not in sql for t in ('objects','sources','waves','console_read_contributions','console_flight_capacity_builds'))
        event.listen(c,'before_cursor_execute',guard)
        try:return h.result(c,s,old,lease_id=token)
        finally:event.remove(c,'before_cursor_execute',guard)
    assert unit(engine,read)==expected
    assert unit(engine,lambda c,s:gc.advance(c,s,8))==1
    clock[0]=expiry+timedelta(seconds=1);collect(engine,old)
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:h.result(c,s,old,lease_id=token))


def test_profile_substitute_may_change_capacity_tier_without_destroying_last_source_profile(model):
    engine,clock=model;old=begin(model);finish(model,old)
    old_child=unit(engine,lambda c,s:h._get(c,s,old)['source_generation'])
    with root(engine) as (c,s):
        value=h.capacity.inputs.encode(h.capacity.inputs.RUNTIME,dict(id=1,observed_at=clock[0],aggregate_mbps=30))
        h.capacity.inputs.sync(c,s,{(h.capacity.inputs.RUNTIME,1):value})
    new=begin(model);answer=finish(model,new)
    assert answer['profile']['scope']=='RUNTIME'
    due=unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new));clock[0]=due+timedelta(seconds=1)
    collect(engine,old)
    for _ in range(10):
        if unit(engine,lambda c,s:h.source.advance(c,s,8))[1]:break
    assert unit(engine,lambda c,s:h.source.result(c,s,old_child))['profile']['basis']=='ACTIVE_SNAPSHOT'
    assert unit(engine,lambda c,s:h.result(c,s,new))==answer


def test_replay_can_continue_to_hold_source_after_hierarchy_reference_is_detached(model):
    from app import console_source_series_replay as replay
    engine,clock=model;old,new,_=pair(model)
    child=unit(engine,lambda c,s:h._get(c,s,old)['source_generation'])
    with root(engine) as (c,s):
        c.execute(replay.jobs.insert().values(tenant_id='candidate',generation='e'*32,protocol=99,
            root_generation='d'*32,source_tenant=s['tenant_id'],source_root=s['generation'],source_generation=child,
            source_id=1,source_checksum='a'*64,data_sha256='a'*64,header_sha256='a'*64,row_count=0,
            state='COPYING',cursor_kind='',cursor_id=0,copied=0))
    due=unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new));clock[0]=due+timedelta(seconds=1)
    collect(engine,old)
    assert unit(engine,lambda c,s:replay.protects(c,s,child))
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:gc.retire(c,s,child,
        replacement=h._get(c,s,new)['source_generation']))
    assert unit(engine,lambda c,s:h.source.result(c,s,child))['profile']['basis']=='ACTIVE_SNAPSHOT'


@pytest.mark.parametrize('damage',['protocol','manifest','cursor','source','replacement','future-row','future-lease'])
def test_changed_or_future_contracts_preserve_page_and_require_review(model,damage):
    engine,clock=model;old,new,_=pair(model)
    due=unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new));clock[0]=due+timedelta(seconds=1)
    with root(engine) as (c,s):
        if damage=='protocol':c.execute(update(gc.retired).values(protocol=99))
        elif damage=='manifest':c.execute(update(gc.retired).values(manifest_json='{}'))
        elif damage=='cursor':c.execute(update(gc.retired).values(cursor_json='[true]'))
        elif damage=='source':
            child=h._get(c,s,old)['source_generation']
            c.execute(update(h.source.jobs).where(h.source.jobs.c.generation==child).values(configured_mbps=999))
        elif damage=='replacement':c.execute(update(h.jobs).where(h.jobs.c.generation==new).values(profile_sha256='f'*64))
        elif damage=='future-row':c.execute(update(h.capacity.copies).where(h.capacity.copies.c.generation==old).values(protocol=99))
        else:c.execute(gc.leases.insert().values(tenant_id=s['tenant_id'],generation=old,lease_id='f'*32,
            protocol=99,root_generation=s['generation'],expires_at=clock[0]-timedelta(seconds=1)))
        before={t.name:list(c.execute(select(t).where(t.c.generation==old))) for t in retention.tables()}
    for _ in range(5):
        unit(engine,lambda c,s:gc.advance(c,s,8))
        with engine.connect() as c:
            state=c.scalar(select(gc.retired.c.state))
            if state=='BLOCKED' or damage=='protocol':break
    with engine.connect() as c:
        # Earlier empty pages may advance; no corrupt point's stored rows vanish.
        assert all(list(c.execute(select(t).where(t.c.generation==old)))==before[t.name] for t in retention.tables())
        assert c.scalar(select(gc.retired.c.state))==('WORKING' if damage=='protocol' else 'BLOCKED')


def test_late_page_failure_rolls_back_rows_and_cursor_even_when_outer_work_commits(model,monkeypatch):
    engine,clock=model;old,new,_=pair(model)
    due=unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new));clock[0]=due+timedelta(seconds=1)
    # Reach the nonempty capacity page; this must undo an actual deletion,
    # not merely roll back a cursor advance across empty lane tables.
    for _ in range(2):unit(engine,lambda c,s:gc.advance(c,s,8))
    with engine.connect() as c:
        before=list(c.execute(select(h.capacity.copies).where(h.capacity.copies.c.generation==old)))
        assert before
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
        row=c.execute(select(gc.retired)).mappings().one()
        assert row['state']=='DELETING' and row['table_index']==2 and row['cursor_json']=='[]'
        assert list(c.execute(select(h.capacity.copies).where(h.capacity.copies.c.generation==old)))==before


def test_hierarchy_conflicts_retry_three_times_after_rollback_then_resume_same_cursor(model,monkeypatch):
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


def test_automatic_supersession_releases_namespace_slot_and_never_retires_protected_successor(model,monkeypatch):
    engine,clock=model;old,new,expected=pair(model)
    monkeypatch.setattr(h,'MAX_RETAINED',2)
    with pytest.raises(rm.ProjectionUnavailable):begin(model)
    assert unit(engine,lambda c,s:h.advance(c,s,8))==(1,False,False)
    assert unit(engine,lambda c,s:h.advance(c,s,8))==(1,True,False)
    with engine.connect() as c:due=gc.lane.timestamp(c.scalar(select(gc.retired.c.not_before)))
    clock[0]=due+timedelta(seconds=1);collect(engine,old)
    assert unit(engine,lambda c,s:h.result(c,s,new))==expected
    third=begin(model);finish(model,third)
    assert third not in (old,new)


def test_aborted_owned_points_and_unused_source_fallback_are_collected_by_their_respective_contracts(model):
    engine,clock=model;point=begin(model)
    child=unit(engine,lambda c,s:h._get(c,s,point)['source_generation'])
    unit(engine,lambda c,s:h.capacity.lane.abort(c,s,point,ValueError('local-test')))
    unit(engine,lambda c,s:h.advance(c,s,8))
    assert unit(engine,lambda c,s:h._get(c,s,point)['state'])=='ABORTED'
    assert unit(engine,lambda c,s:h.advance(c,s,8))==(1,False,False)
    with engine.connect() as c:
        row=c.execute(select(gc.retired)).mappings().one()
        assert row['protocol']==3 and row['replacement'] is None
        clock[0]=gc.lane.timestamp(row['not_before'])+timedelta(seconds=1)
    collect(engine,point)
    assert unit(engine,lambda c,s:h.source._get(c,s,child)['state'])=='ABORTED'
    assert unit(engine,lambda c,s:h.source.advance(c,s,8))==(1,False)
    with engine.connect() as c:
        row=c.execute(select(gc.retired)).mappings().one()
        assert row['protocol']==2 and row['generation']==child
        clock[0]=gc.lane.timestamp(row['not_before'])+timedelta(seconds=1)
    collect(engine,child)
    with engine.connect() as c:
        assert not c.execute(select(h.source.jobs).where(h.source.jobs.c.generation==child)).first()
        assert not c.execute(select(h.source.capture.jobs).where(h.source.capture.jobs.c.generation==child)).first()


def test_successor_hierarchy_is_protected_until_all_of_its_predecessor_is_collected(model):
    engine,clock=model;old,new,_=pair(model)
    third=begin(model);finish(model,third)
    due=unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new))
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:gc.retire(c,s,new,replacement=third))
    clock[0]=due+timedelta(seconds=1);collect(engine,old)
    unit(engine,lambda c,s:gc.retire(c,s,new,replacement=third))


def test_completed_source_replacement_may_stay_pinned_by_new_hierarchy_while_old_source_is_collected(model):
    engine,clock=model;old,new,expected=pair(model)
    old_source=unit(engine,lambda c,s:h._get(c,s,old)['source_generation'])
    new_source=unit(engine,lambda c,s:h._get(c,s,new)['source_generation'])
    due=unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new));clock[0]=due+timedelta(seconds=1)
    collect(engine,old)
    unit(engine,lambda c,s:gc.retire(c,s,old_source,replacement=new_source))
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:gc.retire(c,s,new_source))
    with engine.connect() as c:
        row=c.execute(select(gc.retired).where(gc.retired.c.generation==old_source)).mappings().one()
        clock[0]=gc.lane.timestamp(row['not_before'])+timedelta(seconds=1)
    collect(engine,old_source)
    assert unit(engine,lambda c,s:h.result(c,s,new))==expected
    assert unit(engine,lambda c,s:h.source.result(c,s,new_source))['profile']['basis']=='ACTIVE_SNAPSHOT'


def test_future_hierarchy_cannot_alias_a_profile_identity_as_its_source_input(model):
    engine,_clock=model;old,new,_=pair(model)
    with engine.begin() as c:
        row=dict(c.execute(select(h.jobs).where(h.jobs.c.generation==old)).mappings().one())
        c.execute(h.jobs.insert().values(**dict(row,generation='f'*32,protocol=99,source_generation=old)))
    with pytest.raises(rm.ProjectionUnavailable):unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new))
    with engine.connect() as c:assert not c.execute(select(gc.retired)).first()


def test_bounded_full_cohort_header_is_fingerprinted_without_truncating_valid_500_wave_metadata(model):
    engine,clock=model;old,new,_=pair(model)
    with engine.begin() as c:
        row=c.execute(select(h.capacity.lane.jobs).where(h.capacity.lane.jobs.c.generation==old)).mappings().one()
        cursor=json.loads(row['cursor_json']);cursor['wave']=500
        cohort=[dict(id=n,source_id=1,terminal=None,expected=0,first=None) for n in range(1,501)]
        raw=rm.dumps(cohort);assert len(raw)>4096
        c.execute(update(h.capacity.lane.jobs).where(h.capacity.lane.jobs.c.generation==old).values(
            cohort_json=raw,cursor_json=rm.dumps(cursor)))
    due=unit(engine,lambda c,s:gc.retire(c,s,old,replacement=new));clock[0]=due+timedelta(seconds=1)
    collect(engine,old)
    assert unit(engine,lambda c,s:h.result(c,s,new))['source_id']==1


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_actual_root_collects_hierarchy_when_wave_cohort_grows_without_domain_mutation(request,backend,monkeypatch):
    engine,factory,_project,source=request.getfixturevalue(backend);clock=[AT]
    monkeypatch.setattr(rm,'now',lambda:clock[0]);monkeypatch.setattr(main,'utcnow',lambda:clock[0]);monkeypatch.setattr(gc,'GRACE_SECONDS',0)
    with factory() as s:
        main.runtime_settings(s).max_throughput_mbps=25
        s.add(main.RuntimeLaneMeasurement(observed_at=AT,aggregate_mbps=30));s.commit()
    settle(engine)
    def complete(point):
        for _ in range(200):
            clock[0]+=timedelta(seconds=1);rm.consume(engine,batch_size=32)
            with engine.connect() as c:
                row=c.execute(select(h.jobs).where(h.jobs.c.generation==point)).mappings().one()
                assert row['state']!='ABORTED',row
                if row['state']=='DONE':return
        pytest.fail('Root did not finish source-profile hierarchy')
    old=unit(engine,lambda c,s:h.begin(c,s,source,[]));complete(old)
    with factory() as s:
        wave=main.Wave(source_id=source,name='growing hierarchy cohort',status='RESTORING',planner_mode='DYNAMIC',
            max_bytes=100,restore_days=3,restore_tier='BULK')
        s.add(wave);s.commit();wave_id=wave.id
    settle(engine)
    new=unit(engine,lambda c,s:h.begin(c,s,source,[wave_id]));complete(new)
    for _ in range(200):
        clock[0]+=timedelta(seconds=1);rm.consume(engine,batch_size=32)
        with engine.connect() as c:
            if (not c.execute(select(h.jobs).where(h.jobs.c.generation==old)).first()
                    and not c.execute(select(gc.retired).where(gc.retired.c.generation==old)).first()):break
    else:pytest.fail('Root did not retire superseded hierarchy after cohort changed')
    assert unit(engine,lambda c,s:h.result(c,s,new))['profile']['effective_mbps']==25
    with factory() as s:assert s.get(main.Wave,wave_id).status=='RESTORING'
    with engine.connect() as c:assert rm.state(c)['consecutive_failures']==0


@pytest.mark.parametrize('field,bad',[
    ('source_id',True),('source_id',2),('protocol',True),('protocol',99),('source_version',True),
    ('source_version',-1),('root_generation','f'*32),('sampled_at',None),('sampled_at','x'*65),
    ('state','BUILDING'),('fingerprint','bad'),('source_generation','e'*32),('extra',{}),
    ('source-ref-owner',True),('source-ref-owner',2),('nested-successor',{}),
])
def test_protocol3_manifest_strictly_binds_owner_reference_and_substitute(field,bad):
    base=dict(protocol=1,root_generation='a'*32,source_version=1,sampled_at=AT.isoformat(),state='DONE',fingerprint='a'*64)
    point=dict(contract=retention.contract(),scope='SOURCE_PROFILE',source_id=1,valid=True,
        hierarchy=dict(base,source_id=1,source_generation='d'*32),lane=dict(base),capacity=dict(base,protocol=2),
        source_generation='d'*32,source=dict(base,source_id=1))
    manifest=dict(point,successor=deepcopy(point))
    row=dict(generation='b'*32,replacement='c'*32,protocol=3,root_generation='a'*32,
        state='WORKING',table_index=0,failures=0,manifest_json=json.dumps(manifest))
    current=dict(tenant_id='source',generation='a'*32,version=1)
    assert gc._record(row,current)==manifest
    if field=='nested-successor':manifest['successor']['successor']=bad
    elif field=='source-ref-owner':manifest['successor']['source']['source_id']=bad
    else:manifest['successor']['hierarchy'][field]=bad
    row['manifest_json']=json.dumps(manifest)
    with pytest.raises((ValueError,TypeError,rm.ProjectionUnavailable)):gc._record(row,current)
