"""Opening-prefix equivalence under COW, bounded seeks and existing Root gates."""
import json
import random
import time
from datetime import timedelta

import pytest
from sqlalchemy import select,update,event

from app import console_read_models as rm,console_flight_capacity_builds as builds
from app import console_flight_capacity_prefix as prefix
from test_console_flight_capacity_builds import model,replace,finish
from test_console_flight_capacity_inputs import sample,owner
from test_console_flight_lane_builds import coherent_model,unit,complete
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_pipeline_statistics import pipeline_postgres
from test_console_read_models_integration import fixture
from test_console_read_models import settle
from test_console_flight_lane_inputs import AT

inputs=builds.inputs


def start(engine,scope='RUNTIME'):
    return unit(engine,lambda c,s:builds.begin(c,s,[2,3],scope=scope,
        project_id=None if scope=='RUNTIME' else 7,configured_mbps=0))


def seed(engine,scope,count,*,sources=(1,)):
    kind=inputs.RUNTIME if scope=='RUNTIME' else inputs.SOURCE
    with engine.connect() as c:ids=list(c.scalars(select(inputs.observations.c.entity_id).where(inputs.observations.c.entity_type==kind)))
    replace(engine,{(kind,i):None for i in ids})
    for offset in range(0,count,1000):
        replace(engine,{(kind,i):sample(i,float(i),None if scope=='RUNTIME' else sources[(i-1)%len(sources)],at=i//3)
            for i in range(offset+1,min(count,offset+1000)+1)})


def oracle(engine,scope):
    kind=inputs.RUNTIME if scope=='RUNTIME' else inputs.SOURCE
    with engine.connect() as c:
        members=set(c.scalars(select(inputs.owners.c.source_id).where(inputs.owners.c.project_id==7)))
        values=[dict(id=r.entity_id,source_id=r.source_id,observed_at=builds.lane.timestamp(r.observed_at).isoformat(),mbps=r.mbps)
            for r in c.execute(select(inputs.observations).where(inputs.observations.c.entity_type==kind,
                inputs.observations.c.classification=='POSITIVE')) if scope=='RUNTIME' or r.source_id in members]
    return sorted(values,key=builds.sampling._key,reverse=True)[:360]


def assert_result(engine,point,expected,limit=8):
    answer,phases=finish(engine,point,limit)
    state=unit(engine,lambda c,s:builds._get(c,s,point))
    assert state['protocol']==2 and state['selection']['selected']==expected
    assert 'CAPTURE' not in phases
    assert answer['profile']==(dict(samples=len(expected),p25_mbps=builds.sampling.percentile_25([v['mbps'] for v in expected]),
        effective_mbps=builds.sampling.percentile_25([v['mbps'] for v in expected]),scope=state['scope'],
        basis=state['scope']+'_LANE_MEASUREMENTS') if expected else None)
    return state,phases


@pytest.mark.parametrize('scope',['RUNTIME','PROJECT'])
@pytest.mark.parametrize('count',[0,1,8,360,361,5000])
def test_only_opening_prefix_is_copied_independent_of_total_history(model,scope,count):
    seed(model,scope,count)
    expected=oracle(model,scope);point=start(model,scope)
    state,_=assert_result(model,point,expected)
    assert state['control']['rows']<=min(count,360)+(2 if scope=='PROJECT' else 0)
    assert state['control']['prefix_work']<=max(1,min(count,360))+2
    with model.connect() as c:
        identities=list(c.scalars(select(builds.copies.c.entity_id).where(builds.copies.c.generation==point,
            builds.copies.c.entity_type==(inputs.RUNTIME if scope=='RUNTIME' else inputs.SOURCE))))
        assert set(identities)=={p['id'] for p in expected}


@pytest.mark.parametrize('scope',['RUNTIME','PROJECT'])
@pytest.mark.parametrize('limit',[1,8])
def test_shadowed_newer_live_rows_cannot_jump_over_unseen_opening_samples(model,scope,limit):
    seed(model,scope,24);expected=oracle(model,scope);point=start(model,scope)
    kind=inputs.RUNTIME if scope=='RUNTIME' else inputs.SOURCE
    replace(model,{(kind,i):sample(i,9999,None if scope=='RUNTIME' else 1,at=1000+i) for i in range(1,9)})
    state,_=assert_result(model,point,expected,limit)
    assert state['control']['rows']<=26


@pytest.mark.parametrize('scope',['RUNTIME','PROJECT'])
def test_cow_preserves_membership_moves_time_moves_deletes_backfills_and_future_ids(model,scope):
    seed(model,scope,800,sources=(1,2,3));expected=oracle(model,scope);point=start(model,scope)
    for _ in range(5):unit(model,lambda c,s:builds.advance(c,s,8))
    rng=random.Random(941);kind=inputs.RUNTIME if scope=='RUNTIME' else inputs.SOURCE
    replace(model,{('sources',1):owner(1,8),('sources',3):owner(3,7)})
    for turn in range(35):
        changes={}
        for _ in range(5):
            identity=rng.randrange(1,900)
            changes[kind,identity]=None if turn%3==0 else sample(identity,5000+identity,
                None if scope=='RUNTIME' else rng.choice((1,2,3)),at=rng.randrange(-1000,2000))
        replace(model,changes)
        unit(model,lambda c,s:builds.advance(c,s,8))
    assert_result(model,point,expected)


@pytest.mark.parametrize('scope',['RUNTIME','PROJECT'])
def test_equal_timestamp_boundary_uses_larger_id_not_an_implicit_database_order(model,scope):
    seed(model,scope,361);kind=inputs.RUNTIME if scope=='RUNTIME' else inputs.SOURCE
    replace(model,{(kind,i):sample(i,i,None if scope=='RUNTIME' else 1,at=0) for i in range(1,362)})
    expected=oracle(model,scope);point=start(model,scope)
    state,_=assert_result(model,point,expected,1)
    assert [v['id'] for v in state['selection']['selected']]==list(range(361,1,-1))


@pytest.mark.parametrize('damage',['invalid','classification','owner'])
def test_unknown_opening_inputs_fail_before_enrollment_without_fallback(model,damage):
    with model.begin() as c:
        if damage=='owner':c.execute(update(inputs.owners).where(inputs.owners.c.source_id==9).values(valid=False))
        else:c.execute(update(inputs.observations).where(inputs.observations.c.entity_type==inputs.SOURCE,
            inputs.observations.c.entity_id==9).values(classification='INVALID' if damage=='invalid' else 'FUTURE'))
        before=list(c.execute(select(builds.lane.jobs)))
    with pytest.raises(rm.ProjectionUnavailable):start(model,'PROJECT')
    with model.connect() as c:
        assert list(c.execute(select(builds.lane.jobs)))==before
        assert not c.execute(select(builds.jobs)).first()


def test_bounded_work_quota_aborts_after_rollback_instead_of_spinning_on_inserted_rows(model,monkeypatch):
    seed(model,'RUNTIME',8);point=start(model)
    replace(model,{(inputs.RUNTIME,i):sample(i,999,at=i) for i in range(1000,1016)})
    monkeypatch.setattr(prefix,'MAX_WORK',1)
    assert unit(model,lambda c,s:builds.advance(c,s,8))==(1,False)
    with model.connect() as c:
        row=c.execute(select(builds.jobs)).mappings().one()
        assert row['state']=='ABORTED' and row['error_code']=='CapacityQuotaExceeded'
        assert json.loads(row['control_json'])['prefix_work']==0
        assert not c.execute(select(builds.copies)).first()
    with pytest.raises(rm.ProjectionUnavailable):unit(model,lambda c,s:builds.result(c,s,point))


def test_late_deadline_rolls_back_prefix_rows_cursor_and_read_work_even_if_caught(model,monkeypatch):
    seed(model,'RUNTIME',24);start(model)
    with model.connect() as c:before=list(c.execute(select(builds.jobs)))
    original=builds._store
    def late(c,*args):
        original(c,*args)
        c.info['console_projection_budget']=(c.get_transaction(),time.monotonic()-1)
    monkeypatch.setattr(builds,'_store',late)
    def caught(c,s):
        with pytest.raises(rm.ProjectionUnavailable):builds.advance(c,s,8)
        c.execute(update(rm.control).values(version=s['version']+1))
    unit(model,caught)
    with model.connect() as c:
        assert list(c.execute(select(builds.jobs)))==before
        assert not c.execute(select(builds.copies)).first()


def test_merging_two_short_streams_pays_for_every_chosen_entity(model):
    seed(model,'RUNTIME',11);expected=oracle(model,'RUNTIME');point=start(model)
    replace(model,{(inputs.RUNTIME,i):None for i in range(1,7)})
    assert unit(model,lambda c,s:builds.advance(c,s,8))==(8,False)
    state=unit(model,lambda c,s:builds._get(c,s,point))
    assert state['control']['prefix_count']==state['control']['prefix_work']==8
    assert_result(model,point,expected)


@pytest.mark.parametrize('damage',[
    dict(prefix_count=1),dict(prefix_count=True),dict(prefix_after=[AT.isoformat(),1]),
    dict(prefix_source=1),dict(prefix_member_after=1),dict(prefix_work=-1),
    dict(prefix_after=['bad',1],prefix_work=1),dict(prefix_count=360,rows=360,prefix_work=360),
])
def test_damaged_prefix_checkpoint_is_preserved_not_restarted_or_published(model,damage):
    point=start(model)
    with model.begin() as c:
        cur=json.loads(c.scalar(select(builds.jobs.c.control_json)));cur.update(damage)
        c.execute(update(builds.jobs).values(control_json=json.dumps(cur)))
        before=list(c.execute(select(builds.jobs)))
    with pytest.raises(rm.ProjectionUnavailable):unit(model,lambda c,s:builds.advance(c,s,8))
    with pytest.raises(rm.ProjectionUnavailable):unit(model,lambda c,s:builds.result(c,s,point))
    with model.connect() as c:assert list(c.execute(select(builds.jobs)))==before


def test_protocol2_point_retirement_preserves_its_complete_successor(model,monkeypatch):
    from test_console_flight_retention import prepare,collect
    from app import console_flight_retention as gc
    prepare(model);clock=[rm.now()];monkeypatch.setattr(rm,'now',lambda:clock[0])
    seed(model,'RUNTIME',361);old=start(model);assert_result(model,old,oracle(model,'RUNTIME'));complete(model,limit=8)
    new=start(model);expected,_=finish(model,new,8);complete(model,limit=8)
    due=unit(model,lambda c,s:gc.retire(c,s,old,replacement=new));clock[0]=due+timedelta(seconds=1)
    collect(model,old)
    assert unit(model,lambda c,s:builds.result(c,s,new))==expected


def test_legacy_point_can_retire_into_an_equivalent_prefix_result(model,monkeypatch):
    from test_console_flight_capacity_builds import start as legacy_start
    from test_console_flight_retention import prepare,collect
    from app import console_flight_retention as gc
    prepare(model);clock=[rm.now()];monkeypatch.setattr(rm,'now',lambda:clock[0])
    seed(model,'RUNTIME',361)
    old=legacy_start(model,'RUNTIME');expected,_=finish(model,old,8);complete(model,limit=8)
    new=start(model);current,_=finish(model,new,8);complete(model,limit=8)
    assert current['profile']==expected['profile']
    due=unit(model,lambda c,s:gc.retire(c,s,old,replacement=new));clock[0]=due+timedelta(seconds=1)
    collect(model,old)
    assert unit(model,lambda c,s:builds.result(c,s,new))==current


def test_capture_queries_are_bounded_and_never_read_original_or_full_ledger_history(model):
    seed(model,'PROJECT',5000);expected=oracle(model,'PROJECT');point=start(model,'PROJECT');statements=[]
    def guard(_c,_cursor,sql,*_args):
        normalized=' '.join(sql.lower().split());statements.append(normalized)
        if not normalized.startswith('select'):return
        # SQLAlchemy's SQLite LIMIT renderer adds a constant OFFSET 0 even
        # without an offset clause. Never permit an advancing history offset.
        if ' offset ' in normalized:
            assert _c.dialect.name=='sqlite' and normalized.endswith(' offset ?') and _args[0][-1]==0
        assert 'not exists' not in normalized
        assert not any('from '+table+' ' in normalized or 'join '+table+' ' in normalized for table in (
            'objects','sources','waves','runtime_lane_measurements','transfer_lane_measurements','console_read_contributions'))
        assert not any(token in normalized for token in ('count(', 'sum(', 'group by'))
    event.listen(model,'before_cursor_execute',guard)
    try:assert_result(model,point,expected)
    finally:event.remove(model,'before_cursor_execute',guard)
    assert any('from console_flight_capacity_observations' in sql for sql in statements)


def test_exact_temporal_and_membership_queries_seek_eight_rows_without_history_filters(pricing_postgres,record_testsuite_property):
    from sqlalchemy import text
    engine=pricing_postgres
    with engine.begin() as c:
        inputs.install(c);builds.install(c)
        c.execute(text('''INSERT INTO console_flight_capacity_observations
            (tenant_id,entity_type,entity_id,protocol,classification,source_id,observed_at,mbps)
            SELECT 'seek',kind,n,1,'POSITIVE',CASE WHEN kind='runtime_lane_measurements' THEN NULL ELSE CASE WHEN n%2=0 THEN 1 ELSE 3 END END,
                :at + n * interval '1 second',n
            FROM generate_series(1,20000)n CROSS JOIN (VALUES ('runtime_lane_measurements'),('transfer_lane_measurements')) k(kind)'''),dict(at=AT))
        c.execute(text('''INSERT INTO console_flight_capacity_copies
            (tenant_id,generation,entity_type,entity_id,protocol,present,source_id,observed_at,mbps)
            SELECT tenant_id,:point,entity_type,entity_id,1,true,source_id,observed_at,mbps
            FROM console_flight_capacity_observations'''),dict(point='b'*32))
        c.execute(text('''INSERT INTO console_flight_capacity_owners (tenant_id,source_id,protocol,valid,project_id)
            SELECT 'seek',n,1,true,7 FROM generate_series(1,20000)n'''))
        c.execute(text('''INSERT INTO console_flight_capacity_copies
            (tenant_id,generation,entity_type,entity_id,protocol,present,project_id)
            SELECT tenant_id,:point,'sources',source_id,1,true,project_id FROM console_flight_capacity_owners'''),dict(point='b'*32))
        for t in (inputs.observations,inputs.owners,builds.copies):c.exec_driver_sql('ANALYZE '+t.name)
        current=dict(tenant_id='seek');properties=[]
        for copied in (False,True):
            for stream in (0,1):
                job=dict(generation='b'*32,control=dict(prefix_source=stream,prefix_after=[(AT+timedelta(seconds=19000)).isoformat(),19000]))
                properties.append((f'temporal_{copied}_{stream}',prefix._query(current,job,copied=copied,limit=8)))
            job=dict(generation='b'*32,project_id=7,control=dict(after=19000,frontiers={'sources':20000}))
            properties.append((f'owners_{copied}',prefix._owners_query(current,job,copied=copied,limit=8)))
        for kind in (inputs.RUNTIME,inputs.SOURCE):properties.append(('guard_'+kind,prefix._unknown_query(current,kind)))
        for name,query in properties:
            sql=str(query.compile(dialect=c.dialect,compile_kwargs=dict(literal_binds=True)))
            assert all(token not in sql.lower() for token in ('not exists','offset','payload_json'))
            plan=c.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+sql).scalar_one()[0]['Plan']
            def nodes(item):
                yield item
                for child in item.get('Plans',[]):yield from nodes(child)
            assert plan['Actual Rows']==(0 if name.startswith('guard_') else 8),plan
            assert all(n['Node Type'] not in ('Sort','Seq Scan') and not n.get('Rows Removed by Filter',0) for n in nodes(plan)),plan
            assert any('Index' in n['Node Type'] for n in nodes(plan)),plan
            blocks=plan.get('Shared Hit Blocks',0)+plan.get('Shared Read Blocks',0)
            assert blocks<=16,plan
            record_testsuite_property('capacity_prefix_'+name+'_blocks',blocks)
