"""Exact live candidate predicates, sparse replacement and explicit paid replay."""
import json
import time
from datetime import timedelta

import pytest
from sqlalchemy import event,select,update

from app import console_read_models as rm,console_flight_live_inputs as live
from test_console_flight_lane_builds import coherent_model,unit
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_pipeline_statistics import pipeline_postgres
from test_console_read_models_integration import fixture
from test_console_read_models import settle
from test_console_flight_lane_inputs import AT


@pytest.fixture
def model(coherent_model):
    with coherent_model.begin() as c:
        live.install(c)
        c.execute(rm.ledger.delete().where(rm.ledger.c.entity_type=='objects'))
    return coherent_model


def packet(source=1,rate=10.,progress=AT,state='TRANSFERRING',**extra):
    return dict(s=source,t=state,v=rate,detail_version=1,
        **({'last_progress_at':progress.isoformat()} if progress is not None else {}),**extra)


def put(engine,values):
    def apply(c,s):
        changes={('objects',identity):value for identity,value in values.items()}
        for (kind,identity),value in changes.items():
            if value is None:c.execute(rm.ledger.delete().where(rm.ledger.c.tenant_id==s['tenant_id'],rm.ledger.c.entity_type==kind,rm.ledger.c.entity_id==identity))
            else:rm._upsert(c,rm.ledger,dict(tenant_id=s['tenant_id'],entity_type=kind,entity_id=identity,payload_json=rm.dumps(value)),
                ('tenant_id','entity_type','entity_id'),('payload_json',))
        live.sync(c,s,changes)
        c.execute(update(rm.control).values(version=s['version']+1))
    unit(engine,apply)


def prepare(engine):unit(engine,lambda c,s:live.prepare(c,s))


def finish(engine,limit=8):
    for _ in range(1000):
        used,done=unit(engine,lambda c,s:live.advance(c,s,limit))
        assert 1<=used<=limit
        if done:return
    pytest.fail('Live replay did not reach bounded EOF')


def page(engine,source=1,at=AT,after=None,limit=8):
    return unit(engine,lambda c,s:live.page(c,s,source,at=at,after=after,limit=limit))


def test_unprepared_reads_and_apply_never_certify_or_enqueue_replay(model):
    put(model,{1:packet()})
    with model.connect() as c:
        assert not c.execute(select(live.rows)).first() and not c.execute(select(live.replays)).first()
        before=list(c.execute(select(rm.facts.panel_jobs)))
    with pytest.raises(rm.ProjectionUnavailable):page(model)
    with model.connect() as c:assert list(c.execute(select(rm.facts.panel_jobs)))==before


@pytest.mark.parametrize('limit',[1,8])
def test_sparse_replay_obeys_exact_cutoff_source_and_nonzero_signed_rates(model,limit):
    put(model,{1:packet(progress=AT-timedelta(seconds=120)),2:packet(progress=AT-timedelta(seconds=120,microseconds=1)),
        3:packet(progress=AT+timedelta(seconds=1)),4:packet(source=2),5:packet(rate=None),6:packet(rate=0),
        7:packet(rate=-3),8:packet(progress=None),9:packet(state='TRANSFERRED'),
        10:packet(c=False,w=None),11:packet(c=True,w=1234)})
    prepare(model);finish(model,limit)
    items=[];after=None
    while True:
        result=page(model,after=after,limit=limit);items+=result['items'];after=result['next']
        if after is None:break
    assert {r['id'] for r in items}=={1,3,7,10,11}
    assert sum(r['mbps'] for r in items)==37.
    with model.connect() as c:
        stored=list(c.execute(select(live.rows)).mappings())
        assert len(stored)==7 and all(r['classification']=='VALID' for r in stored)
        assert 'payload_json' not in live.rows.c and 'object_key' not in live.rows.c
    assert [r['id'] for r in page(model,source=2)['items']]==[4]


def test_replay_resumes_with_changes_below_cursor_moves_and_hole_backfills(model):
    put(model,{i:packet(rate=float(i)) for i in range(2,43,2)})
    prepare(model)
    assert unit(model,lambda c,s:live.advance(c,s,8))==(8,False)
    with model.connect() as c:assert c.scalar(select(live.replays.c.cursor_id))==16
    put(model,{2:None,4:packet(source=2,rate=99),5:packet(rate=5),40:packet(state='RESTORED'),100:packet(rate=100)})
    finish(model,1)
    ids=[];after=None
    while True:
        r=page(model,after=after);ids += [v['id'] for v in r['items']];after=r['next']
        if after is None:break
    assert set(ids)==(set(range(2,43,2))-{2,4,40})|{5,100}
    assert [v['id'] for v in page(model,source=2)['items']]==[4]


@pytest.mark.parametrize('damage',[dict(detail_version=99),dict(v=True),dict(v=float('inf')),dict(last_progress_at='bad')])
def test_invalid_source_is_quarantined_without_hiding_other_sources(model,damage):
    bad=packet();bad.update(damage)
    # Inf cannot enter Root's canonical JSON; use a legacy raw packet to
    # exercise quarantine rather than weakening the canonical serializer.
    if damage.get('v')==float('inf'):
        with model.begin() as c:c.execute(rm.ledger.insert().values(tenant_id='coherent',entity_type='objects',entity_id=1,payload_json=json.dumps(bad)))
        put(model,{2:packet(source=2)})
    else:put(model,{1:bad,2:packet(source=2)})
    prepare(model);finish(model)
    with pytest.raises(rm.ProjectionUnavailable):page(model,source=1)
    assert [r['id'] for r in page(model,source=2)['items']]==[2]
    status=unit(model,lambda c,s:live.diagnostics(c,s))
    assert status['state']=='APPLIED' and status['invalid'][0]['entity_id']==1 and not status['frozen_basis']


@pytest.mark.parametrize('future',[dict(protocol=99),dict(classification='FUTURE')])
def test_unknown_owner_blocks_all_sources_and_future_rows_are_not_overwritten(model,future):
    put(model,{1:packet(source=None),2:packet(source=2)})
    prepare(model);finish(model)
    with pytest.raises(rm.ProjectionUnavailable):page(model,source=2)
    put(model,{1:None})
    with model.begin() as c:c.execute(update(live.rows).where(live.rows.c.entity_id==2).values(**future))
    put(model,{2:packet(source=2,rate=999)})
    with model.connect() as c:
        r=c.execute(select(live.rows)).mappings().one()
        assert all(r[k]==v for k,v in future.items()) and r['mbps']==10
    with pytest.raises(rm.ProjectionUnavailable):page(model,source=2)


def test_empty_index_requires_eof_and_expiration_does_not_rewrite_rows(model):
    prepare(model)
    with pytest.raises(rm.ProjectionUnavailable):page(model)
    finish(model);assert page(model)['items']==[]
    put(model,{1:packet()})
    assert page(model)['items'] and not page(model,at=AT+timedelta(seconds=121))['items']
    with model.connect() as c:assert c.execute(select(live.rows)).first()


def test_future_controls_and_repeated_preparation_preserve_cursor_and_rows(model):
    put(model,{i:packet() for i in range(1,20)})
    prepare(model);unit(model,lambda c,s:live.advance(c,s,8))
    with model.connect() as c:before=list(c.execute(select(live.replays)))
    prepare(model)
    with model.begin() as c:
        assert list(c.execute(select(live.replays)))==before
        c.execute(update(live.replays).values(protocol=99))
        before=list(c.execute(select(live.rows)))
    put(model,{1:None,20:packet()})
    with pytest.raises(rm.ProjectionUnavailable):prepare(model)
    with model.connect() as c:assert list(c.execute(select(live.rows)))==before


def test_late_deadline_rolls_back_replay_cursor_and_rows_even_if_caught(model,monkeypatch):
    put(model,{1:packet()});prepare(model)
    original=live.sync
    def late(c,*args):
        original(c,*args);c.info['console_projection_budget']=(c.get_transaction(),time.monotonic()-1)
    monkeypatch.setattr(live,'sync',late)
    def caught(c,s):
        with pytest.raises(rm.ProjectionUnavailable):live.advance(c,s,8)
        c.execute(update(rm.control).values(version=s['version']+1))
    unit(model,caught)
    with model.connect() as c:
        assert c.scalar(select(live.replays.c.cursor_id))==0 and not c.execute(select(live.rows)).first()


def test_late_preparation_cannot_leave_an_intent_when_outer_caller_catches(model,monkeypatch):
    original=rm._upsert
    def late(c,table,*args,**kwargs):
        result=original(c,table,*args,**kwargs)
        if table is rm.facts.panel_jobs:c.info['console_projection_budget']=(c.get_transaction(),time.monotonic()-1)
        return result
    monkeypatch.setattr(rm,'_upsert',late)
    def caught(c,s):
        with pytest.raises(rm.ProjectionUnavailable):live.prepare(c,s)
        c.execute(update(rm.control).values(version=s['version']+1))
    unit(model,caught)
    with model.connect() as c:
        assert not c.execute(select(live.replays)).first()
        assert not c.execute(select(rm.facts.panel_jobs).where(rm.facts.panel_jobs.c.family==live.FAMILY)).first()


def test_nonempty_namespace_is_never_certified_fresh_and_oversized_replay_is_quarantined(model):
    put(model,{1:packet(irrelevant_private_text='x'*(live.MAX_PACKET+1))})
    with pytest.raises(ValueError):unit(model,lambda c,s:live.prepare(c,s,fresh=True))
    prepare(model);finish(model)
    with pytest.raises(rm.ProjectionUnavailable):page(model)
    status=unit(model,lambda c,s:live.diagnostics(c,s))
    assert status['invalid'][0]['entity_id']==1 and 'irrelevant_private_text' not in json.dumps(status,default=str)


@pytest.mark.parametrize('raw',['null','false','[]','123','"unknown"'])
def test_present_nonobject_json_is_not_mistaken_for_a_deleted_identity(model,raw):
    with model.begin() as c:
        c.execute(rm.ledger.insert().values(tenant_id='coherent',entity_type='objects',entity_id=1,payload_json=raw))
    prepare(model);finish(model)
    with pytest.raises(rm.ProjectionUnavailable):page(model)
    with model.connect() as c:
        r=c.execute(select(live.rows)).mappings().one()
        assert r['entity_id']==1 and r['classification']=='INVALID' and r['source_id'] is None


def test_provider_and_diagnostics_are_select_only_and_do_not_read_ledger_or_domain(model):
    put(model,{1:packet(),2:packet(rate=-1)});prepare(model);finish(model)
    def read(c,s):
        if c.dialect.name=='postgresql':c.exec_driver_sql('SET TRANSACTION READ ONLY')
        def guard(_c,_cursor,sql,*_args):
            sql=' '.join(sql.lower().split())
            assert sql.startswith('select ') and all(t not in sql for t in ('count(', 'sum(', 'group by'))
            assert all('from '+t+' ' not in sql for t in ('objects','console_read_contributions','transfer_queue_items'))
        event.listen(c,'before_cursor_execute',guard)
        try:
            assert len(live.page(c,s,1,at=AT)['items'])==2
            assert live.diagnostics(c,s)['state']=='APPLIED'
        finally:event.remove(c,'before_cursor_execute',guard)
    unit(model,read)


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_real_root_updates_live_index_and_explicit_replay_without_restarting_bootstrap(request,backend):
    from app import main
    engine,factory,_project,source=request.getfixturevalue(backend)
    with factory() as s:
        obj=main.ObjectRecord(source_id=source,object_key='private-live',size_bytes=10,state='TRANSFERRING',
            transfer_rate_mbps=12.5,transfer_progress_at=AT,is_current_revision=False)
        s.add(obj);s.commit();identity=obj.id
    settle(engine)
    assert page(engine,source=source)['items'][0]['mbps']==12.5
    with engine.begin() as c:
        # Existing installations receive empty schema, not automatic replay.
        c.execute(live.rows.delete());c.execute(live.replays.delete())
        before=list(c.execute(select(rm.bootstrap)))
    live.request_preparation(engine)
    for _ in range(100):
        rm.consume(engine,batch_size=1)
        with engine.connect() as c:
            if not c.execute(select(rm.facts.panel_jobs).where(rm.facts.panel_jobs.c.family==live.FAMILY)).first():break
    else:pytest.fail('Root did not finish its existing-lane live replay')
    with engine.connect() as c:
        assert list(c.execute(select(rm.bootstrap)))==before
        assert rm.state(c)['baseline_complete'] and rm.state(c)['state']=='SHADOW'
    with factory() as s:
        s.get(main.ObjectRecord,identity).state='TRANSFERRED';s.commit()
    settle(engine)
    assert page(engine,source=source)['items']==[]
