"""Transactional throughput evidence, bounded PostgreSQL copy and fairness."""
import json
import time
from types import SimpleNamespace

import pytest
from sqlalchemy import event, select

from app import console_inventory_generations as inv, console_executive_readiness as ready
from app import console_read_scope as scope
from test_console_read_models_postgres import postgres
from test_executive_readiness_protocol import checkpoint
from test_executive_round_robin import rotation_db, seed, take
from test_cost_pricing_reads_postgres import pricing_postgres
from test_executive_project_readiness import mixed
from test_executive_summary_view import summary_service
from test_maintenance_http import http_runtime


def turn_row(c,current,source):
    return c.execute(select(scope.cursors).where(*ready._key(current,source['id'],ready.TURN))).mappings().one()


def test_metrics_separate_committed_objects_wait_work_and_real_restarts(checkpoint,monkeypatch):
    from datetime import datetime, timedelta, timezone
    db,current,source=checkpoint
    clock=[datetime(2026,12,9,tzinfo=timezone.utc)]
    ticks=[10.]
    monkeypatch.setattr(ready,'_clock',lambda:clock[0].isoformat())
    monkeypatch.setattr(ready.time,'monotonic',lambda:ticks[0])
    with db.begin() as c:
        started=ready._turn(c,current,source,'ENUMERATION')
        ticks[0]+=2;clock[0]+=timedelta(seconds=2)
        ready._finish_turn(c,current,source,started,100,200)
    # New DB connection/process keeps prior telemetry, no false restart.
    clock[0]+=timedelta(seconds=20);ticks[0]+=20
    with db.begin() as c:
        started=ready._turn(c,current,source,'ENUMERATION')
        ticks[0]+=1;clock[0]+=timedelta(seconds=1)
        ready._finish_turn(c,current,source,started,50,300)
        metrics=ready.performance(current,turn_row(c,current,source),inv.completion(source))
        phase=metrics['phases']['ENUMERATION']
        assert phase['objects']==150 and phase['objects_per_second']==50
        assert phase['work_seconds']==3 and phase['wait_seconds']==20 and phase['turns']==2
        assert phase['last_batch_limit']==300
        assert metrics['preparation_restarts']==0 and metrics['last_finished_at']==clock[0].isoformat()
    with pytest.raises(RuntimeError),db.begin() as c:
        started=ready._turn(c,current,source,'ENUMERATION')
        ready._finish_turn(c,current,source,started,500,1000)
        raise RuntimeError('checkpoint rollback')
    with db.begin() as c:
        assert ready.performance(current,turn_row(c,current,source),inv.completion(source))['phases']==metrics['phases']
        new_source=dict(source,discovery_generation=2)
        started=ready._turn(c,current,new_source,'ENUMERATION')
        ready._finish_turn(c,current,new_source,started,1,200)
        updated=ready.performance(current,turn_row(c,current,source),inv.completion(new_source))
        assert updated['preparation_restarts']==1
        assert updated['phases']['ENUMERATION']['objects']==1
        assert not ready.performance(current,turn_row(c,current,source),inv.completion(source))['phases']


def test_changing_quantum_preserves_equal_source_admission(rotation_db):
    db,current=rotation_db
    with db.begin() as c:
        for identity in (1,2,3):seed(c,current,identity,count=20)
    assert [take(db,current,limit=size) for size in (1,2,3,4,2,4)]==[1,2,3,1,2,3]
    with db.connect() as c:
        for identity in (1,2,3):
            row=c.execute(select(scope.cursors).where(*ready._key(current,identity,ready.TURN))).mappings().one()
            source=ready._source(c,identity)
            assert ready.performance(current,row,inv.completion(source))['phases']['ENUMERATION']['turns']==2


@pytest.mark.parametrize('batch_size',[1,40])
def test_slow_input_flush_cannot_starve_a_covered_small_source_publication(mixed,monkeypatch,batch_size):
    from app import console_read_models as rm, executive_summary_automation as automatic
    from app import console_executive_publication as bulk
    db,_client=mixed
    original=ready.advance_inventory
    monkeypatch.setattr(ready,'advance_inventory',lambda *_a,**_kw:dict(processed=0,touched=set()))
    assert automatic.prepare(db)
    for _ in range(20):
        rm.consume(db,batch_size=40)
        with db.connect() as c:
            current=rm.state(c)
            source=ready._source(c,17)
            if ready.covered(c,current,source):break
    else:pytest.fail('Small source never finished enumeration')
    monkeypatch.setattr(ready,'advance_inventory',original)
    clock=[time.monotonic()]
    monkeypatch.setattr(rm,'time',SimpleNamespace(monotonic=lambda:clock[0]))
    # This fairness proof simulates the expensive flush. Both Root and its
    # derived-copy deadline must use that same clock, not a frozen Root clock
    # compared with advancing host time. Real deadline/rollback tests are in
    # test_executive_publication_budget.py and retain their original budgets.
    monkeypatch.setattr(bulk,'_clock',lambda:clock[0])
    flush=rm._flush
    def slow_flush(*args):
        flush(*args);clock[0]+=1  # Every input flush exhausts the soft deadline.
    monkeypatch.setattr(rm,'_flush',slow_flush)
    for _ in range(8):
        result=rm.consume(db,batch_size=batch_size,budget_seconds=.5)
        if result.get('preparation_lane')=='PUBLICATION':
            # Derived copy has its existing explicit page/physical-row budget;
            # it must not consume a larger packet of domain inputs instead.
            assert result['processed']==0
            assert 0<result['publication_pages']<=bulk.MAX_PAGES
            assert 0<=result['publication_copied_objects']<=result['inventory_processed']
            assert result['inventory_processed']<=result['publication_row_limit'] \
                <=min(bulk.MAX_ROWS,bulk.MAX_PAGES*batch_size)
        else:
            assert result['processed']+result.get('inventory_processed',0)<=batch_size
        with db.connect() as c:
            head=c.execute(select(inv.heads).where(inv.heads.c.source_id==17)).mappings().one()
            if head['active_generation']:
                assert not rm.state(c)['baseline_complete']
                assert inv.published(c,current['tenant_id'],17)['totals']['objects']==2
                break
    else:
        with db.connect() as c:
            pytest.fail(str(dict(message='Publication was starved behind slow input flushes',
                history_ready=rm.transfer_evidence.ready(c,rm.state(c)),
                pending=ready.pending(c,rm.state(c),17),head=dict(head),
                changes=[dict(r) for r in c.execute(select(rm.changes).where(rm.changes.c.source_id==17).limit(10)).mappings()])))


def generation(tenant,name):
    return dict(tenant_id=tenant,generation=name,source_id=1,token='t',discovery_generation=1,
        completed_at='2026-12-09',state='BUILDING',cursor_id=0,
        summary_json=inv._json(dict(totals=dict(objects=0,bytes=0,confirmed_objects=0,confirmed_bytes=0),
                                  storage_classes={},copy_profile={})))


def test_native_copy_matches_exact_compensation_and_uses_constant_sql_per_page(postgres):
    db=postgres;tenant='batch-test'
    payloads={i:dict(s=1,b=i*17,k='STANDARD' if i%2 else 'DEEP_ARCHIVE',
        t='TRANSFERRED' if i%3 else 'DISCOVERED',i='revision-'+str(i)) for i in range(1,1001)}
    with db.begin() as c:
        inv.metadata.create_all(c)
        c.execute(inv.live.insert(),[dict(tenant_id=tenant,source_id=1,object_id=i,payload_json=inv._json(p)) for i,p in payloads.items()])
        for gen in ('native','reference'):
            row=generation(tenant,gen);c.execute(inv.generations.insert().values(**row))
            # A differential update ahead of the cursor: must compensate, not double count.
            inv._replace_members(c,tenant,{gen:row},{(gen,100):dict(payloads[100],b=9000,k='GLACIER',t='VERIFIED')})
    times={};sql=[];parameters=[]
    for gen in ('reference','native'):
        with db.begin() as c:
            row=c.execute(select(inv.generations).where(inv.generations.c.generation==gen)).mappings().one()
            started=time.perf_counter()
            if gen=='reference':
                inv._replace_members(c,tenant,{gen:row},{(gen,i):p for i,p in payloads.items()})
            else:
                def capture(_c,_cursor,statement,params,*_args):
                    sql.append(statement);parameters.append(params)
                event.listen(db,'before_cursor_execute',capture)
                try:assert inv._copy_page_postgres(c,tenant,1,gen,row,1000)==1000
                finally:event.remove(db,'before_cursor_execute',capture)
            times[gen]=time.perf_counter()-started
    with db.connect() as c:
        native=c.execute(select(inv.generations).where(inv.generations.c.generation=='native')).mappings().one()
        reference=c.execute(select(inv.generations).where(inv.generations.c.generation=='reference')).mappings().one()
        assert native['summary_json']==reference['summary_json']
        assert json.loads(native['summary_json'])['totals']['objects']==1000
        assert native['cursor_id']==1000
        assert dict(c.execute(select(inv.members.c.object_id,inv.members.c.payload_json).where(inv.members.c.generation=='native')).all())=={
            i:inv._json(p) for i,p in payloads.items()}
    assert len(sql)==2  # One copy + bounded aggregate; one summary/cursor update.
    assert 'LIMIT' in sql[0] and 'MATERIALIZED' in sql[0] and 'CROSS JOIN LATERAL' in sql[0]
    with db.connect() as c:
        plan=c.exec_driver_sql('EXPLAIN (FORMAT JSON) '+sql[0],parameters[0]).scalar_one()[0]['Plan']
    def nodes(node):
        yield node
        for child in node.get('Plans',[]):yield from nodes(child)
    lookups=[node for node in nodes(plan) if node.get('Relation Name')=='console_inventory_members' and node['Node Type']!='ModifyTable']
    assert lookups and all(node['Node Type']=='Index Scan' and 'object_id' in node['Index Cond'] for node in lookups)
    # No timing assertion: cache/host contention makes microbenchmarks variable.
    print('1000 objects: reference=%.4fs native=%.4fs gain=%.2fx' %
        (times['reference'],times['native'],times['reference']/times['native']))
    with pytest.raises(RuntimeError),db.begin() as c:
        c.execute(inv.live.update().where(inv.live.c.object_id==1).values(payload_json=inv._json(dict(payloads[1],b=99999))))
        inv._copy_page_postgres(c,tenant,1,'native',dict(native,cursor_id=0),100)
        raise RuntimeError('rollback page, summary, and checkpoint')
    with db.begin() as c:
        assert c.scalar(select(inv.generations.c.summary_json).where(inv.generations.c.generation=='native'))==native['summary_json']
        assert inv._copy_page_postgres(c,tenant,1,'native',native,1000)==0


def test_native_pages_stop_at_limit_and_resume_without_duplicate_members(postgres):
    tenant='bounded';row=generation(tenant,'candidate')
    with postgres.begin() as c:
        inv.metadata.create_all(c)
        c.execute(inv.generations.insert().values(**row))
        c.execute(inv.live.insert(),[dict(tenant_id=tenant,source_id=1,object_id=i,
            payload_json=inv._json(dict(s=1,b=10,k='STANDARD',t='VERIFIED',i=str(i)))) for i in range(1,18)])
    for expected,count in ((5,5),(10,5),(15,5),(17,2),(17,0)):
        with postgres.begin() as c:
            row=c.execute(select(inv.generations).where(inv.generations.c.generation=='candidate')).mappings().one()
            assert inv._copy_page_postgres(c,tenant,1,'candidate',row,5)==count
            result=c.execute(select(inv.generations)).mappings().one()
            assert result['cursor_id']==expected
            assert json.loads(result['summary_json'])['totals']==dict(objects=expected,bytes=expected*10,confirmed_objects=expected,confirmed_bytes=expected*10)
