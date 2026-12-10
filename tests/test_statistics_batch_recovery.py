"""Publication can recover a pressure-reduced packet without source inputs."""
import json
import time
from itertools import count

import pytest
from sqlalchemy import event,select

from app import console_read_worker as worker,console_inventory_generations as inv
from test_console_read_worker import resource_sample
from test_executive_publication_budget import model,unit
from test_executive_round_robin import rotation_db
from test_cost_pricing_reads_postgres import pricing_postgres


def publication(objects=16,pages=16,**extra):
    return dict(state='BUILDING',preparation_lane='PUBLICATION',processed=0,
        inventory_processed=objects,publication_copied_objects=objects,
        publication_pages=pages,**extra)


def collapsed(budget=None):
    ticks=count(0,6)
    adaptive=worker.AdaptiveBatch(budget or worker.Budget(),clock=lambda:next(ticks))
    for _ in range(12):adaptive.choose(resource_sample(io_wait_ratio=.2))
    assert adaptive.size==1
    return adaptive


def test_fast_committed_publication_recovers_without_any_source_input():
    adaptive=collapsed()
    sizes=[]
    for _ in range(32):
        sizes.append(adaptive.choose(resource_sample()))
        adaptive.observe(publication(objects=16*adaptive.size),.2,resource_sample())
        # Metadata interleaving must neither earn nor erase useful feedback.
        adaptive.observe(dict(preparation_lane='SHARED',processed=1),3.,resource_sample())
    assert sizes[:3]==[1,1,2]
    assert adaptive.size==200 and max(sizes)==200


@pytest.mark.parametrize('sample',[
    resource_sample(io_wait_ratio=.2),resource_sample(load_ratio=.7),
    resource_sample(own_used_bytes=900*1024**2),None,
])
def test_missing_headroom_or_telemetry_never_recovers(sample):
    adaptive=collapsed()
    for _ in range(32):
        adaptive.choose(sample)
        adaptive.observe(publication(),.1,sample)
    assert adaptive.size==1


@pytest.mark.parametrize('result,elapsed',[
    (publication(objects=0),.1),(publication(pages=0),.1),
    (publication(scan_only=True),.1),(publication(),1.9),
    (dict(preparation_lane='SHARED',processed=999),.1),
    (dict(state='PAUSED',processed=999),.1),
])
def test_empty_slow_or_uncommitted_work_never_earns_recovery(result,elapsed):
    adaptive=collapsed()
    for _ in range(16):adaptive.observe(result,elapsed,resource_sample())
    assert adaptive.size==1


def test_rollback_clears_credit_and_admin_ceiling_is_preserved():
    adaptive=collapsed(worker.Budget(batch_size=7,max_batch_size=7))
    adaptive.observe(publication(),.1,resource_sample())
    adaptive.reduce()  # Same failure/rollback feedback as the real worker.
    adaptive.observe(publication(),.1,resource_sample())
    assert adaptive.size==1
    for _ in range(32):
        adaptive.choose(resource_sample())
        adaptive.observe(publication(),.1,resource_sample())
    assert adaptive.size==7


def test_input_growth_above_base_is_not_changed_by_publication_recovery():
    adaptive=worker.AdaptiveBatch(worker.Budget())
    adaptive.size=600
    for _ in range(8):adaptive.observe(publication(objects=16000),.1,resource_sample())
    assert adaptive.size==600


def test_telemetry_explains_actual_batch_limits_and_pressure_without_secrets(capsys):
    telemetry=worker.Telemetry(mode='producer')
    telemetry.record(publication(),.2,batch_size=1,next_batch_size=2,
        sample=resource_sample(io_wait_ratio=.2))
    telemetry.record(publication(objects=32),.2,batch_size=2,next_batch_size=2,
        sample=resource_sample(io_wait_ratio=0))
    telemetry.emit(force=True)
    value=json.loads(capsys.readouterr().out.split('console preparation telemetry: ',1)[1])
    batch=value['adaptive_batch']
    assert batch['requested_min']==1 and batch['requested_max']==batch['requested_last']==2
    assert batch['next_limit']==2 and batch['growth_turns']==1
    assert batch['io_wait_ratio_max']==.2
    assert batch['memory_headroom_min_bytes']==924*1024**2
    assert not telemetry.adaptive_batch


@pytest.mark.parametrize('policy',['sticky_reference','recovered'])
def test_real_publication_after_pressure_finishes_with_identical_totals(model,policy,record_property):
    db,_current=model
    adaptive=collapsed();sample=resource_sample()
    queries=[];results=[];limits=[]
    def sql(_c,_cursor,statement,*_args):queries.append(statement.split(None,1)[0].upper())
    event.listen(db,'before_cursor_execute',sql)
    started=time.perf_counter()
    try:
        for _ in range(100):
            size=adaptive.choose(sample);limits.append(size)
            turn=time.perf_counter()
            result=unit(model,size=size,seconds=2)
            if result is None:break
            results.append(result)
            # The reference reproduces the old PUBLICATION early return only;
            # same SQL, real transactions and healthy sample on both sides.
            if policy=='recovered':adaptive.observe(result,time.perf_counter()-turn,sample)
        else:pytest.fail('Bounded publication did not complete')
    finally:event.remove(db,'before_cursor_execute',sql)
    elapsed=time.perf_counter()-started
    with db.connect() as c:
        totals=sorted(json.loads(raw)['totals']['objects'] for raw in c.scalars(select(inv.generations.c.summary_json)))
        assert all(c.scalars(select(inv.heads.c.active_generation)))
    assert totals==[100,100]
    assert sum(r['publication_copied_objects'] for r in results)==200
    assert max(limits)<=200
    if policy=='sticky_reference':assert len(results)>=13 and max(limits)==1
    # Real wall time must remain feedback: a loaded test database can prevent
    # growth or finish fewer pages per deadline. Do not turn a small benchmark
    # count into an invariant, mock its latency, or waive the production gate.
    # Deterministic growth/caps are covered above; record this actual outcome.
    record_property('kei_publication_recovery',json.dumps(dict(backend=db.dialect.name,
        policy=policy,objects=200,sources=2,totals=totals,committed_units=len(results),
        sql_statements=len(queries),max_page_size=max(limits),seconds=round(elapsed,6),
        limitations=['small synthetic derived-publication scenario','same SQL and hard deadlines',
            'fixed healthy admission sample after transient pressure','not initial enumeration or VM throughput'])))
