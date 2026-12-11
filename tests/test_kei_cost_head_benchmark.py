"""Compare the cost-generation no-op in a complete isolated Root unit."""
import json
import time
from statistics import median

import pytest
from sqlalchemy import select, update

from app import console_read_models as rm, console_cost_units as costs
from app import console_read_facts as facts, console_completion_membership as membership
from app import console_inventory_generations as inventory
from test_cost_pricing_reads_postgres import pricing_postgres
from test_executive_preparation_quantum import quantum_db
from test_executive_summary_view import summary_service
from test_maintenance_http import http_runtime


def test_full_root_cost_head_equivalence_and_latency(quantum_db,monkeypatch,record_property):
    from app import main, console_executive_readiness as ready, executive_summary_automation as auto
    from app import console_preparation_timing as timing
    db,_=quantum_db
    with db.begin() as c:
        c.execute(update(main.RuntimeSettings).values(cost_estimation_enabled=True))
    auto.prepare(db)
    monkeypatch.setattr(ready,'preparation_turn',lambda *_:1)
    monkeypatch.setattr(ready,'_unfinished',lambda *_:1)
    with db.begin() as c:
        current=rm.state(c)
        head=costs.configure(c,current,rm.now())
        generation=head['building_generation']
        c.execute(update(costs.generations).where(costs.generations.c.generation==generation)
                  .values(state='READY',cursor_id=0))
        c.execute(update(costs.heads).where(costs.heads.c.tenant_id==current['tenant_id'])
                  .values(active_generation=generation,building_generation=None))
    reference=costs.configure
    def candidate(c,current,at):
        # The fixture guarantees a stable READY generation. Cache only this
        # one invocation's head to reproduce the discarded no-op candidate.
        original_head=costs.head
        cache=[]
        def once(connection,tenant):
            if not cache:cache.append(original_head(connection,tenant))
            return cache[0]
        monkeypatch.setattr(costs,'head',once)
        try:return reference(c,current,at)
        finally:monkeypatch.setattr(costs,'head',original_head)
    samples={'reference':[],'candidate':[]}; expected=None
    for policy in ('reference','candidate','candidate','reference')*3:
        monkeypatch.setattr(costs,'configure',reference if policy=='reference' else candidate)
        with db.connect() as c:
            transaction=c.begin()
            try:
                assert rm._lock(c)
                with timing.capture() as trace,timing.observe(c):
                    start=time.perf_counter()
                    result=rm._consume(db,batch_size=300,budget_seconds=30,_connection=c)
                    elapsed=time.perf_counter()-start
                    measured=trace.snapshot()
                assert result['processed']==300
                actual={table.name:list(c.execute(select(table).order_by(*table.primary_key)))
                        for table in (rm.ledger,rm.cells,facts.facts,membership.rows,inventory.live,
                                      costs.heads,costs.generations,costs.cells,costs.clocks)}
                actual['source_checkpoints']=list(c.execute(select(ready.scopes.cursors).where(
                    ready.scopes.cursors.c.entity_type==ready.KIND).order_by(*ready.scopes.cursors.primary_key)))
                actual['work']=(result['processed'],result['inventory_processed'],result['version'])
                assert expected is None or expected==actual
                expected=actual
                samples[policy].append(dict(seconds=elapsed,phases=measured))
            finally:transaction.rollback()
    result=dict(backend=db.dialect.name,rows=300,same_state=True,samples=samples,
        medians={key:median(row['seconds'] for row in value) for key,value in samples.items()})
    record_property('kei_cost_head_root',json.dumps(result))
    print('KEI_COST_HEAD_ROOT '+json.dumps({k:v for k,v in result.items() if k!='samples'},sort_keys=True))
