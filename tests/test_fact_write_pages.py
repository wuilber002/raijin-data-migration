"""Sparse fact removals preserve aliases, ownership and Root atomicity."""
from datetime import datetime,timezone
import json,time
from statistics import median
import pytest
from sqlalchemy import create_engine,event,select,delete,text
from sqlalchemy.exc import OperationalError
from app import console_read_models as rm,console_read_facts as facts
from app import console_completion_membership as membership,console_fact_write_pages as pages
from app import console_preparation_timing as timing,console_executive_readiness as ready
from test_cost_pricing_reads_postgres import pricing_postgres
from test_executive_preparation_quantum import quantum_db
from test_executive_summary_view import summary_service
from test_maintenance_http import http_runtime

TABLES=(rm.ledger,rm.cells,facts.facts,membership.rows)


@pytest.fixture(params=['sqlite','postgresql'])
def write_db(request):
    db=create_engine('sqlite://') if request.param=='sqlite' else request.getfixturevalue('pricing_postgres')
    with db.begin() as c:facts.facts.create(c)
    yield db
    if request.param=='sqlite':db.dispose()


def snapshot(c,table=facts.facts):
    return list(c.execute(select(table).order_by(*table.primary_key)))


def remove(c,tenant,identities,monkeypatch,reference=False):
    with monkeypatch.context() as patch:
        if reference:patch.setattr(pages,'delete_entities',lambda *_a:False)
        if not pages.delete_entities(c,facts.facts,tenant,identities):
            c.execute(delete(facts.facts).where(facts.facts.c.tenant_id==tenant,rm.entity_predicate(facts.facts,identities)))


def test_exact_deletes_preserve_tenants_kinds_and_unselected_ids(write_db,monkeypatch):
    rows=[dict(tenant_id=tenant,entity_type=kind,entity_id=i,source_id=i%3,wave_id=i%5,
        state='TRANSFERRED',attempted=False,pending=False,scheduled=False,expiry_accounted=True)
        for tenant in ('one','two') for kind in ('objects','audit_objects','tasks') for i in range(1,1201)]
    with write_db.begin() as c:c.execute(facts.facts.insert(),rows)
    identities=[(kind,i) for kind in ('objects','audit_objects') for i in range(101,2101)]
    identities+=identities[:20]  # Duplicate removal requests remain idempotent.
    results={}
    for policy in ('reference','pages'):
        with write_db.connect() as c:
            tx=c.begin()
            try:
                remove(c,'one',identities,monkeypatch,policy=='reference')
                results[policy]=snapshot(c)
            finally:tx.rollback()
    assert results['reference']==results['pages'] and len(results['pages'])==len(rows)-2200


def test_alias_updates_moves_deletions_and_sparse_transitions_match(write_db,monkeypatch):
    stamp='2026-12-10T10:00:00+00:00'
    initial={('objects',i):dict(s=1,w=10,t='TRANSFERRING',b=10,
        fact_started_at=stamp,fact_observed_at=stamp,last_progress_at=stamp) for i in range(1000)}
    native=pages.delete_entities
    with write_db.begin() as c:
        with monkeypatch.context() as patch:
            patch.setattr(pages,'delete_entities',lambda *_a:False)
            facts.sync(c,'one',initial)
            facts.sync(c,'other',initial)
    changed={('objects',i):(None if i<100 else
        dict(s=2,w=20,t='TRANSFERRED',b=20,fact_completed_at=stamp) if i<300 else
        dict(s=1,w=None,t='DISCOVERED',b=10)) for i in range(1000)}
    results={}
    for policy in ('reference','pages'):
        monkeypatch.setattr(pages,'delete_entities',native if policy=='pages' else lambda *_a:False)
        with write_db.connect() as c:
            tx=c.begin()
            try:
                facts.sync(c,'one',changed)
                results[policy]=snapshot(c)
                remaining=list(c.execute(select(facts.facts).where(facts.facts.c.tenant_id=='one',
                    facts.facts.c.entity_type=='objects')).mappings())
                assert {r['entity_id'] for r in remaining}==set(range(100,300))
                assert all(r['source_id']==2 and r['wave_id']==20 for r in remaining)
            finally:tx.rollback()
    assert results['reference']==results['pages']


def test_failure_after_second_page_rolls_back_all_removals_and_retries(write_db,monkeypatch):
    if write_db.dialect.name!='postgresql':pytest.skip('Physical PostgreSQL array pages')
    with write_db.begin() as c:
        c.execute(facts.facts.insert(),[dict(tenant_id='one',entity_type='objects',entity_id=i,
            attempted=False,pending=False,scheduled=False,expiry_accounted=True) for i in range(2400)])
    with write_db.connect() as c:before=snapshot(c)
    seen=[]
    def fail(_c,_cu,sql,parameters,*_a):
        if '_kei_ids' in parameters:
            assert len(parameters['_kei_ids'])<=pages.PAGE_IDS
            seen.append(True)
            if len(seen)==2:raise RuntimeError('second sparse page failed')
    event.listen(write_db,'after_cursor_execute',fail)
    try:
        with pytest.raises(RuntimeError,match='second sparse'),write_db.begin() as c:
            remove(c,'one',[('objects',i) for i in range(2400)],monkeypatch)
    finally:event.remove(write_db,'after_cursor_execute',fail)
    with write_db.begin() as c:
        assert snapshot(c)==before
        remove(c,'one',[('objects',i) for i in range(2400)],monkeypatch)
        assert snapshot(c)==[]


@pytest.mark.parametrize('mixed',[False,True])
def test_locked_fact_is_not_skipped_or_acknowledged(write_db,monkeypatch,mixed):
    if write_db.dialect.name!='postgresql':pytest.skip('Real row lock and timeout proof')
    identities=[('tasks' if mixed and i%2 else 'objects',i) for i in range(64)]
    with write_db.begin() as c:
        c.execute(facts.facts.insert(),[dict(tenant_id='one',entity_type=kind,entity_id=i,
            attempted=False,pending=False,scheduled=False,expiry_accounted=True) for kind,i in identities])
    with write_db.begin() as blocker:
        blocker.execute(select(facts.facts.c.entity_id).where(facts.facts.c.tenant_id=='one',
            facts.facts.c.entity_type=='objects',facts.facts.c.entity_id==32).with_for_update())
        with pytest.raises(OperationalError) as error,write_db.begin() as c:
            c.exec_driver_sql("SET LOCAL lock_timeout='100ms'")
            remove(c,'one',identities,monkeypatch)
        assert error.value.orig.sqlstate=='55P03'
        with write_db.connect() as c:assert len(snapshot(c))==64
    with write_db.begin() as c:
        remove(c,'one',identities,monkeypatch)
        assert snapshot(c)==[]


@pytest.mark.parametrize('identities',[
    [('objects',i) for i in range(63)],
    [('objects',i) for i in range(8193)],
    [('objects',i) for i in range(64)]+[('objects',True)],
    [('objects',i) for i in range(64)]+[(None,1)],
    [('kind-'+str(i),i) for i in range(64)],
    [],
])
def test_ineligible_packets_fall_back_before_any_sql(write_db,identities):
    with write_db.begin() as c:
        def forbidden(*_a):pytest.fail('Fallback mutated the database')
        event.listen(c,'before_cursor_execute',forbidden)
        try:assert not pages.delete_entities(c,facts.facts,'one',identities)
        finally:event.remove(c,'before_cursor_execute',forbidden)


@pytest.mark.parametrize('sizes',[(1,1), (1,)*5, (2,)*5, (5,)*5, (9,)*5,
                                  (32,31), (16,)*4, (1,2,43,43,43,43,43,1,2,1,1,1,1)])
def test_sparse_mixed_bundle_pairs(pricing_postgres, sizes, record_property):
    identities=[(f'k{k}',i) for k,n in enumerate(sizes) for i in range(n)]
    with pricing_postgres.begin() as c:
        facts.facts.create(c)
        c.exec_driver_sql("""INSERT INTO console_read_facts
            (tenant_id,entity_type,entity_id,attempted,pending,scheduled,expiry_accounted)
            SELECT t,'k'||k,i,false,false,false,true FROM (VALUES ('one'),('two')) v(t),
            generate_series(0,12) k,generate_series(0,49) i""")
        c.exec_driver_sql("""INSERT INTO console_read_facts
            (tenant_id,entity_type,entity_id,attempted,pending,scheduled,expiry_accounted)
            SELECT 'one','k0',i,false,false,false,true FROM generate_series(100,50100) i""")
        c.exec_driver_sql('ANALYZE console_read_facts')
        keys=select(facts.facts.c.tenant_id,facts.facts.c.entity_type,facts.facts.c.entity_id).where(facts.facts.c.entity_id<100)
        before=set(c.execute(keys))
        expected=before-{('one',kind,i) for kind,i in identities}
        query=pages.statement(c,facts.facts,mixed=True).text.replace(':_kei_tenant','$1').replace(':_kei_kinds','$2').replace(':_kei_ids','$3')
        c.exec_driver_sql('PREPARE kei_mixed(text,varchar[],bigint[]) AS '+query)
        kinds=','.join(repr(k) for k,_ in identities)
        ids=','.join(str(i) for _,i in identities)
        def nodes(node):
            yield node
            for child in node.get('Plans',[]):yield from nodes(child)
        for mode in ('force_generic_plan','force_custom_plan'):
            c.exec_driver_sql('SET LOCAL plan_cache_mode='+mode)
            plan=c.exec_driver_sql(f"EXPLAIN (FORMAT JSON) EXECUTE kei_mixed('one',ARRAY[{kinds}],ARRAY[{ids}])").scalar_one()[0]['Plan']
            assert not any(n['Node Type']=='Seq Scan' for n in nodes(plan)),plan
            assert any(n['Node Type']=='Tid Scan' for n in nodes(plan)),plan
            assert any(all(key in n.get('Index Cond','') for key in ('tenant_id','entity_type','entity_id')) for n in nodes(plan)),plan
        # Benchmark only after inspecting both plans: rollback to savepoint
        # can invalidate prepared statements in the driver.
        for mode in ('force_generic_plan','force_custom_plan'):
            c.exec_driver_sql('SET LOCAL plan_cache_mode='+mode)
            times={'legacy':[], 'mixed':[]}
            for policy in ('legacy','mixed','mixed','legacy')*2:
                with c.begin_nested() as tx:
                    start=time.perf_counter()
                    if policy=='legacy':
                        c.execute(delete(facts.facts).where(facts.facts.c.tenant_id=='one',
                            rm.entity_predicate(facts.facts,identities)))
                    else:
                        assert pages.delete_entities(c,facts.facts,'one',identities)
                    times[policy].append((time.perf_counter()-start)*1000)
                    assert set(c.execute(keys))==expected
                    tx.rollback()
            for policy,values in times.items():
                record_property(f'{mode}_{policy}_ms',median(values))


@pytest.mark.parametrize('kinds,failures,limit',[(21,0,384),(1,0,384),(23,1,32),(1,2,8),(23,4,8)])
def test_retry_pages_keep_all_pairs(pricing_postgres,kinds,failures,limit):
    pairs=[(f'k{i%kinds}',i) for i in range(410)]
    with pricing_postgres.begin() as c:
        facts.facts.create(c)
        c.execute(facts.facts.insert(),[dict(tenant_id='one',entity_type=k,entity_id=i,
            attempted=False,pending=False,scheduled=False,expiry_accounted=True) for k,i in pairs])
        sizes=[]
        def observe(_c,_cu,sql,params,*_):
            if sql.startswith('DELETE'):
                sizes.append(len(params['_kei_ids']))
        event.listen(c,'before_cursor_execute',observe)
        assert pages.delete_entities(c,facts.facts,'one',pairs,failures)
        assert max(sizes)<=limit and sum(sizes)==len(pairs)
        assert snapshot(c)==[]


def test_custom_and_generic_plans_seek_full_primary_key_prefix(pricing_postgres,record_property):
    db=pricing_postgres
    with db.begin() as c:
        facts.facts.create(c)
        c.execute(facts.facts.insert(),[dict(tenant_id=tenant,entity_type=kind,entity_id=i,
            attempted=False,pending=False,scheduled=False,expiry_accounted=True)
            for tenant in ('one','two','three') for kind in ('objects','audit_objects','tasks') for i in range(3000)])
        c.exec_driver_sql('ANALYZE console_read_facts')
        query=pages.statement(c,facts.facts).text.replace(':_kei_tenant','$1').replace(':_kei_kind','$2').replace(':_kei_ids','$3')
        c.exec_driver_sql('PREPARE kei_sparse_delete(text,text,bigint[]) AS '+query)
        plans={}
        for mode in ('force_custom_plan','force_generic_plan'):
            c.exec_driver_sql('SET LOCAL plan_cache_mode='+mode)
            plan=c.exec_driver_sql("EXPLAIN (FORMAT JSON) EXECUTE kei_sparse_delete('one','objects',ARRAY["+
                ','.join(str(i) for i in range(8000,9000))+"]::bigint[])").scalar_one()[0]['Plan']
            def nodes(node):
                yield node
                for child in node.get('Plans',[]):yield from nodes(child)
            all_nodes=list(nodes(plan))
            assert not any(n['Node Type']=='Seq Scan' for n in all_nodes)
            assert any(n['Node Type']=='Tid Scan' for n in all_nodes)
            assert any(all(key in n.get('Index Cond','') for key in ('tenant_id','entity_type','entity_id')) for n in all_nodes)
            plans[mode]=plan
        record_property('kei_sparse_delete_plans',json.dumps(plans))


@pytest.mark.parametrize('count,kinds,failures,limit', [(8301,1,0,384),(511,40,1,32),(63,1,2,8)])
def test_sync_bounds_expanded_and_fallback_deletes(pricing_postgres,count,kinds,failures,limit):
    changes={(f'alias_{i%kinds}',i):None for i in range(count)}
    with pricing_postgres.begin() as c:
        facts.facts.create(c)
        c.execute(facts.facts.insert(),[dict(tenant_id='one',entity_type=k,entity_id=i,
            attempted=False,pending=False,scheduled=False,expiry_accounted=True) for k,i in changes])
        sizes=[]
        def observe(_c,_cu,sql,params,*_):
            if sql.startswith('DELETE FROM console_read_facts'):
                sizes.append(len(params['_kei_ids']) if '_kei_ids' in params else
                             sum(type(value) is int for value in params.values()))
        event.listen(c,'before_cursor_execute',observe)
        facts.sync(c,'one',changes,failures)
        assert max(sizes)<=limit and sum(sizes)==count
        assert not snapshot(c)


def test_single_kind_skew_does_not_rescan_alias(pricing_postgres):
    with pricing_postgres.begin() as c:
        facts.facts.create(c)
        c.exec_driver_sql("""INSERT INTO console_read_facts
            (tenant_id,entity_type,entity_id,attempted,pending,scheduled,expiry_accounted)
            SELECT 'one',CASE WHEN i<=3000 THEN 'rare' ELSE 'objects' END,
                   i,false,false,false,true FROM generate_series(1,100000) i""")
        c.exec_driver_sql('ANALYZE console_read_facts')
        sql=pages.statement(c,facts.facts).text.replace(':_kei_tenant','$1').replace(':_kei_kind','$2').replace(':_kei_ids','$3')
        c.exec_driver_sql('PREPARE kei_skew(text,text,bigint[]) AS '+sql)
        def nodes(node):
            yield node
            for child in node.get('Plans',[]):yield from nodes(child)
        for mode in ('force_custom_plan','force_generic_plan'):
            c.exec_driver_sql('SET LOCAL plan_cache_mode='+mode)
            for kind in ('rare','objects'):
                ids=','.join(str(i*40) for i in range(1,pages.PAGE_IDS+1))
                with c.begin_nested() as tx:
                    result=c.exec_driver_sql(f"EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) EXECUTE kei_skew('one','{kind}',ARRAY[{ids}]::bigint[])").scalar_one()[0]
                    plan=list(nodes(result['Plan']))
                    print(mode,kind,result['Execution Time'])
                    assert any(n.get('Alias')=='owned' and n['Actual Loops']==pages.PAGE_IDS for n in plan)
                    assert not any(n['Node Type']=='Seq Scan' for n in plan)
                    assert any(n['Node Type']=='Tid Scan' and n.get('Alias')=='target' for n in plan)
                    tx.rollback()


def test_large_skewed_fact_delete_keeps_indexed_tuple_plan(pricing_postgres,record_property):
    """Model one large hot alias and mostly absent, widely spaced IDs.

    This checks a real planner shape, not production latency or cold I/O.
    EXPLAIN without ANALYZE never executes the DELETE.
    """
    with pricing_postgres.begin() as c:
        facts.facts.create(c)
        c.exec_driver_sql('''INSERT INTO console_read_facts
            (tenant_id,entity_type,entity_id,attempted,pending,scheduled,expiry_accounted)
            SELECT 'one','objects',i,false,false,false,true FROM generate_series(1,300000) AS i''')
        c.exec_driver_sql('ANALYZE console_read_facts')
        query=pages.statement(c,facts.facts).text.replace(':_kei_tenant','$1').replace(':_kei_kind','$2').replace(':_kei_ids','$3')
        c.exec_driver_sql('PREPARE kei_large_sparse_delete(text,text,bigint[]) AS '+query)
        def nodes(node):
            yield node
            for child in node.get('Plans',[]):yield from nodes(child)
        plans={}
        for mode in ('force_custom_plan','force_generic_plan'):
            c.exec_driver_sql('SET LOCAL plan_cache_mode='+mode)
            plan=c.exec_driver_sql("EXPLAIN (FORMAT JSON) EXECUTE kei_large_sparse_delete('one','objects',ARRAY["+
                ','.join(str(i*1000) for i in range(1,1001))+"]::bigint[])").scalar_one()[0]['Plan']
            all_nodes=list(nodes(plan))
            assert not any(n['Node Type']=='Seq Scan' for n in all_nodes),plan
            assert any(n['Node Type']=='Tid Scan' for n in all_nodes),plan
            assert any(all(key in n.get('Index Cond','') for key in ('tenant_id','entity_type','entity_id')) for n in all_nodes),plan
            plans[mode]=plan
        record_property('kei_large_sparse_delete_plans',json.dumps(plans,sort_keys=True))


def test_canceled_fact_removal_rolls_back_root_and_smaller_retry_advances(quantum_db,monkeypatch):
    from app import executive_summary_automation as automatic,console_read_scope as scope
    db,_=quantum_db;automatic.prepare(db)
    monkeypatch.setattr(ready,'preparation_turn',lambda *_a:1)
    with db.connect() as c:
        before_version=rm.state(c)['version']
        before=list(c.execute(select(scope.cursors)))
    class Cause(Exception):
        sqlstate='57014'
    failures=[]
    def cancel(_c,_cursor,sql,parameters,*_args):
        if sql.lstrip().upper().startswith('DELETE FROM CONSOLE_READ_FACTS') and not failures:
            failures.append(True)
            raise OperationalError('private statement',parameters,Cause())
    event.listen(db,'before_cursor_execute',cancel)
    try:
        with pytest.raises(OperationalError):rm.consume(db,batch_size=200,budget_seconds=20)
    finally:event.remove(db,'before_cursor_execute',cancel)
    assert failures
    with db.connect() as c:
        assert rm.state(c)['version']==before_version
        assert list(c.execute(select(scope.cursors)))==before
    result=rm.consume(db,batch_size=100,budget_seconds=20)
    assert result['processed']==100
    with db.connect() as c:
        assert rm.state(c)['version']>before_version
        assert rm.state(c)['consecutive_failures']==0


@pytest.mark.parametrize('fault',['injected','postgres_timeout'])
def test_real_worker_and_root_recover_after_repeated_fact_timeouts(quantum_db,monkeypatch,capsys,fault):
    from threading import Event
    from app import executive_summary_automation as automatic,console_read_scope as scope,console_read_worker as worker
    from test_console_read_worker import resource_sample
    db,_=quantum_db
    if fault=='postgres_timeout' and db.dialect.name!='postgresql':
        pytest.skip('Requires actual PostgreSQL statement cancellation')
    automatic.prepare(db)
    monkeypatch.setattr(ready,'preparation_turn',lambda *_a:1)
    monkeypatch.setattr(worker.automation,'prepare',lambda _engine:False)
    class Admission:
        sample=resource_sample()
        def allowed(self):return True
    monkeypatch.setattr(worker.automation,'Admission',Admission)
    for module,name in ((worker.executive_exports,'advance'),(worker.scheduled,'advance'),
            (worker.scheduled,'publish'),(worker.reports,'advance'),(worker.reports,'publish')):
        monkeypatch.setattr(module,name,lambda _engine:False)
    with db.connect() as c:
        version=rm.state(c)['version'];cursors=list(c.execute(select(scope.cursors)))
    stop=Event();monkeypatch.setattr(stop,'wait',lambda _seconds:False)
    attempts=[];boundaries=[];actual=rm.consume_if_enabled
    def consume(engine,**params):
        attempts.append(params['batch_size'])
        return actual(engine,**params)
    monkeypatch.setattr(worker.console_read_models,'consume_if_enabled',consume)
    class Cause(Exception):sqlstate='57014'
    def cancel(_c,_cursor,sql,parameters,*_args):
        if len(attempts)<=2 and sql.lstrip().upper().startswith('DELETE FROM CONSOLE_READ_FACTS'):
            if fault=='postgres_timeout':
                # Cause PostgreSQL itself to cancel the transaction. The raw
                # DBAPI cursor avoids recursively invoking this event hook.
                _cursor.execute("SET LOCAL statement_timeout = '30ms'")
                try:
                    _cursor.execute('SELECT pg_sleep(0.15)')
                except Exception as error:
                    assert error.sqlstate=='57014'
                    raise OperationalError('private statement',parameters,error) from error
                pytest.fail('PostgreSQL did not enforce the local timeout')
            raise OperationalError('private statement',parameters,Cause())
    def boundary(state):
        boundaries.append(state)
        if state=='RETRYING':
            with db.connect() as c:
                assert rm.state(c)['version']==version
                assert list(c.execute(select(scope.cursors)))==cursors
        if len(boundaries)==3:stop.set()
    event.listen(db,'before_cursor_execute',cancel)
    try:
        worker.start(db,mode='combined',blocking=True,stop=stop,boundary=boundary,
            budget=worker.Budget(budget_seconds=20))
    finally:event.remove(db,'before_cursor_execute',cancel)
    assert attempts==[200,100,50] and boundaries==['RETRYING','RETRYING','READY']
    with db.connect() as c:
        current=rm.state(c)
        cursor=c.execute(select(scope.cursors).where(*ready._key(current,1))).mappings().one()
        assert cursor['cursor_id']==50 and current['version']>version and current['consecutive_failures']==0
    output=capsys.readouterr().out
    assert 'STATEMENT_CANCELED' in output and 'private statement' not in output


def test_real_root_matches_with_bounded_sparse_delete_parameters(quantum_db,monkeypatch,record_property):
    from app import executive_summary_automation as automatic
    db,_=quantum_db;automatic.prepare(db)
    monkeypatch.setattr(ready,'preparation_turn',lambda *_a:1)
    native=pages.delete_entities;states={};evidence={}
    for policy in ('reference','pages','pages','reference','reference','pages')*3:
        monkeypatch.setattr(pages,'delete_entities',native if policy=='pages' else lambda *_a:False)
        with db.connect() as c:
            tx=c.begin();commands=[];removals=[]
            try:
                def observe(_c,_cu,sql,parameters,context,many):
                    if sql.startswith('DELETE') and 'console_read_facts' in sql:
                        removals.append(dict(parameters=len(parameters),native='_kei_ids' in parameters))
                        if '_kei_ids' in parameters:assert len(parameters['_kei_ids'])<=pages.PAGE_IDS
                    if sql.startswith('INSERT') and any(t.name in sql for t in TABLES):
                        commands.append(1 if not many else len(parameters))
                event.listen(c,'before_cursor_execute',observe)
                try:
                    with timing.capture() as trace,timing.observe(c):
                        assert rm._lock(c)
                        started=time.perf_counter()
                        result=rm._consume(db,batch_size=1000,budget_seconds=30,_connection=c)
                        elapsed=time.perf_counter()-started
                        measured=trace.snapshot()
                finally:event.remove(c,'before_cursor_execute',observe)
                assert result['processed']==1000
                actual={t.name:snapshot(c,t) for t in (*TABLES,rm.inventory.live)}
                actual['work']=(result['processed'],result['inventory_processed'],result['version'])
                if states:assert actual==next(iter(states.values()))
                states[policy]=actual
                evidence.setdefault(policy,[]).append(dict(seconds=elapsed,commands=sum(commands),phases=measured,removals=removals))
            finally:tx.rollback()
    assert states['reference']==states['pages']
    evidence={policy:dict(seconds=median(run['seconds'] for run in runs),commands=runs[-1]['commands'],
        samples_seconds=[r['seconds'] for r in runs],phases=runs[-1]['phases'],
        median_phase_seconds={name:median(run['phases']['seconds'].get(name,0) for run in runs) for name in timing.PHASES},
        delete_parameters=sum(r['parameters'] for r in runs[-1]['removals']),
        delete_calls=len(runs[-1]['removals'])) for policy,runs in evidence.items()}
    if db.dialect.name=='postgresql':assert evidence['pages']['delete_parameters']<evidence['reference']['delete_parameters']/100
    record_property('kei_sparse_root_comparison',json.dumps(dict(backend=db.dialect.name,rows=1000,
        same_state=True,results=evidence,scope='isolated initial Root unit, not VM throughput')))
