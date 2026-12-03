"""Exact Batch equality and transactional invalidation, no domain/cloud reads."""

from datetime import timedelta
from types import SimpleNamespace

import pytest
from sqlalchemy import delete, event, insert, select, text, update

from app import console_batch_validation as batch, console_batch_results as results
from app import console_batch_reasons as reasons, console_read_models as rm
from app import console_generation_rebuild as rebuild, console_generation_validation as validation
from app import production_migrations as migrations, restore_diagnostics as kernel
from test_restored_transfer_priority import session
from test_console_batch_driver import isolated_database_advisory_key


@pytest.fixture
def pair(session):
    engine = session.get_bind()
    with engine.begin() as connection:
        rm.install(connection)
        active = dict(rm.state(connection))
        candidate = active | dict(id=2, tenant_id='batch-validation-candidate', generation='b'*32)
        connection.execute(insert(rm.control), candidate)
        stamp = rm.now()
        connection.execute(insert(rebuild.jobs), dict(id=1, execution_id='c'*32,
            active_tenant=active['tenant_id'], candidate_tenant=candidate['tenant_id'],
            active_generation=active['generation'], schema_revision=migrations.PRODUCTION_SCHEMA_VERSION,
            state='BUILDING',cohort_cursor=0,source_cursor=0,copied_members=0,scheduling_turn=0,
            candidate_failures=0,created_at=stamp,updated_at=stamp))
        job = dict(rebuild.current(connection))
        validation.prepare(connection,job['execution_id'])
    return SimpleNamespace(engine=engine,job=job,left=active['tenant_id'],right=candidate['tenant_id'])


def counts(tenant, identity=1, **values):
    return dict(tenant_id=tenant,scope_type=results.SCOPE,scope_id=identity,dimension=results.DIMENSION,
        metrics_json=rm.dumps(values or dict(objects=1,unexpected_failed=1)))


def reason(tenant, identity=1, **values):
    body = ['AccessDenied',403,'denied']
    return dict(tenant_id=tenant,attempt_id=identity,reason_id=kernel.reason_identity(body),
        policy_version=kernel.VERSION,code=body[0],http_status=body[1],message=body[2],
        count=1,sort_count=-1,first_result_id=1,samples_json=rm.dumps(['sample'])) | values


def advance(pair, size=2, turns=1):
    for _ in range(turns):
        with pair.engine.begin() as connection:
            assert rm._lock(connection)
            assert 0 <= batch.advance(connection,pair.job,size) <= size


def finish(pair, size=2):
    for _ in range(100):
        advance(pair,size)
        with pair.engine.connect() as connection:
            if not batch.pending(connection,pair.job):
                return
    pytest.fail('Exact Batch comparison did not converge')


def seed(pair, amount=4):
    with pair.engine.begin() as connection:
        for tenant in (pair.left,pair.right):
            connection.execute(insert(rm.cells),[counts(tenant,i) for i in range(1,amount+1)])
            connection.execute(insert(reasons.groups),[reason(tenant,i) for i in range(1,amount+1)])


def test_baseline_compares_both_numeric_and_reason_pks_without_domain_queries(pair):
    seed(pair)
    with pair.engine.begin() as connection:
        # Existing derived history predates the new proof's notifications.
        connection.execute(delete(batch.dirty))
    sql = []
    def record(_c,_cu,statement,*_): sql.append(' '.join(statement.lower().split()))
    event.listen(pair.engine,'before_cursor_execute',record)
    try:
        finish(pair,size=1)
    finally:
        event.remove(pair.engine,'before_cursor_execute',record)
    assert not any(' from '+name in statement or ' join '+name in statement
        for statement in sql for name in ('objects','restore_object_results','waves','restore_attempts'))
    with pair.engine.connect() as connection:
        proof = batch.get(connection,pair.job)
        assert proof['phase'] == 'DONE' and proof['comparisons'] == 8
        assert proof['counts_ceiling_attempt'] == 4 and proof['reasons_ceiling_attempt'] == 4


def test_same_total_with_different_attempts_is_not_equality(pair):
    with pair.engine.begin() as connection:
        connection.execute(insert(rm.cells),[counts(pair.left,1),counts(pair.right,2)])
        connection.execute(delete(batch.dirty))
    advance(pair,size=2,turns=12)
    with pair.engine.connect() as connection:
        assert batch.pending(connection,pair.job)
        dirty = list(connection.execute(select(batch.dirty)).mappings())
        assert {row['attempt_id'] for row in dirty} == {1,2}
        assert {row['error_code'] for row in dirty} == {'CONTENT_MISMATCH'}


@pytest.mark.parametrize('change', [dict(first_result_id=2),dict(samples_json='["different"]'),
    dict(samples_json='null'),dict(sort_count=-2),dict(policy_version=999),dict(count=2,sort_count=-2),
    dict(message='changed without changing its hash'),dict(samples_json='x'*50000)])
def test_equal_counts_cannot_hide_reason_or_sample_drift(pair,change):
    with pair.engine.begin() as connection:
        connection.execute(insert(reasons.groups),[reason(pair.left),reason(pair.right,**change)])
    advance(pair,turns=12)
    with pair.engine.connect() as connection:
        assert batch.pending(connection,pair.job)
        assert connection.execute(select(batch.dirty.c.error_code).where(batch.dirty.c.error_code.is_not(None))).first()
    with pair.engine.begin() as connection:
        connection.execute(update(reasons.groups).where(reasons.groups.c.tenant_id==pair.right).values(
            **{k:v for k,v in reason(pair.right).items() if k not in ('tenant_id','attempt_id','reason_id')}))
    finish(pair)


@pytest.mark.parametrize('operation', ['insert','delete','move','sample','counts'])
def test_mutations_invalidate_ready_proof_in_same_transaction(pair,operation):
    seed(pair,amount=1)
    finish(pair)
    with pair.engine.begin() as connection:
        connection.execute(update(validation.control).values(state='READY',seed_phase='DONE',ready_at=rm.now()))
        connection.execute(update(rebuild.jobs).values(state='READY'))
        before = connection.scalar(select(validation.control.c.mutation_version))
        if operation=='insert':
            connection.execute(insert(rm.cells),counts(pair.right,2))
        elif operation=='delete':
            connection.execute(delete(rm.cells).where(rm.cells.c.tenant_id==pair.right))
        elif operation=='move':
            connection.execute(update(rm.cells).where(rm.cells.c.tenant_id==pair.right).values(scope_id=2))
        elif operation=='sample':
            connection.execute(update(reasons.groups).where(reasons.groups.c.tenant_id==pair.right).values(samples_json='["changed"]'))
        else:
            connection.execute(update(rm.cells).where(rm.cells.c.tenant_id==pair.right).values(metrics_json='{"objects":2,"unexpected_failed":2}'))
        assert batch.pending(connection,pair.job)
        assert connection.scalar(select(validation.control.c.mutation_version)) > before
        assert rebuild.current(connection)['state'] == 'VALIDATING'
        assert connection.scalar(select(validation.control.c.ready_at)) is None
        if operation=='move':
            assert set(connection.scalars(select(batch.dirty.c.attempt_id))) == {1,2}


def test_rollback_unchanged_upserts_and_unrelated_namespace_do_not_destroy_proof(pair):
    seed(pair,amount=1)
    finish(pair)
    with pair.engine.connect() as connection:
        before = connection.scalar(select(validation.control.c.mutation_version))
        transaction = connection.get_transaction()
        connection.execute(update(rm.cells).where(rm.cells.c.tenant_id==pair.right).values(metrics_json='{}'))
        assert batch.pending(connection,pair.job)
        transaction.rollback()
    with pair.engine.begin() as connection:
        connection.execute(insert(rm.cells),counts('unrelated'))
        connection.execute(update(reasons.groups).values(samples_json='["sample"]'))
        assert not batch.pending(connection,pair.job)
        assert connection.scalar(select(validation.control.c.mutation_version)) == before


def test_finite_frontier_and_dirty_lane_progress_with_hot_and_late_keys(pair):
    seed(pair,amount=7)
    advance(pair,size=1)
    for turn in range(50):
        with pair.engine.begin() as connection:
            # Continual changes below the frontier AND inserts above the cap.
            for tenant in (pair.left,pair.right):
                connection.execute(update(reasons.groups).where(reasons.groups.c.tenant_id==tenant,
                    reasons.groups.c.attempt_id==1).values(samples_json=rm.dumps(['sample-'+str(turn)])))
                connection.execute(insert(rm.cells),counts(tenant,100+turn))
        advance(pair,size=1)
    with pair.engine.connect() as connection:
        proof = batch.get(connection,pair.job)
        assert proof['phase']=='DONE' and proof['comparisons']>5
        assert proof['counts_ceiling_attempt']==7
    finish(pair,size=3)


def test_comparison_page_and_ack_rollback_together(pair):
    seed(pair,amount=1)
    advance(pair,size=1)
    with pair.engine.connect() as connection:
        previous = dict(batch.get(connection,pair.job))
        previous_keys = list(connection.execute(select(batch.dirty)))
    with pytest.raises(RuntimeError,match='crash'):
        with pair.engine.begin() as connection:
            assert batch.advance(connection,pair.job,1)==1
            raise RuntimeError('crash')
    with pair.engine.connect() as connection:
        assert dict(batch.get(connection,pair.job)) == previous
        assert list(connection.execute(select(batch.dirty))) == previous_keys
    finish(pair)


def test_missing_trigger_reinstall_requests_reseed_not_silent_reuse(pair):
    seed(pair,amount=1)
    finish(pair)
    with pair.engine.begin() as connection:
        pg = connection.dialect.name=='postgresql'
        name='console_batch_validation_reasons'+('' if pg else '_update')
        connection.execute(text('DROP TRIGGER '+name+(' ON console_batch_reason_groups' if pg else '')))
        connection.execute(update(reasons.groups).where(reasons.groups.c.tenant_id==pair.right).values(samples_json='["unobserved"]'))
        assert not batch.triggers_ready(connection)
        batch.install(connection)
        assert batch.triggers_ready(connection)
        assert batch.get(connection,pair.job)['phase']=='RESEED'
        assert batch.pending(connection,pair.job)
    advance(pair,turns=12)
    with pair.engine.connect() as connection:
        assert batch.pending(connection,pair.job)
        assert connection.scalar(select(batch.dirty.c.error_code))=='CONTENT_MISMATCH'


@pytest.mark.parametrize('limit',[0,True,513])
def test_invalid_budget_does_no_io(pair,limit):
    with pair.engine.connect() as connection:
        sql=[]
        def record(*_): sql.append(True)
        event.listen(connection,'before_cursor_execute',record)
        with pytest.raises(ValueError,match='budget'):
            batch.advance(connection,pair.job,limit)
        assert not sql


def test_diagnostics_reads_only_bounded_metadata_and_keeps_future_retries_visible(pair):
    seed(pair,amount=30)
    with pair.engine.begin() as connection:
        batch.prepare(connection,pair.job)
        connection.execute(update(batch.dirty).values(retry_at=rm.now()+timedelta(hours=1),error_code='CONTENT_MISMATCH'))
    sql=[]
    def record(_c,_cu,statement,*_):sql.append(' '.join(statement.lower().split()))
    event.listen(pair.engine,'before_cursor_execute',record)
    try:
        with pair.engine.connect() as connection:
            report=batch.diagnostics(connection,pair.job)
    finally:
        event.remove(pair.engine,'before_cursor_execute',record)
    assert report['prepared'] and report['pending_work']['more']
    assert report['pending_work']['count_lower_bound']==21 and len(report['pending_work']['items'])==20
    assert {item['error_code'] for item in report['pending_work']['items']}=={'CONTENT_MISMATCH'}
    assert len(sql)==2 and not any(statement.startswith(('update ','insert ','delete ')) for statement in sql)
    assert not any(' from '+table in statement for statement in sql for table in ('objects','restore_object_results',
        'console_read_cells','console_batch_reason_groups'))


def test_comparison_preserves_full_astral_unicode_sample_envelope(pair):
    with pair.engine.begin() as connection:
        raw=rm.dumps(['😀'*2048]*3)
        assert len(raw)==reasons.MAX_SAMPLES_JSON
        for tenant in (pair.left,pair.right):
            connection.execute(insert(reasons.groups),reason(tenant,count=3,sort_count=-3,samples_json=raw))
    finish(pair)
    with pair.engine.connect() as connection:
        assert not batch.pending(connection,pair.job)


def test_actual_root_validates_batch_blocks_drift_and_keeps_capture_after_cutover(session):
    from app import main, console_generation_cutover as cutover
    from test_console_batch_activation import production, enable
    from test_console_batch_capture import packet
    value=production(session)
    enable(value)
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult),dict(packet(100),task_status='FAILED',error_code='AccessDenied'))
    for _ in range(150):
        rm.consume(value.engine,batch_size=40,budget_seconds=30)
        with value.engine.connect() as connection:
            current=rm.state(connection)
            if (current['baseline_complete'] and not rm.capture_namespace.pending(connection,current['tenant_id'])
                    and not rm.batch_driver.pending(connection,current) and rm.transfer_evidence.ready(connection,current)):
                break
    job=rebuild.request(value.engine)
    def validated():
        for _ in range(200):
            result=rm.consume(value.engine,batch_size=40,budget_seconds=30)
            assert result['processed']+result.get('inventory_processed',0)+result.get('rebuild_failed_attempt_budget',0)<=40
            with value.engine.connect() as connection:
                if rebuild.current(connection)['state']=='READY':
                    assert not batch.pending(connection,job)
                    assert batch.fence(connection,job) is None
                    return
        with value.engine.connect() as connection:
            diagnostic=rebuild.diagnostics(connection)
        pytest.fail('Root did not validate Batch: '+str(diagnostic))
    validated()
    with value.engine.begin() as connection:
        original=connection.scalar(select(rm.cells.c.metrics_json).where(rm.cells.c.tenant_id==job['candidate_tenant'],
            rm.cells.c.scope_type==results.SCOPE))
        connection.execute(update(rm.cells).where(rm.cells.c.tenant_id==job['candidate_tenant'],
            rm.cells.c.scope_type==results.SCOPE).values(metrics_json='{"objects":2,"unexpected_failed":2}'))
    with pytest.raises(rm.ProjectionUnavailable):
        cutover.promote(value.engine,job['execution_id'],grace_seconds=60)
    advance(SimpleNamespace(engine=value.engine,job=job),turns=4)
    with value.engine.begin() as connection:
        assert batch.pending(connection,job)
        connection.execute(update(rm.cells).where(rm.cells.c.tenant_id==job['candidate_tenant'],
            rm.cells.c.scope_type==results.SCOPE).values(metrics_json=original))
    validated()
    assert cutover.promote(value.engine,job['execution_id'],grace_seconds=60)['state']=='COLLECTING'
    with value.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult),dict(packet(101),task_status='SUCCEEDED'))
    for _ in range(80):
        rm.consume(value.engine,batch_size=40,budget_seconds=30)
        with value.engine.connect() as connection:
            current=rm.state(connection)
            totals=results.counts(connection,current['tenant_id'],1)
            if totals and totals['objects']==2:
                assert totals['raw_succeeded']==1 and totals['unexpected_failed']==1
                return
    pytest.fail('Promoted Batch namespace did not receive canonical producer input')


def test_comparison_baseline_and_dirty_reads_keep_natural_index_bounds_at_scale(pair):
    if pair.engine.dialect.name != 'postgresql':
        pytest.skip('Natural PostgreSQL query plans')
    with pair.engine.begin() as connection:
        # Install large pre-proof history without making test setup itself a
        # 20,000-notification workload. The live job is restored before proof.
        connection.execute(update(rebuild.jobs).values(state='DISABLED'))
        for tenant in (pair.left,pair.right):
            connection.execute(insert(rm.cells),[counts(tenant,i) for i in range(1,5001)])
            connection.execute(insert(reasons.groups),[reason(tenant,i) for i in range(1,5001)])
        connection.execute(insert(rm.cells),[dict(tenant_id=pair.left,scope_type='global',scope_id=0,
            dimension='unrelated-'+str(i),metrics_json='{}') for i in range(20000)])
        connection.execute(update(rebuild.jobs).values(state='BUILDING'))
        batch.prepare(connection,pair.job)
        connection.execute(insert(batch.dirty),[dict(tenant_id=pair.right,execution_id=pair.job['execution_id'],
            family='counts',attempt_id=i,row_key='counts',retry_at=rm.now()+timedelta(hours=1)) for i in range(1,10001)])
        for name in ('console_read_cells','console_batch_reason_groups','console_batch_validation_dirty'):
            connection.execute(text('ANALYZE '+name))
    queries=[]
    def record(_c,_cu,statement,params,*_):
        normalized=statement.lower().lstrip()
        if normalized.startswith('select ') and any('from '+name in normalized for name in (
                'console_read_cells','console_batch_reason_groups','console_batch_validation_dirty')):
            queries.append((statement,params))
    with pair.engine.connect() as connection:
        transaction=connection.begin()
        assert rm._lock(connection)
        event.listen(connection,'before_cursor_execute',record)
        try:
            # Two finite, bounded union pages, one per comparison family.
            batch._seed(connection,pair.job,batch.get(connection,pair.job),2)
            connection.execute(update(batch.control).values(phase='reasons',cursor_attempt=0,cursor_key=''))
            batch._seed(connection,pair.job,batch.get(connection,pair.job),2)
            batch._value(connection,pair.left,'counts',4999,'counts')
            batch._value(connection,pair.left,'reasons',4999,reason(pair.left)['reason_id'])
            batch.diagnostics(connection,pair.job)
            # Ready-work seek must not walk 10,000 future-backoff entries.
            connection.execute(select(batch.dirty).where(batch._where(batch.dirty,pair.job),
                batch.dirty.c.retry_at<=rm.now()).order_by(batch.dirty.c.retry_at,batch.dirty.c.family,
                    batch.dirty.c.attempt_id,batch.dirty.c.row_key).limit(2))
        finally:
            event.remove(connection,'before_cursor_execute',record)
            transaction.rollback()
    assert len(queries)==6
    def nodes(node):
        yield node
        for child in node.get('Plans',[]):yield from nodes(child)
    seen=set()
    with pair.engine.begin() as connection:
        connection.execute(text('SET TRANSACTION READ ONLY'))
        for statement,params in queries:
            plan=connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+statement,params).scalar()[0]['Plan']
            scans=[node for node in nodes(plan) if node.get('Relation Name') in {
                'console_read_cells','console_batch_reason_groups','console_batch_validation_dirty'}]
            assert scans
            for scan in scans:
                seen.add(scan['Relation Name'])
                assert scan['Node Type'] in {'Index Scan','Index Only Scan'}
                assert scan['Actual Rows']<=21 and scan.get('Rows Removed by Filter',0)==0
            assert plan.get('Shared Hit Blocks',0)+plan.get('Shared Read Blocks',0)<180
            assert all(node['Actual Rows']<=21 for node in nodes(plan) if node['Node Type'] in {'Sort','Aggregate'})
    assert seen=={'console_read_cells','console_batch_reason_groups','console_batch_validation_dirty'}


def test_concurrent_change_cannot_be_lost_between_comparison_and_dirty_ack(pair):
    if pair.engine.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL row-lock interleaving')
    from concurrent.futures import ThreadPoolExecutor
    from queue import Queue
    from time import monotonic,sleep
    seed(pair,amount=1)
    finish(pair)
    with pair.engine.begin() as connection:
        connection.execute(update(rm.cells).where(rm.cells.c.scope_type==results.SCOPE).values(
            metrics_json='{"objects":2,"unexpected_failed":2}'))
    pids=Queue()
    def producer():
        with pair.engine.begin() as connection:
            pids.put(connection.scalar(text('SELECT pg_backend_pid()')))
            connection.execute(update(rm.cells).where(rm.cells.c.tenant_id==pair.right,
                rm.cells.c.scope_type==results.SCOPE).values(metrics_json='{"objects":3,"unexpected_failed":3}'))
    pending=[]
    with ThreadPoolExecutor(max_workers=1) as pool:
        with pair.engine.begin() as connection:
            assert rm._lock(connection)
            def before_ack(_c,_cu,statement,*_):
                if not pending and statement.lower().startswith('delete from console_batch_validation_dirty'):
                    pending.append(pool.submit(producer))
                    pid=pids.get(timeout=5)
                    deadline=monotonic()+5
                    while monotonic()<deadline:
                        wait=connection.scalar(text('SELECT wait_event_type FROM pg_stat_activity WHERE pid=:pid'),dict(pid=pid))
                        if wait=='Lock':return
                        connection.execute(text('SELECT pg_stat_clear_snapshot()'))
                        sleep(.01)
                    pytest.fail('Concurrent invalidation never reached the held dirty-key row lock')
            event.listen(connection,'before_cursor_execute',before_ack)
            try:
                assert batch.advance(connection,pair.job,2)==1
            finally:
                event.remove(connection,'before_cursor_execute',before_ack)
        assert len(pending)==1
        pending[0].result(timeout=5)
    with pair.engine.connect() as connection:
        assert batch.pending(connection,pair.job)
        assert list(connection.scalars(select(batch.dirty.c.attempt_id)))==[1]
    advance(pair,turns=2)
    with pair.engine.connect() as connection:
        assert connection.scalar(select(batch.dirty.c.error_code))=='CONTENT_MISMATCH'
