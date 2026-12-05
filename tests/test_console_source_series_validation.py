"""Historical throughput attempts are scoped, tracked and never GET work."""
import time

import pytest
from sqlalchemy import event,select,text,update

from app import console_read_models as rm,console_generation_context as context
from app import console_generation_validation as validation,console_report_validation_tracking as base_tracking
from app import console_source_series_validation as comparison
from test_console_source_series_generation import (model as producer_model,replay_model,input_model,base_model,
    context_model,frame_model,receipt_model,pricing_postgres,root,point,policy,values)


@pytest.fixture
def db(producer_model):
    with root(producer_model) as (connection,current):
        validation.install(connection)
        comparison.publication.signing.metadata.create_all(connection)
        rm._upsert(connection,comparison.publication.signing.control,dict(id=1,protocol=1,
            generation='c'*32,signing_key='d'*64),('id',),('protocol','generation','signing_key'))
        connection.execute(base_tracking.control.insert().values(id=1,protocol=1,generation='a'*32))
        with context.candidate():target=rm.state(connection)
        connection.execute(rm.generation_rebuild.jobs.insert().values(**values(rm.generation_rebuild.jobs,id=1,
            execution_id='e'*32,active_tenant=current['tenant_id'],active_generation=current['generation'],
            candidate_tenant=target['tenant_id'],state='VALIDATING')))
        validation.prepare(connection,'e'*32)
        assert comparison.install(connection)
    return producer_model


def job(connection):return rm.generation_rebuild.current(connection)


def drive(engine,*,until='MATCH',limit=5):
    for tick in range(4000):
        with root(engine) as (connection,current):
            connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+2)
            used=comparison.advance(connection,job(connection),limit)
            assert 0<=used<=limit
            row=connection.execute(select(validation.checks).where(*comparison._check_key(job(connection),1))).mappings().first()
            if row and row['status']==until and (until!='MATCH' or comparison.fence(connection,job(connection)) is None):
                return dict(row)
            assert row is None or row['status']!='ERROR',dict(row) if row else None
        if engine.dialect.name=='postgresql' and tick%100==0:engine.dispose()
    pytest.fail('Scoped throughput validation did not finish')


def prepared(engine,monkeypatch,*,state='DISABLED',revision=1):
    original=point(engine,monkeypatch,1000)
    policy(engine,original,state=state,revision=revision)
    return original


def test_scoped_writer_reconstructs_and_matches_after_own_parent_triggers(db,monkeypatch):
    original=prepared(db,monkeypatch)
    match=drive(db)
    assert match['active_hash']==match['candidate_hash'] and match['attempts']>0
    with root(db) as (connection,current):
        assert comparison.fence(connection,job(connection)) is None
        with context.candidate():target=rm.state(connection)
        pair=comparison.producer._read(connection,target,1)
        assert pair['state']=='DONE' and pair['parent_count']==3
        assert not comparison.producer.replay.protects(connection,current,original)


def test_policy_change_invalidates_only_that_source_then_rebuilds_and_releases_old_attempt(db,monkeypatch):
    prepared(db,monkeypatch);drive(db)
    with root(db) as (connection,current):
        connection.execute(validation.checks.insert().values(execution_id='e'*32,scope_type=comparison.SCOPE,scope_id=2,
            status='MATCH',attempts=7,retry_at=rm.now(),active_hash='x',candidate_hash='x'))
        connection.execute(update(validation.control).values(state='READY',seed_phase='DONE',ready_at=rm.now()))
        connection.execute(update(rm.generation_rebuild.jobs).values(state='READY'))
        connection.execute(update(comparison.producer.driver.jobs).where(
            comparison.producer.driver.jobs.c.tenant_id==current['tenant_id']).values(state='DIRTY',enabled=True,desired_revision=2))
        rows={row.scope_id:row for row in connection.execute(select(validation.checks).where(validation.checks.c.scope_type==comparison.SCOPE))}
        assert rows[1].status=='PENDING' and rows[1].attempts==0
        assert rows[2].status=='MATCH' and rows[2].attempts==7
        assert comparison.fence(connection,job(connection))=='SOURCE_SERIES_COMPARISON_PENDING'
    drive(db)


def test_coalesced_dirty_revision_does_not_invalidate_a_still_stale_point_or_heartbeat(db,monkeypatch):
    prepared(db,monkeypatch,state='DIRTY',revision=2);before=drive(db)
    with root(db) as (connection,current):
        table=comparison.producer.driver.jobs
        connection.execute(update(table).where(table.c.tenant_id==current['tenant_id']).values(
            desired_revision=3,last_served=99,cleanup_cursor_json='[0]'))
        after=connection.execute(select(validation.checks).where(*comparison._check_key(job(connection),1))).mappings().one()
        assert dict(after)==before
        assert comparison.fence(connection,job(connection)) is None


def test_parent_change_after_match_invalidates_its_source(db,monkeypatch):
    prepared(db,monkeypatch);drive(db)
    with root(db) as (connection,current):
        table=comparison.producer.driver.parents
        connection.execute(update(table).where(table.c.tenant_id==current['tenant_id'],table.c.resolution==180).values(checksum='f'*64))
        row=connection.execute(select(validation.checks).where(*comparison._check_key(job(connection),1))).mappings().one()
        assert row['status']=='PENDING' and row['attempts']==0
        assert comparison.fence(connection,job(connection))=='SOURCE_SERIES_COMPARISON_PENDING'


def test_signature_metadata_change_after_match_invalidates_candidate_without_body_change(db,monkeypatch):
    prepared(db,monkeypatch);drive(db)
    with root(db) as (connection,current):
        with context.candidate():target=rm.state(connection)
        table=comparison.producer.driver.parents
        before=dict(connection.execute(select(table).where(table.c.tenant_id==target['tenant_id'],table.c.resolution==180)).mappings().one())
        assert before['signature'] is not None
        connection.execute(update(table).where(table.c.tenant_id==target['tenant_id'],table.c.resolution==180)
            .values(published_version=before['published_version']+1))
        row=connection.execute(select(validation.checks).where(*comparison._check_key(job(connection),1))).mappings().one()
        assert row['status']=='PENDING' and row['attempts']==0
        assert comparison.fence(connection,job(connection))=='SOURCE_SERIES_COMPARISON_PENDING'
        after=connection.execute(select(table).where(table.c.tenant_id==target['tenant_id'],table.c.resolution==180)).mappings().one()
        assert after['payload_json']==before['payload_json'] and after['checksum']==before['checksum']
        from app import console_source_series_publication as signed
        with pytest.raises(rm.ProjectionUnavailable):signed.verify(connection,target,after)


def test_fence_is_readonly_metadata_and_requires_no_writer_budget(db,monkeypatch):
    prepared(db,monkeypatch);drive(db)
    queries=[]
    def record(_c,_cu,sql,*_a):queries.append(sql.lstrip().lower())
    event.listen(db,'before_cursor_execute',record)
    try:
        with db.connect() as connection:
            transaction=connection.begin()
            if db.dialect.name=='postgresql':connection.exec_driver_sql('SET TRANSACTION READ ONLY')
            connection.info.pop('console_projection_budget',None)
            assert comparison.fence(connection,job(connection)) is None
            transaction.rollback()
    finally:event.remove(db,'before_cursor_execute',record)
    assert not any(sql.startswith(('insert ','update ','delete ')) for sql in queries)
    assert not any('payload_json' in sql or ' from objects ' in sql for sql in queries)


def test_match_and_done_rollback_together_if_final_deadline_expires(db,monkeypatch):
    prepared(db,monkeypatch)
    result=comparison._result
    def expired(connection,*args,**kwargs):
        result(connection,*args,**kwargs)
        if args[2]=='MATCH':connection.info['console_projection_budget']=(connection.get_transaction(),0)
    monkeypatch.setattr(comparison,'_result',expired)
    for _ in range(4000):
        with root(db) as (connection,current):
            comparison.advance(connection,job(connection),5)
            budget=connection.info.get('console_projection_budget')
            if budget and budget[1]==0:
                row=connection.execute(select(validation.checks).where(*comparison._check_key(job(connection),1))).mappings().one()
                with context.candidate():target=rm.state(connection)
                assert row['status']=='PENDING'
                assert comparison.producer._read(connection,target,1)['state']!='DONE'
                break
    else:pytest.fail('Final MATCH boundary was not reached')
    monkeypatch.setattr(comparison,'_result',result);drive(db)


def test_candidate_dirty_counter_can_coalesce_while_frozen_matrix_is_verified(db,monkeypatch):
    prepared(db,monkeypatch,state='DIRTY',revision=2)
    for _ in range(4000):
        with root(db) as (connection,current):
            comparison.advance(connection,job(connection),1)
            with context.candidate():target=rm.state(connection)
            pair=comparison.producer._read(connection,target,1)
            if pair and pair['state']=='VERIFY':break
    else:pytest.fail('Candidate did not reach its final verification')
    with root(db) as (connection,current):
        table=comparison.producer.driver.jobs
        connection.execute(update(table).where(table.c.tenant_id==target['tenant_id']).values(desired_revision=target['version']+10))
    drive(db)


def test_repaired_tracking_gap_requeues_old_match_before_reusing_proof(db,monkeypatch):
    prepared(db,monkeypatch);before=drive(db)
    with root(db) as (connection,current):
        witness=comparison.fingerprint(connection)
        _family,table,name,operation,_state=next(value for value in comparison._states(connection) if value[0]=='parents')
        connection.execute(text(f'DROP TRIGGER {name} ON {table.name}' if db.dialect.name=='postgresql' else f'DROP TRIGGER {name}_{operation}'))
        assert comparison.fence(connection,job(connection))=='SOURCE_SERIES_TRACKING_PENDING'
        assert comparison.install(connection)
        assert comparison.fingerprint(connection)!=witness
        assert comparison.fence(connection,job(connection))=='SOURCE_SERIES_POLICY_PENDING'
    after=drive(db)
    assert after['active_hash']!=before['active_hash']


def test_unknown_head_protocol_closes_gate_without_rewriting_it_or_failing_active_work(db,monkeypatch):
    prepared(db,monkeypatch);drive(db)
    with root(db) as (connection,current):
        connection.execute(update(comparison.heads).values(protocol=999))
        before=list(connection.execute(select(comparison.heads)))
        assert comparison.fence(connection,job(connection))=='SOURCE_SERIES_POLICY_PENDING'
        assert comparison.advance(connection,job(connection),5)==0
        assert list(connection.execute(select(comparison.heads)))==before


def test_parent_moved_out_of_both_namespaces_invalidates_ready_control(db,monkeypatch):
    prepared(db,monkeypatch);drive(db)
    with root(db) as (connection,current):
        connection.execute(update(validation.control).values(state='READY',ready_at=rm.now()))
        connection.execute(update(rm.generation_rebuild.jobs).values(state='READY'))
        table=comparison.producer.driver.parents
        connection.execute(update(table).where(table.c.tenant_id==current['tenant_id'],table.c.resolution==180).values(tenant_id='unrelated'))
        assert connection.scalar(select(validation.control.c.state))=='VALIDATING'
        assert connection.scalar(select(rm.generation_rebuild.jobs.c.state))=='VALIDATING'
        assert connection.scalar(select(validation.checks.c.attempts).where(*comparison._check_key(job(connection),1)))==0


def test_unknown_global_tracking_protocol_is_preserved_and_keeps_gate_closed(db,monkeypatch):
    prepared(db,monkeypatch);drive(db)
    with root(db) as (connection,current):
        connection.execute(update(comparison.tracking).values(protocol=999))
        before=list(connection.execute(select(comparison.tracking)))
        assert comparison.fence(connection,job(connection))=='SOURCE_SERIES_TRACKING_PENDING'
        assert comparison.advance(connection,job(connection),5)==0
        assert not comparison.install(connection)
        assert list(connection.execute(select(comparison.tracking)))==before


def test_unknown_inbox_status_is_not_treated_as_a_successful_comparison(db,monkeypatch):
    prepared(db,monkeypatch);drive(db)
    with root(db) as (connection,current):
        connection.execute(update(validation.checks).where(*comparison._check_key(job(connection),1)).values(status='FUTURE'))
        connection.execute(update(comparison.heads).values(service_turn=0))
        assert comparison.fence(connection,job(connection))=='SOURCE_SERIES_COMPARISON_PENDING'
        assert comparison.advance(connection,job(connection),5)==1
        assert connection.scalar(select(validation.checks.c.status).where(*comparison._check_key(job(connection),1)))=='FUTURE'


def test_postgres_foreign_invalidation_waits_for_scoped_lock_and_is_not_erased_by_own_writes(db,monkeypatch):
    if db.dialect.name!='postgresql':pytest.skip('Real PostgreSQL scoped row lock')
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    prepared(db,monkeypatch)
    submitted=Event();future=[]
    def mutate(tenant):
        with db.begin() as other:
            other.execute(text("SET LOCAL lock_timeout='5s'"))
            submitted.set()
            table=comparison.producer.driver.parents
            other.execute(update(table).where(table.c.tenant_id==tenant,table.c.resolution==24).values(checksum='f'*64))
    with ThreadPoolExecutor(max_workers=1) as pool:
        for _ in range(4000):
            with root(db) as (connection,current):
                connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+2)
                def record(_c,_cu,sql,*_a):
                    if not future and sql.lower().startswith('insert into console_source_series_parents '):
                        future.append(pool.submit(mutate,current['tenant_id']))
                        assert submitted.wait(1)
                        time.sleep(.1)
                        assert not future[0].done()
                event.listen(connection,'after_cursor_execute',record)
                try:comparison.advance(connection,job(connection),5)
                finally:event.remove(connection,'after_cursor_execute',record)
            if future:break
        else:pytest.fail('Candidate parent publication was never reached')
        future[0].result(timeout=10)
    with root(db) as (connection,current):
        row=connection.execute(select(validation.checks).where(*comparison._check_key(job(connection),1))).mappings().one()
        assert row['attempts']==0 and row['status']=='PENDING'
        assert comparison.fence(connection,job(connection))=='SOURCE_SERIES_COMPARISON_PENDING'


def test_postgres_metadata_fence_and_service_use_natural_indexes_among_ten_thousand_matches(db,monkeypatch):
    if db.dialect.name!='postgresql':pytest.skip('Natural PostgreSQL proof-index plans')
    prepared(db,monkeypatch);drive(db)
    with root(db) as (connection,current):
        sample=dict(connection.execute(select(validation.checks).where(*comparison._check_key(job(connection),1))).mappings().one())
        connection.execute(validation.checks.insert(),[dict(sample,scope_id=identity) for identity in range(2,10002)])
        connection.execute(validation.checks.insert().values(**dict(sample,scope_id=10002,status='FUTURE')))
        connection.exec_driver_sql('ANALYZE console_generation_validation_checks')
        queries=[]
        def record(_c,_cu,sql,parameters,*_a):
            if "status != 'MATCH'" in sql:queries.append((sql,parameters))
        event.listen(connection,'before_cursor_execute',record)
        try:assert comparison.fence(connection,job(connection))=='SOURCE_SERIES_COMPARISON_PENDING'
        finally:event.remove(connection,'before_cursor_execute',record)
        assert len(queries)==1
        sql,parameters=queries[0]
        plan=connection.exec_driver_sql('EXPLAIN (FORMAT JSON) '+sql,parameters).scalar_one()
        import json
        encoded=json.dumps(plan)
        assert 'ix_console_validation_unmatched' in encoded and 'Seq Scan' not in encoded and 'Sort' not in encoded
        connection.execute(update(validation.checks).where(*comparison._check_key(job(connection),10002)).values(status='ERROR'))
        with context.candidate():target=rm.state(connection)
        head=comparison._head(connection,target,job(connection));queries=[]
        def service(_c,_cu,sql,parameters,*_a):queries.append((sql,parameters))
        event.listen(connection,'before_cursor_execute',service)
        try:assert comparison._next(connection,target,job(connection),head)['scope_id']==10002
        finally:event.remove(connection,'before_cursor_execute',service)
        # job(connection) adds one fixed-PK metadata read; service takes one
        # unmatched PK, never post-filters many rows of another status class.
        selected=[item for item in queries if 'from console_generation_validation_checks' in item[0].lower()]
        assert len(selected)==1
        for sql,parameters in selected:
            plan=json.dumps(connection.exec_driver_sql('EXPLAIN (FORMAT JSON) '+sql,parameters).scalar_one())
            assert 'ix_console_validation_unmatched' in plan and 'Seq Scan' not in plan and 'Sort' not in plan


def test_another_source_completes_while_the_first_matrix_is_still_reconstructing(db,monkeypatch):
    prepared(db,monkeypatch)
    with root(db) as (connection,current):
        table=comparison.producer.driver.jobs
        sample=dict(comparison.producer.driver._row(connection,current,1))
        connection.execute(table.insert().values(**dict(sample,source_id=2,generation=None,last_generation=None,captured_revision=None)))
    for _ in range(500):
        with root(db) as (connection,current):
            assert 0<=comparison.advance(connection,job(connection),1)<=1
            rows={row.scope_id:row for row in connection.execute(select(validation.checks).where(*comparison._check_key(job(connection))))}
            if 2 in rows and rows[2].status=='MATCH':
                assert rows[1].status!='MATCH'
                break
    else:pytest.fail('A healthy independent source was starved by the first matrix')


def test_key_rotation_closes_old_policy_until_a_new_witness_is_proved(db,monkeypatch):
    prepared(db,monkeypatch);before=drive(db)
    with root(db) as (connection,current):
        connection.execute(update(comparison.publication.signing.control).where(comparison.publication.signing.control.c.id==1)
            .values(generation='f'*32))
        assert comparison.fence(connection,job(connection))=='SOURCE_SERIES_POLICY_PENDING'
    after=drive(db)
    assert after['active_hash']!=before['active_hash']
