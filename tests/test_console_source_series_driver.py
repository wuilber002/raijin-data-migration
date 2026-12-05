"""Private throughput watches are paid, restartable and independent of HTTP."""
import hashlib
import json
import time
from datetime import timedelta

import pytest
from sqlalchemy import event,select,update

from app import maintenance,console_read_models as rm,console_source_series_driver as driver
from app import console_source_series as series,console_source_series_inputs as capture
from app import console_source_series_replay as replay
from app import console_source_series_generation as comparison
from test_console_source_series_inputs import (model as input_model,base_model,context_model,frame_model,
    receipt_model,pricing_postgres,root,mutate,payload,AT,segment,native,seal,drive as drive_kernel)


@pytest.fixture
def model(input_model):
    with root(input_model) as (connection,current):
        driver.metadata.create_all(connection)
        rm.source_series_reference.metadata.create_all(connection)
        replay.metadata.create_all(connection)
        comparison.metadata.create_all(connection)
        from app import console_source_completion_publication as publication
        publication.signing.metadata.create_all(connection)
        connection.execute(publication.signing.control.insert().values(id=1,protocol=1,generation='c'*32,signing_key='d'*64))
        maintenance.metadata.create_all(connection)
        rm.generation_rebuild.metadata.create_all(connection)
        mutate(connection,current,'runtime_settings',1,payload('runtime_settings',max_throughput_mbps=1000))
        mutate(connection,current,capture.KINDS[0],1,payload(capture.KINDS[0],1,**segment()))
        mutate(connection,current,capture.KINDS[1],1,payload(capture.KINDS[1],1,observed_at=AT,aggregate_mbps=1234.,active_workers=2))
    return input_model


def unit(engine,limit=100):
    with root(engine) as (connection,current):
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+2)
        used=driver.advance(connection,current,limit=limit)
        assert 0<=used<=limit
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(version=current['version']+1))
        return driver.status(connection,current,1)


def drive(engine,predicate=lambda row:row['state']=='CURRENT',limit=100,steps=4000):
    for _ in range(steps):
        state=unit(engine,limit)
        if predicate(state):return state
        assert state['state']!='BLOCKED',state
    pytest.fail('Private throughput watch did not finish: '+str(state))


def test_explicit_watch_materializes_every_supported_resolution_and_shares_only_frozen_inputs(model,monkeypatch):
    result=driver.configure(model,1)
    assert result['state']=='DIRTY' and result['generation'] is None and not result['readers_enabled']
    with root(model) as (connection,current):assert connection.execute(select(driver.parents)).first() is None
    state=drive(model,limit=1)
    with root(model) as (connection,current):
        parents=list(connection.execute(select(driver.parents).order_by(driver.parents.c.resolution)).mappings())
        assert [row['resolution'] for row in parents]==list(range(24,361))
        for row in parents:
            assert row['generation']==state['last_generation']
            assert hashlib.sha256(row['payload_json'].encode()).hexdigest()==row['checksum']
            assert json.loads(row['payload_json'])==json.loads(rm.dumps(native(monkeypatch,{1:segment()},
                {1:dict(observed_at=AT,aggregate_mbps=1234.,active_workers=2)},row['resolution'],limit=1000)))
        assert set(connection.scalars(select(series.intervals.c.resolution)))=={24}
        assert set(connection.scalars(select(series.measurements.c.resolution)))=={24}
        assert set(connection.scalars(select(series.bins.c.resolution)))=={24}
        assert list(connection.execute(select(rm.routes)))==[]


def test_change_during_capture_coalesces_then_preserves_old_parent_until_new_resolution_publishes(model):
    driver.configure(model,1)
    captured=drive(model,lambda row:row['state']=='CAPTURING',limit=1)
    with root(model) as (connection,current):
        old=capture.contexts._read_live(connection,current,capture.KINDS[1],[1])[1]
        new=payload(capture.KINDS[1],1,observed_at=AT,aggregate_mbps=321.,active_workers=1)
        driver.notify(connection,current,{(capture.KINDS[1],1):new},{(capture.KINDS[1],1):rm.dumps(old)})
        mutate(connection,current,capture.KINDS[1],1,new)
        assert driver.status(connection,current,1)['generation']==captured['generation']
    first=drive(model,lambda row:row['state']=='DIRTY' and row['last_generation'] is not None,limit=100)
    with root(model) as (connection,current):before=list(connection.execute(select(driver.parents)))
    unit(model,1)  # New point starts, no old parent is removed.
    with root(model) as (connection,current):assert list(connection.execute(select(driver.parents)))==before
    last=drive(model)
    assert last['last_generation']!=first['last_generation']
    with root(model) as (connection,current):
        row=connection.execute(select(driver.parents).where(driver.parents.c.resolution==180)).mappings().one()
        assert json.loads(row['payload_json'])['points'][0]['average_mbps']==321.


def test_postgres_retry_scheduler_uses_bounded_index_prefixes_among_ten_thousand_future_jobs(model):
    if model.dialect.name!='postgresql':pytest.skip('Natural PostgreSQL retry scheduling plan')
    driver.configure(model,1)
    with root(model) as (connection,current):
        sample=dict(driver._row(connection,current,1))
        connection.execute(driver.jobs.insert(),[dict(sample,source_id=identity,
            state=driver.LIVE[identity%len(driver.LIVE)],retry_at=rm.now()+timedelta(days=1),last_served=0)
            for identity in range(2,10002)])
        connection.execute(driver.jobs.insert().values(**dict(sample,source_id=10002,retry_at=rm.now()-timedelta(seconds=1),last_served=0)))
        connection.exec_driver_sql('ANALYZE console_source_series_subscriptions')
        queries=[]
        def record(_c,_cu,sql,parameters,*_a):queries.append((sql,parameters))
        event.listen(connection,'before_cursor_execute',record)
        try:assert driver._next(connection,current)['source_id']==1
        finally:event.remove(connection,'before_cursor_execute',record)
        assert len(queries)==1+2*len(driver.LIVE)
        for sql,parameters in queries[1:]:
            plan=connection.exec_driver_sql('EXPLAIN (FORMAT JSON) '+sql,parameters).scalar_one()
            encoded=json.dumps(plan)
            assert 'ix_source_series_subscription_retry' in encoded
            assert 'Seq Scan' not in encoded and 'Sort' not in encoded


def test_shared_input_kernel_rebins_large_history_exactly_and_does_not_recopy_packets(model,monkeypatch):
    with root(model) as (connection,current):
        for identity in range(2,34):mutate(connection,current,capture.KINDS[1],identity,payload(capture.KINDS[1],1,
            observed_at=AT+timedelta(seconds=identity),aggregate_mbps=float(identity),active_workers=identity%3+1))
        generation=capture.begin(connection,current,1)['generation']
    seal(model,generation)
    with root(model) as (connection,current):series.begin(connection,current,generation,resolution=24,input_kind='throughput')
    drive_kernel(model,generation,resolution=24)
    with root(model) as (connection,current):
        connection.execute(series.events.delete())  # Driver already prunes the previous resolution's scratch sweep.
        before=list(connection.execute(select(series.measurements)))
        series.begin(connection,current,generation,resolution=31,input_kind='throughput',base_resolution=24)
        assert list(connection.execute(select(series.measurements)))==before
    drive_kernel(model,generation,resolution=31,limit=1)
    measurements={1:dict(observed_at=AT,aggregate_mbps=1234.,active_workers=2)}
    measurements.update({identity:dict(observed_at=AT+timedelta(seconds=identity),aggregate_mbps=float(identity),
        active_workers=identity%3+1) for identity in range(2,34)})
    with root(model) as (connection,current):
        result=series.result(connection,current,generation,resolution=31)
        assert list(connection.execute(select(series.measurements)))==before
    assert result==native(monkeypatch,{1:segment()},measurements,31,limit=1000)


def test_disabled_capture_releases_its_head_without_deleting_any_published_parent(model):
    driver.configure(model,1)
    started=unit(model,1)  # Pause an open capture, not a point already sealed by the larger Root quota.
    driver.configure(model,1,enable=False)
    with root(model) as (connection,current):
        assert capture._head(connection,current)['capturing_generation'] is None
        assert capture._get(connection,current,started['generation'])['state']=='ABORTED'
        assert driver.status(connection,current,1)['state']=='DISABLED'
        assert connection.execute(select(driver.retired)).first() is not None


def test_failures_block_only_the_subscription_and_diagnostics_never_store_sensitive_errors(model,monkeypatch):
    driver.configure(model,1)
    def fail(*_a,**_kw):raise ValueError('SENSITIVE_PROVIDER_CONFIG')
    monkeypatch.setattr(capture,'begin',fail)
    for _ in range(3):
        with root(model) as (connection,current):connection.execute(update(driver.jobs).values(retry_at=None))
        unit(model)
    with root(model) as (connection,current):
        state=driver.status(connection,current,1)
        assert state['state']=='BLOCKED' and state['error_code']=='ValueError'
        assert not driver.work_pending(connection,current)


def test_retention_waits_for_parents_then_removes_only_its_point_in_paid_pages(model,monkeypatch):
    driver.configure(model,1)
    started=drive(model,lambda row:row['resolution']==25,limit=1)
    generation=started['generation']
    driver.configure(model,1,enable=False)
    clock=rm.now()+timedelta(seconds=driver.GRACE_SECONDS+1)
    monkeypatch.setattr(rm,'now',lambda:clock)
    unit(model,1)
    with root(model) as (connection,current):
        assert connection.scalar(select(driver.retired.c.error_code))=='POINT_REFERENCED'
        assert capture._get(connection,current,generation)['state']=='SEALED'
        connection.execute(driver.parents.delete())
    clock+=timedelta(seconds=31)
    for _ in range(200):
        unit(model,1)
        with root(model) as (connection,current):
            if connection.execute(select(driver.retired)).first() is None:
                for table in driver.TABLES:assert connection.execute(select(table).where(table.c.generation==generation).limit(1)).first() is None
                break
    else:pytest.fail('Paid point retirement did not finish')


def test_reserved_even_root_turn_alternates_both_source_families(model,monkeypatch):
    calls=[]
    monkeypatch.setattr(rm.source_completion_driver,'work_pending',lambda *_a:True)
    monkeypatch.setattr(driver,'work_pending',lambda *_a:True)
    monkeypatch.setattr(rm.source_completion_driver,'advance',lambda *_a,**_kw:calls.append('completion') or 1)
    monkeypatch.setattr(driver,'advance',lambda *_a,**_kw:calls.append('throughput') or 1)
    for _ in range(6):
        with root(model) as (connection,current):assert driver.shared_source_turn(connection,current,1)==1
    assert calls==['throughput','completion']*3


def test_hot_global_invalidation_advances_cursor_without_starving_capture_jobs(model,monkeypatch):
    driver.configure(model,1);driver.configure(model,2)
    for tick in range(60):
        monkeypatch.setattr(rm,'now',lambda tick=tick:AT+timedelta(seconds=tick))
        with root(model) as (connection,current):
            old=payload('runtime_settings',max_throughput_mbps=1000+tick)
            new=payload('runtime_settings',max_throughput_mbps=1001+tick)
            driver.notify(connection,current,{('runtime_settings',1):new},{('runtime_settings',1):rm.dumps(old)})
        unit(model,1)
        with root(model) as (connection,current):
            states=list(connection.execute(select(driver.jobs)).mappings())
            assert not any(row['state']=='BLOCKED' for row in states)
            if all(row['generation'] is not None for row in states):break
    else:pytest.fail('Global invalidation starved source capture')


def test_parent_and_checkpoint_rollback_together_when_deadline_expires_after_publication(model,monkeypatch):
    driver.configure(model,1)
    for _ in range(100):
        unit(model,1)
        with root(model) as (connection,current):
            row=driver._row(connection,current,1)
            if row['state']=='BUILDING' and connection.execute(select(series.jobs).where(series.jobs.c.phase=='DONE')).first():break
    else:pytest.fail('Source did not reach publication')
    original=rm._upsert
    def expire(connection,table,*args,**kwargs):
        result=original(connection,table,*args,**kwargs)
        if table is driver.parents:connection.info['console_projection_budget']=(connection.get_transaction(),0)
        return result
    monkeypatch.setattr(rm,'_upsert',expire)
    unit(model,1)
    with root(model) as (connection,current):
        assert connection.execute(select(driver.parents)).first() is None
        assert driver._row(connection,current,1)['resolution']==24


def test_generation_gate_is_readonly_and_refuses_to_discard_an_enrolled_source_policy(model):
    with root(model) as (connection,current):
        job=dict(active_tenant=current['tenant_id'],candidate_tenant='other',state='READY')
        assert driver.generation_fence(connection,job) is None
    driver.configure(model,1)
    with model.connect() as connection:
        transaction=connection.begin()
        if model.dialect.name=='postgresql':connection.exec_driver_sql('SET TRANSACTION READ ONLY')
        assert driver.generation_fence(connection,job)=='SOURCE_SERIES_GENERATION_PENDING'
        transaction.rollback()


def test_reserved_source_share_does_not_alias_or_starve_old_power_of_two_families(model):
    stolen=[]
    for slot in range(1,97):
        with root(model) as (connection,current):
            stolen.append(driver.reserve_source_turn(connection,current))
    assert stolen==[True,False,False]*32
    # Existing /16 archive, /32 failure and /64 geometry opportunities all
    # keep work, unlike an alternating cursor that permanently steals /16.
    for modulus,offset in ((2,1),(4,2),(8,4)):
        opportunities=[stolen[index-1] for index in range(1,97) if index%modulus==offset]
        assert any(opportunities) and not all(opportunities)


def test_deadline_between_paid_pages_keeps_prior_progress_without_failing_the_root(model,monkeypatch):
    driver.configure(model,1)
    original=driver._advance_one;calls=[]
    def boundary(connection,*args,**kwargs):
        calls.append(1)
        if len(calls)==2:
            connection.info['console_projection_budget']=(connection.get_transaction(),0)
            raise rm.ProjectionUnavailable('Deadline before next page entry')
        return original(connection,*args,**kwargs)
    monkeypatch.setattr(driver,'_advance_one',boundary)
    with root(model) as (connection,current):
        assert driver.advance(connection,current,limit=2)==1
        row=driver._row(connection,current,1)
        assert row['state']=='CAPTURING' and row['failures']==0
        assert capture._get(connection,current,row['generation'])['state']=='CAPTURING'
        assert connection.execute(select(driver.parents)).first() is None


def test_wrong_source_capture_is_not_aborted_by_pause_or_failure_recovery(model):
    driver.configure(model,1)
    with root(model) as (connection,current):
        point=capture.begin(connection,current,2)
        connection.execute(update(driver.jobs).where(driver.jobs.c.source_id==1).values(
            state='CAPTURING',generation=point['generation'],captured_revision=current['version']))
    with pytest.raises(rm.ProjectionUnavailable):driver.configure(model,1,enable=False)
    for _ in range(3):
        with root(model) as (connection,current):connection.execute(update(driver.jobs).values(retry_at=None))
        unit(model,1)
    with root(model) as (connection,current):
        assert capture._get(connection,current,point['generation'])['state']=='CAPTURING'
        assert capture._head(connection,current)['capturing_generation']==point['generation']
        assert driver.status(connection,current,1)['state']=='BLOCKED'


def test_status_and_diagnostics_are_readonly_metadata_without_starting_the_queued_point(model):
    driver.configure(model,1)
    statements=[]
    def record(_c,_cu,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(model,'before_cursor_execute',record)
    try:
        with model.connect() as connection:
            transaction=connection.begin()
            if model.dialect.name=='postgresql':connection.exec_driver_sql('SET TRANSACTION READ ONLY')
            current=rm.state(connection)
            assert driver.status(connection,current,1)['state']=='DIRTY'
            assert driver.diagnostics(connection,current)['subscriptions']['items'][0]['state']=='DIRTY'
            assert connection.execute(select(capture.jobs)).first() is None
            transaction.rollback()
    finally:event.remove(model,'before_cursor_execute',record)
    assert not any(sql.startswith(('insert ','update ','delete ')) for sql in statements)
    assert not any(token in sql for sql in statements for token in ('payload_json','count(','sum(',
        ' from console_source_series_input_rows ',' from console_source_series_bins '))


@pytest.mark.parametrize('protocol,signature_protocol',[(999,None),(driver.VERSION,999)])
def test_future_parent_is_not_overwritten_when_rebuilding_the_same_resolution(model,protocol,signature_protocol):
    driver.configure(model,1);started=unit(model,1)
    with root(model) as (connection,current):
        point=capture._get(connection,current,started['generation'])
        connection.execute(driver.parents.insert().values(tenant_id=current['tenant_id'],source_id=1,resolution=24,
            protocol=protocol,signature_protocol=signature_protocol,
            root_generation=current['generation'],generation=point['generation'],input_revision=1,
            sampled_at=AT,computed_at=AT,payload_json='FUTURE_PARENT_MUST_SURVIVE',checksum='f'*64))
        before=list(connection.execute(select(driver.parents)))
    for _ in range(20):
        with root(model) as (connection,current):connection.execute(update(driver.jobs).values(retry_at=None))
        state=unit(model,100)
        if state['state']=='BLOCKED':break
    else:pytest.fail('Incompatible parent was not blocked')
    with root(model) as (connection,current):assert list(connection.execute(select(driver.parents)))==before
