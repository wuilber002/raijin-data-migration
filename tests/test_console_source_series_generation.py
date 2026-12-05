"""Recompute historical resolution matrices, including mixed input points."""
import hashlib
import json
import time
from datetime import timedelta

import pytest
from sqlalchemy import delete,event,select,update

from app import console_read_models as rm,console_generation_context as context
from app import console_source_series_generation as comparison,console_source_series_driver as driver
from app import console_source_series_replay as replay,console_source_series_inputs as capture
from test_console_source_series_replay import (model as replay_model,input_model,base_model,context_model,
    frame_model,receipt_model,pricing_postgres,root,seed,seal,segment,payload,mutate,AT)
from test_console_source_series import native
from test_console_source_completion_retention import row as values


@pytest.fixture
def model(replay_model):
    with root(replay_model) as (connection,current):
        comparison.metadata.create_all(connection)
        rm.generation_rebuild.metadata.create_all(connection)
        from app import console_source_completion_publication as publication
        publication.signing.metadata.create_all(connection)
        connection.execute(publication.signing.control.insert().values(id=1,protocol=1,generation='c'*32,signing_key='d'*64))
    return replay_model


def point(engine,monkeypatch,rate,*,revision=1,resolutions=(24,180,360)):
    with root(engine) as (connection,current):
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(version=revision))
    data={1:dict(observed_at=AT,aggregate_mbps=rate,active_workers=2)}
    generation=seed(engine,{1:segment()},data,limit=1500)
    seal(engine,generation)
    with root(engine) as (connection,current):
        header=capture._get(connection,current,generation)
        for resolution in resolutions:
            raw=rm.dumps(native(monkeypatch,{1:segment()},data,resolution,limit=1500))
            connection.execute(driver.parents.insert().values(tenant_id=current['tenant_id'],source_id=1,resolution=resolution,
                protocol=driver.VERSION,root_generation=current['generation'],generation=generation,input_revision=revision,
                sampled_at=header['sampled_at'],computed_at=rm.now(),payload_json=raw,checksum=hashlib.sha256(raw.encode('ascii')).hexdigest()))
    return generation


def policy(engine,last,*,state='DISABLED',revision=1,captured=1):
    with root(engine) as (connection,current):
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(version=revision))
        connection.execute(driver.jobs.insert().values(tenant_id=current['tenant_id'],source_id=1,protocol=driver.VERSION,
            root_generation=current['generation'],enabled=state!='DISABLED',state=state,desired_revision=revision,
            captured_revision=captured,generation=None,last_generation=last,resolution=360,cleanup_cursor_json='[]',
            last_served=0,failures=3 if state=='BLOCKED' else 0,error_code='BLOCKED_TEST' if state=='BLOCKED' else None,
            retry_at=AT if state=='BLOCKED' else None))


def request(engine):
    with root(engine) as (connection,current):comparison.request(connection,current,1,'e'*32)


def drive(engine,*,until='DONE',limit=1):
    for tick in range(6000):
        with root(engine) as (connection,current):
            connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+2)
            used=comparison.advance(connection,current,1,limit=limit)
            assert 0<=used<=limit
            with context.candidate():target=rm.state(connection)
            row=comparison._read(connection,target,1)
            if row is None or row['state']==until:return row
        if engine.dialect.name=='postgresql' and tick%100==0:engine.dispose()
    pytest.fail('Throughput matrix reconstruction did not finish')


@pytest.mark.parametrize('state',['DISABLED','BLOCKED','DIRTY'])
def test_mixed_historical_points_reconstruct_each_resolution_and_preserve_policy_and_gap(model,monkeypatch,state):
    first=point(model,monkeypatch,500,resolutions=(24,))
    second=point(model,monkeypatch,1200,revision=2,resolutions=(180,360))
    policy(model,first,state=state,revision=3,captured=2)
    with root(model) as (connection,current):
        before=list(connection.execute(select(driver.parents).order_by(driver.parents.c.resolution)).mappings())
        # New/current applied history must not leak into either frozen point.
        mutate(connection,current,capture.KINDS[0],1,None)
        mutate(connection,current,capture.KINDS[1],1,payload(capture.KINDS[1],1,observed_at=AT,aggregate_mbps=9.,active_workers=1))
    request(model)
    queries=[]
    def record(_c,_cu,sql,*_a):queries.append(' '.join(sql.lower().split()))
    event.listen(model,'before_cursor_execute',record)
    try:result=drive(model)
    finally:event.remove(model,'before_cursor_execute',record)
    assert result['parent_count']==3
    with root(model) as (connection,current):
        with context.candidate():target=rm.state(connection)
        after=list(connection.execute(select(driver.parents).where(driver.parents.c.tenant_id==target['tenant_id'])
            .order_by(driver.parents.c.resolution)).mappings())
        assert [row['payload_json'] for row in after]==[row['payload_json'] for row in before]
        assert [row['sampled_at'] for row in after]==[row['sampled_at'] for row in before]
        assert after[0]['generation']!=after[1]['generation'] and after[1]['generation']==after[2]['generation']
        carried=driver._row(connection,target,1)
        assert carried['state']==state and carried['enabled'] is (state!='DISABLED')
        assert carried['desired_revision']>carried['captured_revision']
        assert all(row['input_revision']<carried['desired_revision'] for row in after)
        if state=='BLOCKED':
            assert carried['failures']==3 and carried['error_code']=='BLOCKED_TEST'
            assert comparison.series.windows._time(carried['retry_at'])==AT
        assert carried['last_generation']==after[0]['generation']
        assert not replay.protects(connection,current,first) and not replay.protects(connection,current,second)
        assert connection.execute(select(comparison.series.events)).first() is None
    assert not any(' from '+name+' ' in sql for sql in queries for name in (
        'objects','transfer_queue_items','transfer_lane_segments','transfer_lane_measurements',
        'console_read_contributions','console_completion_membership'))


def test_current_matrix_reconstructs_all_337_resolutions_without_copying_parent_bodies(model,monkeypatch):
    original=point(model,monkeypatch,1000,resolutions=range(24,361))
    policy(model,original,state='CURRENT')
    request(model);row=drive(model,limit=100)
    assert row['parent_count']==337
    with root(model) as (connection,current):
        with context.candidate():target=rm.state(connection)
        parents=list(connection.execute(select(driver.parents).where(driver.parents.c.tenant_id==target['tenant_id'])).mappings())
        assert {parent['resolution'] for parent in parents}==set(range(24,361))
        carried=driver._row(connection,target,1)
        assert carried['state']=='CURRENT' and carried['desired_revision']==carried['captured_revision']
        assert all(parent['generation']==carried['last_generation'] and parent['generation']!=original
            and parent['input_revision']==carried['desired_revision'] for parent in parents)
        assert driver.generation_fence(connection,dict(state='VALIDATING',active_tenant=current['tenant_id'],
            candidate_tenant=target['tenant_id']))=='SOURCE_SERIES_GENERATION_PENDING'


def test_kernel_mismatch_cannot_publish_old_parent_as_candidate_answer(model,monkeypatch):
    original=point(model,monkeypatch,1000,resolutions=(24,))
    policy(model,original);request(model)
    drive(model,until='MATRIX')
    compute=comparison.series.result
    monkeypatch.setattr(comparison.series,'result',lambda *a,**k:dict(compute(*a,**k),limit_mbps=999))
    with pytest.raises(ValueError,match='MATRIX_MISMATCH'):drive(model)
    with root(model) as (connection,current):
        with context.candidate():target=rm.state(connection)
        assert connection.execute(select(driver.parents).where(driver.parents.c.tenant_id==target['tenant_id'])).first() is None
        assert replay.protects(connection,current,original)


def test_snapshot_without_policy_or_missing_current_resolution_is_never_empty_success(model,monkeypatch):
    original=point(model,monkeypatch,1000,resolutions=(24,))
    policy(model,original,state='CURRENT');request(model)
    with pytest.raises(ValueError,match='incomplete'):drive(model)
    with root(model) as (connection,current):
        with context.candidate():target=rm.state(connection)
        assert comparison._read(connection,target,1)['state']!='DONE'


def test_cancel_releases_original_pins_and_retires_only_owned_candidate_points_in_paid_pages(model,monkeypatch):
    original=point(model,monkeypatch,1000)
    policy(model,original);request(model);drive(model,until='VERIFY')
    with root(model) as (connection,current):
        with context.candidate():target=rm.state(connection)
        owned=list(connection.scalars(select(comparison.points.c.point)))
        comparison.cancel(connection,current,1)
    assert drive(model) is None
    with root(model) as (connection,current):
        assert not replay.protects(connection,current,original)
        assert driver._row(connection,target,1) is None
        assert connection.execute(select(driver.parents).where(driver.parents.c.tenant_id==target['tenant_id'])).first() is None
        assert set(connection.scalars(select(driver.retired.c.generation)))==set(owned)
        assert connection.execute(select(comparison.points)).first() is None
        assert connection.execute(select(comparison.references)).first() is None


def test_deadline_after_candidate_parent_write_rolls_back_publication_and_reference_cursor(model,monkeypatch):
    original=point(model,monkeypatch,1000,resolutions=(24,))
    policy(model,original);request(model);drive(model,until='MATRIX')
    with root(model) as (connection,current):
        with context.candidate():version_before=rm.state(connection)['version']
    active=[]
    def expired(_c,_cu,sql,*_a):
        if sql.lower().startswith('insert into console_source_series_parents '):
            active[0].info['console_projection_budget']=(active[0].get_transaction(),0)
    for _ in range(100):
        with root(model) as (connection,current):
            active[:]=[connection]
            event.listen(connection,'after_cursor_execute',expired)
            try:
                try:comparison.advance(connection,current,1,limit=1)
                except rm.ProjectionUnavailable:break
            finally:event.remove(connection,'after_cursor_execute',expired)
    else:pytest.fail('Candidate publication was never reached')
    with root(model) as (connection,current):
        with context.candidate():target=rm.state(connection)
        assert target['version']==version_before
        assert connection.execute(select(driver.parents).where(driver.parents.c.tenant_id==target['tenant_id'])).first() is None
        assert connection.scalar(select(comparison.references.c.state))=='FROZEN'
    drive(model)


def test_exact_source_hold_allows_other_sources_and_inflight_points_and_ends_with_rebuild(model):
    policy(model,None,state='DIRTY')
    request(model)
    with root(model) as (connection,current):
        other=dict(driver._row(connection,current,1),source_id=2,last_served=1)
        connection.execute(driver.jobs.insert().values(**other))
        with context.candidate():target=rm.state(connection)
        connection.execute(rm.generation_rebuild.jobs.insert().values(**values(rm.generation_rebuild.jobs,id=1,
            execution_id='e'*32,active_tenant=current['tenant_id'],active_generation=current['generation'],
            candidate_tenant=target['tenant_id'],state='VALIDATING')))
        held=driver._next(connection,current)
        assert held['source_id']==1
        assert driver._advance(connection,current,held,1)==1
        assert driver._next(connection,current)['source_id']==2
        pending=capture.begin(connection,current,1)
        connection.execute(update(driver.jobs).where(driver.jobs.c.tenant_id==current['tenant_id'],driver.jobs.c.source_id==1)
            .values(state='CAPTURING',generation=pending['generation']))
        running=driver._row(connection,current,1)
        assert driver._advance(connection,current,running,1)==1  # Finite work is not frozen.
        connection.execute(update(driver.jobs).where(driver.jobs.c.tenant_id==current['tenant_id'],driver.jobs.c.source_id==1)
            .values(state='DIRTY',generation=None))
        connection.execute(update(rm.generation_rebuild.jobs).values(state='CANCELLED'))
        assert not connection.scalar(select(comparison.hold_expression(current,1)))


def test_policy_only_waiting_for_first_capture_is_not_invented_as_an_empty_parent(model):
    policy(model,None,state='DIRTY',captured=None)
    request(model);drive(model)
    with root(model) as (connection,current):
        with context.candidate():target=rm.state(connection)
        owner=driver._row(connection,target,1)
        assert owner['state']=='DIRTY' and owner['last_generation'] is None and owner['captured_revision'] is None
        assert connection.execute(select(driver.parents).where(driver.parents.c.tenant_id==target['tenant_id'])).first() is None


def test_future_pair_protocol_is_preserved_and_not_reinterpreted_as_a_new_request(model):
    request(model)
    with root(model) as (connection,current):
        connection.execute(update(comparison.pairs).values(protocol=999))
        before=list(connection.execute(select(comparison.pairs)))
        with pytest.raises(ValueError,match='Unknown'):comparison.advance(connection,current,1,limit=1)
        with pytest.raises(ValueError,match='Unknown'):comparison.request(connection,current,1,'e'*32)
        with pytest.raises(ValueError,match='Unknown'):comparison.cancel(connection,current,1)
        assert list(connection.execute(select(comparison.pairs)))==before


def test_rebased_fresh_parent_never_claims_a_revision_newer_than_its_candidate_input(model,monkeypatch):
    original=point(model,monkeypatch,1000,resolutions=(24,))
    policy(model,original);request(model);drive(model)
    with root(model) as (connection,current):
        with context.candidate():target=rm.state(connection)
        parent=comparison._parent(connection,target,1,24)
        header=capture._get(connection,target,parent['generation'])
        assert parent['input_revision']<=header['source_version']<=target['version']


def test_first_pair_page_rolls_back_candidate_revision_input_and_pin_together(model,monkeypatch):
    original=point(model,monkeypatch,1000,resolutions=(24,))
    policy(model,original);request(model)
    begin=replay.begin
    def expired(connection,*a,**k):
        result=begin(connection,*a,**k)
        connection.info['console_projection_budget']=(connection.get_transaction(),0)
        return result
    monkeypatch.setattr(replay,'begin',expired)
    with root(model) as (connection,current):
        with context.candidate():target=rm.state(connection)
        before=dict(target)
        with pytest.raises(rm.ProjectionUnavailable):comparison.advance(connection,current,1,limit=1)
        with context.candidate():assert dict(rm.state(connection))==before
        assert comparison._read(connection,target,1)['state']=='WAITING'
        assert connection.execute(select(comparison.points)).first() is None
        assert connection.execute(select(replay.jobs)).first() is None
        assert not replay.protects(connection,current,original)
    monkeypatch.setattr(replay,'begin',begin)
    drive(model)


def test_historical_matrix_rebins_shared_inputs_exactly_and_prunes_only_temporary_events(model,monkeypatch):
    measurements={identity:dict(observed_at=AT+timedelta(seconds=identity),aggregate_mbps=float(identity*10),
        active_workers=identity%3+1) for identity in range(1,34)}
    original=seed(model,{1:segment()},measurements,limit=1500)
    seal(model,original)
    expected={}
    with root(model) as (connection,current):
        header=capture._get(connection,current,original)
        for resolution in (24,25,180,360):
            raw=rm.dumps(native(monkeypatch,{1:segment()},measurements,resolution,limit=1500))
            expected[resolution]=raw
            connection.execute(driver.parents.insert().values(tenant_id=current['tenant_id'],source_id=1,resolution=resolution,
                protocol=driver.VERSION,root_generation=current['generation'],generation=original,input_revision=1,
                sampled_at=header['sampled_at'],computed_at=rm.now(),payload_json=raw,checksum=hashlib.sha256(raw.encode('ascii')).hexdigest()))
    policy(model,original);request(model);drive(model,limit=5)
    with root(model) as (connection,current):
        with context.candidate():target=rm.state(connection)
        actual={row.resolution:row.payload_json for row in connection.execute(select(driver.parents).where(
            driver.parents.c.tenant_id==target['tenant_id']))}
        assert actual==expected and actual[24]!=actual[25]
        assert set(connection.scalars(select(comparison.series.bins.c.resolution)))=={24,25,180,360}
        assert set(connection.scalars(select(comparison.series.measurements.c.resolution)))=={24}
        assert connection.execute(select(comparison.series.events)).first() is None
