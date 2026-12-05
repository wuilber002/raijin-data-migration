"""Source generation comparisons run paid pages, not copied DTO approvals."""
import time

import pytest
from sqlalchemy import delete,select,update

from app import console_read_models as rm,console_generation_context as scope
from app import console_generation_validation as validation,console_source_generation as comparison
from app import console_source_completion_publication as publication,console_source_completion_watch as watch
from app import console_source_completion_replay as replay
from test_console_source_completion_document import (model,base_model,context_model,frame_model,receipt_model,
    pricing_postgres,root,seed,finish,AT)
from test_console_source_completion_replay import prepared
from test_console_source_completion_retention import row


@pytest.fixture
def db(model):
    old,unused=prepared(model)
    with root(model) as (connection,current):
        replay.release(connection,current,unused,cancel=True)
        publication.signing.metadata.create_all(connection)
        connection.execute(publication.signing.control.insert().values(id=1,protocol=1,generation='c'*32,signing_key='d'*64))
        connection.execute(watch.policies.insert().values(tenant_id=current['tenant_id'],source_id=1,protocol=1,
            root_generation=current['generation'],enabled=True,state='CURRENT',desired_revision=1,captured_revision=1,
            last_revision=1,last_generation=old,max_text_bytes=1000000,last_served=0,failures=0))
        connection.execute(watch.dependencies.insert().values(tenant_id=current['tenant_id'],generation=old,
            entity_type=watch.MARKER,entity_id=0,protocol=1,root_generation=current['generation'],source_id=1,input_revision=1))
        connection.execute(watch.dependencies.insert().values(tenant_id=current['tenant_id'],generation=old,
            entity_type='objects',entity_id=99999,protocol=1,root_generation=current['generation'],source_id=1,input_revision=1))
        assert publication.publish(connection,current,publication.document.result(connection,current,old))
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(version=current['version']+1))
        rm.generation_rebuild.metadata.create_all(connection)
        connection.execute(rm.generation_rebuild.jobs.insert().values(**row(rm.generation_rebuild.jobs,id=1,
            execution_id='e'*32,active_tenant=current['tenant_id'],candidate_tenant='candidate-source',
            active_generation=current['generation'],state='VALIDATING',scheduling_turn=0)))
        validation.install(connection)
        validation.prepare(connection,'e'*32)
        comparison.install(connection)
        validation._enroll(connection,'e'*32,[(comparison.SCOPE,1)])
    return model


def job(connection):return rm.generation_rebuild.current(connection)


def drive(engine,until='MATCH',limit=1):
    for _ in range(1500):
        with root(engine) as (connection,current):
            connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+2)
            j=job(connection)
            used=comparison.advance_policy(connection,j,limit)
            if not used:used=comparison.advance(connection,j,1,limit)
            assert 0<=used<=limit
            check=connection.execute(select(validation.checks).where(validation.checks.c.scope_type==comparison.SCOPE)).mappings().one()
            if check['status']==until:return dict(check)
            assert check['status']!='ERROR',dict(check)
        if engine.dialect.name=='postgresql':engine.dispose()
    pytest.fail('Historical source comparison did not finish')


@pytest.mark.parametrize('state',['CURRENT','WAITING','DISABLED','BLOCKED'])
def test_reconstructs_and_publishes_same_historical_point_with_policy_freshness_preserved(db,state):
    waiting=state=='WAITING'
    with root(db) as (connection,current):
        original=comparison._parent(connection,current,1)
        connection.execute(update(watch.policies).where(watch.policies.c.tenant_id==current['tenant_id'])
            .values(state=state,desired_revision=2 if waiting else 1,enabled=state!='DISABLED',
                retry_at=AT if state=='BLOCKED' else None,failures=3 if state=='BLOCKED' else 0,
                error_code='SOURCE_TEST_BLOCKED' if state=='BLOCKED' else None))
    result=drive(db)
    assert result['active_hash']==result['candidate_hash']
    with root(db) as (connection,current):
        with scope.candidate():
            target=rm.state(connection);parent=comparison._parent(connection,target,1)
            policy=watch._policy(connection,target,1)
            assert parent['statistics']==original['statistics'] and parent['series']==original['series']
            assert parent[publication.FIELD]['sampled_at']==original[publication.FIELD]['sampled_at']
            assert parent[publication.FIELD]['generation']!=original[publication.FIELD]['generation']
            assert policy['state']==state and policy['enabled'] is (state!='DISABLED')
            assert (policy['desired_revision']!=parent[publication.FIELD]['input_revision']) is waiting
            assert (policy['captured_revision']!=policy['desired_revision']) is waiting
            if state=='BLOCKED':
                assert publication.windows._time(policy['retry_at'])==AT
                assert policy['failures']==3 and policy['error_code']=='SOURCE_TEST_BLOCKED'
            assert connection.execute(select(watch.dependencies.c.entity_id).where(
                watch.dependencies.c.tenant_id==target['tenant_id'],watch.dependencies.c.generation==parent[publication.FIELD]['generation'],
                watch.dependencies.c.entity_type=='objects',watch.dependencies.c.entity_id==99999)).first() is not None
        assert not replay.protects(connection,current,original[publication.FIELD]['generation'])


def test_policy_change_invalidates_ready_proof_without_parent_replacement(db):
    drive(db)
    with root(db) as (connection,current):
        before=comparison._parent(connection,current,1)
        connection.execute(update(validation.control).values(state='READY',seed_phase='DONE',ready_at=rm.now()))
        connection.execute(update(rm.generation_rebuild.jobs).values(state='READY'))
        connection.execute(update(watch.policies).where(watch.policies.c.tenant_id==current['tenant_id']).values(state='WAITING',desired_revision=2))
        check=connection.execute(select(validation.checks).where(validation.checks.c.scope_type==comparison.SCOPE)).mappings().one()
        assert check['status']=='PENDING' and check['attempts']==0
        assert connection.scalar(select(validation.control.c.state))!='READY'
        assert comparison._parent(connection,current,1)==before
    drive(db)


def test_candidate_driver_yields_to_historical_coordinator(db):
    from app import console_source_completion_driver as driver
    with root(db) as (connection,current):
        with scope.candidate():
            target=rm.state(connection)
            assert not driver.work_pending(connection,target)
            assert driver.advance(connection,target,limit=1)==0


def test_missing_parent_of_last_complete_is_error_not_empty_match_even_before_promotion(db):
    with root(db) as (connection,current):
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id==current['tenant_id'],rm.snapshots.c.scope_type==comparison.SCOPE))
    result=drive(db,until='ERROR')
    assert result['active_hash'] is None and result['candidate_hash'] is None


def test_policy_only_without_any_previous_parent_is_carried_as_waiting_not_zero(db):
    with root(db) as (connection,current):
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id==current['tenant_id'],rm.snapshots.c.scope_type==comparison.SCOPE))
        connection.execute(update(watch.policies).where(watch.policies.c.tenant_id==current['tenant_id']).values(
            state='WAITING',last_generation=None,last_revision=None))
    drive(db)
    with root(db) as (connection,current):
        with scope.candidate():
            target=rm.state(connection)
            assert comparison._parent(connection,target,1) is None
            assert watch._policy(connection,target,1)['state']=='WAITING'


def test_sensitive_failure_text_is_not_persisted_in_validation_diagnostics(db,monkeypatch):
    def fail(*_args,**_kwargs):raise ValueError('SENSITIVE_CREDENTIAL_MUST_NOT_PERSIST')
    monkeypatch.setattr(comparison,'_parent',fail)
    result=drive(db,until='ERROR')
    assert result['error_code']=='SOURCE_COMPARISON_VALUEERROR'


def test_fence_is_readonly_and_needs_no_writer_budget_after_ready(db):
    drive(db)
    with db.connect() as connection:
        transaction=connection.begin()
        if db.dialect.name=='postgresql':connection.exec_driver_sql('SET TRANSACTION READ ONLY')
        connection.info.pop('console_projection_budget',None)
        assert comparison.fence(connection,job(connection)) is None
        transaction.rollback()


def test_publication_and_match_roll_back_together_when_deadline_expires_after_write(db,monkeypatch):
    for _ in range(1000):
        with root(db) as (connection,current):
            j=job(connection)
            used=comparison.advance_policy(connection,j,10)
            if not used:comparison.advance(connection,j,1,10)
            target=comparison._target(connection,j)
            pair=comparison._pair(connection,target,1)
            if pair and pair['state']=='PUBLISH':break
    else:pytest.fail('Coordinator did not reach publication')
    original=comparison._result
    def expire(connection,*args,**kwargs):
        original(connection,*args,**kwargs)
        if args[2]=='MATCH':connection.info['console_projection_budget']=(connection.get_transaction(),0)
    monkeypatch.setattr(comparison,'_result',expire)
    with root(db) as (connection,current):
        comparison.advance(connection,job(connection),1,1)
        target=comparison._target(connection,job(connection),read_only=True)
        assert comparison._parent(connection,target,1) is None
        assert comparison._pair(connection,target,1)['state']=='PUBLISH'
        check=connection.execute(select(validation.checks).where(validation.checks.c.scope_type==comparison.SCOPE)).mappings().one()
        assert check['status']=='ERROR' and check['error_code']=='SOURCE_COMPARISON_PROJECTIONUNAVAILABLE'
    monkeypatch.setattr(comparison,'_result',original)
    drive(db)


def test_validly_signed_but_changed_candidate_body_is_not_accepted(db,monkeypatch):
    original=publication.publish
    def changed(connection,current,point,**kwargs):
        import copy
        point=copy.deepcopy(point)
        point['statistics']['generation_comparison_unexpected_field']=True
        return original(connection,current,point,**kwargs)
    monkeypatch.setattr(publication,'publish',changed)
    result=drive(db,until='ERROR',limit=20)
    assert result['active_hash'] is None and result['candidate_hash'] is None
    with root(db) as (connection,current):
        target=comparison._target(connection,job(connection))
        assert comparison._parent(connection,target,1) is None
        assert comparison._pair(connection,target,1)['state']=='PUBLISH'
    monkeypatch.setattr(publication,'publish',original)
    drive(db,limit=20)


def test_same_version_parent_change_invalidates_and_retires_inflight_pair(db):
    for _ in range(30):
        with root(db) as (connection,current):
            j=job(connection)
            if not comparison.advance_policy(connection,j,10):comparison.advance(connection,j,1,1)
            target=comparison._target(connection,j)
            pair=comparison._pair(connection,target,1)
            if pair:old_point=pair['point'];break
    else:pytest.fail('Pair not reserved')
    with root(db) as (connection,current):
        # Even an identical body written at the same snapshot version is a
        # tracked mutation, not permission to reuse an in-flight proof.
        key=(rm.snapshots.c.tenant_id==current['tenant_id'],rm.snapshots.c.scope_type==comparison.SCOPE)
        connection.execute(update(rm.snapshots).where(*key).values(payload_json=rm.snapshots.c.payload_json))
        assert connection.scalar(select(validation.checks.c.attempts).where(validation.checks.c.scope_type==comparison.SCOPE))==0
    drive(db,limit=20)
    with root(db) as (connection,current):
        target=comparison._target(connection,job(connection))
        assert comparison._pair(connection,target,1)['point']!=old_point
        assert connection.execute(select(replay.jobs).where(*replay._key(target,old_point))).first() is None
        for table in replay.TABLES:
            assert connection.execute(select(table).where(table.c.tenant_id==target['tenant_id'],table.c.generation==old_point).limit(1)).first() is None


def test_tracking_gap_and_signing_key_rotation_invalidate_source_proof(db):
    drive(db,limit=20)
    with root(db) as (connection,current):
        assert comparison.fence(connection,job(connection)) is None
        connection.execute(update(publication.signing.control).values(signing_key='a'*64))
        assert comparison.fence(connection,job(connection))=='SOURCE_POLICY_PENDING'
        # Restore the key; the missing trigger is a distinct tracking gap.
        connection.execute(update(publication.signing.control).values(signing_key='d'*64))
        name=comparison._states(connection)[0][0]
        if connection.dialect.name=='postgresql':
            connection.exec_driver_sql('ALTER TABLE '+watch.policies.name+' DISABLE TRIGGER '+name)
        else:connection.exec_driver_sql('DROP TRIGGER '+name)
        assert comparison.fence(connection,job(connection))=='SOURCE_TRACKING_PENDING'
        before=connection.scalar(select(comparison.tracking.c.generation))
        comparison.install(connection)
        assert connection.scalar(select(comparison.tracking.c.generation))!=before
        if connection.dialect.name=='postgresql':
            assert not comparison.ready(connection)  # Never silently re-enable a disabled guard.
            connection.exec_driver_sql('ALTER TABLE '+watch.policies.name+' ENABLE TRIGGER '+name)
        assert comparison.fence(connection,job(connection))=='SOURCE_POLICY_PENDING'
    drive(db,limit=20)


def test_future_pair_is_preserved_and_fails_only_its_scoped_comparison(db):
    for _ in range(30):
        with root(db) as (connection,current):
            j=job(connection)
            if not comparison.advance_policy(connection,j,10):comparison.advance(connection,j,1,1)
            target=comparison._target(connection,j)
            if comparison._pair(connection,target,1):break
    else:pytest.fail('Pair not reserved')
    with root(db) as (connection,current):
        target=comparison._target(connection,job(connection))
        key=comparison._key(target,1)
        connection.execute(update(comparison.pairs).where(*key).values(protocol=999))
        before=dict(connection.execute(select(comparison.pairs).where(*key)).mappings().one())
        assert comparison.advance(connection,job(connection),1,1)==1
        assert dict(connection.execute(select(comparison.pairs).where(*key)).mappings().one())==before
        check=connection.execute(select(validation.checks).where(validation.checks.c.scope_type==comparison.SCOPE)).mappings().one()
        assert check['status']=='ERROR' and check['error_code']=='SOURCE_COMPARISON_VALUEERROR'
