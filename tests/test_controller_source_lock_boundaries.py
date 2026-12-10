"""Real controller path releases no-op admission locks before global stages."""
import pytest
from sqlalchemy import select,text
from sqlalchemy.orm import sessionmaker

from app import main as m,real_worker as worker,console_executive_readiness as ready
from test_restored_transfer_priority import session


@pytest.fixture(params=[False,True])
def controller(session,monkeypatch,request):
    engine=session.get_bind()
    if engine.dialect.name!='postgresql':pytest.skip('Concurrent row-lock proof requires PostgreSQL')
    monkeypatch.setattr(worker,'SessionLocal',sessionmaker(bind=engine,expire_on_commit=request.param))
    # Exercise the real controller orchestration and admission. Unrelated
    # planning/cloud work is inert, not a dependency of this lock proof.
    for name in ('reconcile_archived_source_work','recover_legacy_namespace_configuration_failures',
            'quarantine_legacy_permanent_transfer_failures','recover_expired_continuous_lane_leases',
            'reconcile_continuous_source_waves','refresh_pipeline_lifecycles',
            'refresh_due_global_aws_pricing','replan_dynamic_pipeline',
            'reconcile_restored_transfer_lane'):
        monkeypatch.setattr(worker,name,lambda *_a,**_k:0)
    monkeypatch.setattr(worker,'claim_task',lambda *_a,**_k:None)
    session.add(m.RuntimeSettings(id=1));session.commit()
    return session,engine


def seed(session,kind,label='one'):
    source=m.Source(name='lock-proof-'+label,s3_bucket='test-only-'+label,aws_region='us-east-1',
        destination_bucket='test-only',discovery_generation=7,
        archived_at=m.utcnow() if kind=='denied' else None)
    session.add(source);session.flush()
    run=m.DynamicPipelineRun(source_id=source.id,status='SCHEDULED',scheduled_restores=True,
        planner_version=m.IMPORT_PIPELINE_PLANNER_VERSION if kind=='import' else 'v4-adaptive-horizon',
        target_max_bytes=10,target_transfer_seconds=3600,max_objects=100,
        restore_horizon_waves=2,restore_days=4,restore_tier='BULK')
    session.add(run);session.flush()
    session.add(m.Wave(source_id=source.id,pipeline_run_id=run.id,name='accepted-'+label,
        max_bytes=10,restore_days=4,restore_tier='BULK',status='RESTORING',batch_job_id='test-only-'+label))
    session.commit()
    return source.id,run.id


def readable(engine,identity):
    with engine.begin() as c:
        c.execute(text("SET LOCAL statement_timeout='2s'"))
        return ready._source(c,identity,lock=True) is not None


@pytest.mark.parametrize('kind',['import','dynamic','denied'])
def test_noop_materialization_releases_source_before_restore_release(controller,monkeypatch,kind):
    session,engine=controller
    identity,run_id=seed(session,kind)
    called=[]
    def materialize(current,*_args,**_kwargs):
        assert current.scalar(text("SELECT current_setting('application_name')"))=='raikou-shin:materialize'
        assert not readable(engine,identity),'Admission must still hold the real source fence'
        called.append('materialize')
        return []
    def release(current,*_args,**_kwargs):
        assert current.scalar(text("SELECT current_setting('application_name')"))=='raikou-shin:restore-release'
        assert readable(engine,identity),'No-op materialization leaked its source lock into the next stage'
        called.append('release')
    monkeypatch.setattr(worker,'materialize_dynamic_pipeline_horizon',materialize)
    monkeypatch.setattr(worker,'release_dynamic_restore_horizon',release)
    worker.run_once('raikou-shin')
    assert called==(['release'] if kind=='denied' else ['materialize','release'])
    session.expire_all()
    assert session.get(m.Source,identity).discovery_generation==7
    assert session.get(m.DynamicPipelineRun,run_id).status=='SCHEDULED'


def test_failed_materialization_rolls_back_instead_of_committing_on_exit(controller,monkeypatch):
    session,engine=controller
    identity,run_id=seed(session,'dynamic')
    original=session.get(m.DynamicPipelineRun,run_id).planner_version
    def fail(current,_settings,run,**_kwargs):
        assert not readable(engine,identity)
        run.planner_version='must-rollback';current.flush()
        raise RuntimeError('test-only planning failure')
    monkeypatch.setattr(worker,'materialize_dynamic_pipeline_horizon',fail)
    monkeypatch.setattr(worker,'release_dynamic_restore_horizon',lambda *_a,**_k:pytest.fail('Cannot release after failure'))
    with pytest.raises(RuntimeError,match='test-only planning failure'):worker.run_once('raikou-shin')
    assert readable(engine,identity)
    session.expire_all()
    assert session.get(m.DynamicPipelineRun,run_id).planner_version==original


def test_source_fence_does_not_leak_to_the_next_source(controller,monkeypatch):
    session,engine=controller
    identities=[seed(session,'import',str(i))[0] for i in range(2)]
    seen=[]
    def materialize(_session,_settings,run,**_kwargs):
        assert not readable(engine,run.source_id)
        assert all(readable(engine,identity) for identity in seen)
        seen.append(run.source_id)
        return []
    def release(*_args,**_kwargs):assert all(readable(engine,identity) for identity in identities)
    monkeypatch.setattr(worker,'materialize_dynamic_pipeline_horizon',materialize)
    monkeypatch.setattr(worker,'release_dynamic_restore_horizon',release)
    worker.run_once('raikou-shin')
    assert seen==identities
