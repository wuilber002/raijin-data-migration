"""Source-shared admission, strictly separate configuration file membership."""
from datetime import timedelta
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest
from sqlalchemy import select,func
from sqlalchemy.orm import Session
from app import main as m,real_worker as worker,wave_configurations as config,import_pipeline_pool as pool
from test_wave_configurations import inventory,imported,dynamic,finish_waves
from test_restored_transfer_priority import session

RELEASE=m.release_dynamic_restore_horizon


def waves(s,run):return list(s.scalars(select(m.Wave).where(m.Wave.pipeline_run_id==run.id).order_by(m.Wave.id)))


def accepted(s,wave):
    wave.status='RESTORING';wave.batch_job_id='test-accepted-'+str(wave.id)
    for obj in s.scalars(select(m.ObjectRecord).where(m.ObjectRecord.wave_id==wave.id)):obj.state=m.ObjectState.RESTORING
    s.flush()


def restored(s,wave):
    wave.status='TRANSFER_DRAINING'
    for obj in s.scalars(select(m.ObjectRecord).where(m.ObjectRecord.wave_id==wave.id)):obj.state=m.ObjectState.RESTORED
    s.add(m.Event(source_id=wave.source_id,wave_id=wave.id,kind='RESTORE_AVAILABLE',message='test all available'));s.flush()


def complete(s,run):
    finish_waves(s,run);m.refresh_dynamic_pipeline_run(s,run);s.flush()


def assert_ownership(s,run,item,expected):
    owned=waves(s,run);seen=set()
    for wave in owned:
        assert wave.creation_configuration_id==item.id
        objects=set(s.scalars(select(m.ObjectRecord.id).where(m.ObjectRecord.wave_id==wave.id)))
        entries=set(s.scalars(select(m.ImportPipelineItem.object_id).where(
            m.ImportPipelineItem.pipeline_run_id==run.id,m.ImportPipelineItem.wave_id==wave.id)))
        assert objects==entries and objects<=expected and not seen.intersection(objects)
        seen.update(objects)
    return seen


def test_next_import_materializes_while_previous_last_wave_is_restoring(inventory):
    s,source,objects=inventory
    first,a=imported(s,source,objects[:1]);last=waves(s,first)[0];accepted(s,last)
    assert first.generation_completed_at and first.status!='COMPLETED'
    before=(last.max_bytes,last.restore_days,last.restore_tier,last.transfer_release_policy,last.batch_job_id)
    second,b=imported(s,source,objects[1:4])
    assert len(waves(s,second))==1 and b.activated_at is not None
    assert last.status=='RESTORING' and first.status!='COMPLETED'
    assert config.predecessor(s,second) is None
    assert assert_ownership(s,first,a,{objects[0].id})=={objects[0].id}
    assert assert_ownership(s,second,b,{obj.id for obj in objects[1:4]})=={objects[1].id}
    assert (last.max_bytes,last.restore_days,last.restore_tier,last.transfer_release_policy,last.batch_job_id)==before
    assert s.scalar(select(func.count(m.Task.id)))==0


def test_shared_two_then_three_slots_and_two_future_restores_survive_restart(inventory):
    s,source,objects=inventory
    a,ca=imported(s,source,objects[:1]);accepted(s,waves(s,a)[0])
    b,cb=imported(s,source,objects[1:2]);accepted(s,waves(s,b)[0])
    c,cc=imported(s,source,objects[2:3]);d,cd=imported(s,source,objects[3:4])
    assert len(pool.active_waves(s,a))==2 and not waves(s,c) and not waves(s,d)
    assert config.describe(s,cc,source)['can_delete'] and cc.activated_at is None
    assert config.admit_run(s,c) and cc.activated_at is None
    assert config.describe(s,cc,source)['scheduling_policy']=='SOURCE_IMPORT_POOL'
    restored(s,waves(s,a)[0]);assert len(m.materialize_import_pipeline_horizon(s,m.runtime_settings(s),c))==1
    accepted(s,waves(s,c)[0]);s.commit();s.expire_all()
    assert m.continuous_pipeline_wave_horizon(s,c)==3
    for run in (a,b,c,d):assert m.materialize_import_pipeline_horizon(s,m.runtime_settings(s),run)==[]
    assert len(pool.active_waves(s,a))==3 and cd.activated_at is None
    complete(s,a)
    # A transferred wave frees a total slot, but not a third future restore.
    assert m.materialize_import_pipeline_horizon(s,m.runtime_settings(s),d)==[]
    restored(s,waves(s,b)[0])
    assert len(m.materialize_import_pipeline_horizon(s,m.runtime_settings(s),d))==1
    assert len(pool.active_waves(s,d))==3
    for run,item,obj in zip((a,b,c,d),(ca,cb,cc,cd),objects):assert assert_ownership(s,run,item,{obj.id})=={obj.id}


@pytest.mark.parametrize('state',pool.HELD_WAVES)
def test_held_predecessor_never_yields_or_fans_out(inventory,state):
    s,source,objects=inventory
    a,ca=imported(s,source,objects[:1]);accepted(s,waves(s,a)[0]);waves(s,a)[0].status=state;s.flush()
    b,cb=imported(s,source,objects[1:2])
    assert not waves(s,b) and cb.activated_at is None
    assert config.predecessor(s,b)==a.id
    assert config.describe(s,cb,source)['source_blocked_by_run_id']==a.id
    assert m.materialize_import_pipeline_horizon(s,m.runtime_settings(s),b)==[]


def test_sealed_but_unvalidated_import_and_operator_isolation_still_block(inventory):
    s,source,objects=inventory
    a,ca=imported(s,source,objects[:1]);b,cb=imported(s,source,objects[1:2])
    assert a.generation_completed_at and not waves(s,b)
    accepted(s,waves(s,a)[0]);a.restore_validation_wave_id=waves(s,a)[0].id;s.flush()
    assert m.materialize_import_pipeline_horizon(s,m.runtime_settings(s),b)==[]
    a.restore_validation_wave_id=None;s.flush()
    assert len(m.materialize_import_pipeline_horizon(s,m.runtime_settings(s),b))==1


def test_attention_gate_is_not_implicitly_cleared_by_shared_admission(inventory):
    s,source,objects=inventory
    a,ca=imported(s,source,objects[:1]);accepted(s,waves(s,a)[0]);a.status='NEEDS_ATTENTION';s.flush()
    assert not config.admit_run(s,a) and a.status=='NEEDS_ATTENTION'
    b,cb=imported(s,source,objects[1:2]);assert not waves(s,b) and cb.activated_at is None


def test_wave_parameters_and_lists_are_never_merged(inventory):
    s,source,objects=inventory
    a,ca=imported(s,source,objects[:1]);accepted(s,waves(s,a)[0])
    result=m.create_import_continuous_pipeline(source.id,m.PrioritizedWaveImport(
        content='\n'.join(f's3://{source.s3_bucket}/{o.object_key}' for o in objects[1:4]),
        max_bytes=7,restore_days=9,restore_tier='STANDARD',transfer_release_policy='AFTER_ALL_RESTORED'),s)
    b=s.get(m.DynamicPipelineRun,result['pipeline_run_id']);cb=config.configuration_for_run(s,b)
    old=waves(s,b)[0];restored(s,waves(s,a)[0]);m.materialize_import_pipeline_horizon(s,m.runtime_settings(s),b)
    assert len(waves(s,b))==2
    assert all((w.max_bytes,w.restore_days,w.restore_tier,w.transfer_release_policy)==(7,9,'STANDARD','AFTER_ALL_RESTORED') for w in waves(s,b))
    assert (waves(s,a)[0].max_bytes,waves(s,a)[0].restore_days,waves(s,a)[0].restore_tier)==(10,4,'BULK')
    assert old.id==waves(s,b)[0].id
    assert assert_ownership(s,b,cb,{o.id for o in objects[1:4]})=={o.id for o in objects[1:3]}


def test_small_unsubmitted_tail_is_not_filled_with_files_from_next_configuration(inventory):
    s,source,objects=inventory
    for obj in objects:obj.size_bytes=4
    s.commit();a,ca=imported(s,source,objects[:3]);first,tail=waves(s,a)
    assert a.generation_completed_at and tail.status=='RESTORE_SCHEDULED' and tail.batch_job_id is None
    tail_ids=set(s.scalars(select(m.ObjectRecord.id).where(m.ObjectRecord.wave_id==tail.id)))
    assert tail_ids=={objects[2].id}
    restored(s,first);b,cb=imported(s,source,objects[3:4])
    assert len(waves(s,b))==1 and waves(s,b)[0].id!=tail.id
    assert set(s.scalars(select(m.ObjectRecord.id).where(m.ObjectRecord.wave_id==tail.id)))==tail_ids
    assert assert_ownership(s,b,cb,{objects[3].id})=={objects[3].id}
    assert tail.batch_job_id is None and tail.status=='RESTORE_SCHEDULED'
    assert m.utc_timestamp(waves(s,b)[0].planned_transfer_start_at)>=m.utc_timestamp(tail.planned_transfer_start_at)+timedelta(seconds=max(1,tail.predicted_transfer_seconds))


def test_source_slots_do_not_leak_to_another_source_or_ordinary_fifo(inventory):
    s,source,objects=inventory
    a,ca=imported(s,source,objects[:1]);accepted(s,waves(s,a)[0])
    normal,cn=dynamic(s,source);b,cb=imported(s,source,objects[1:2])
    assert not waves(s,b) and config.predecessor(s,b)==normal.id
    assert m.materialize_dynamic_pipeline_horizon(s,m.runtime_settings(s),normal)==[]
    other=m.Source(name='pool-other',s3_bucket='other',aws_region='us-east-1',destination_bucket='other',
        aws_bucket_region=source.aws_bucket_region, aws_connection=source.aws_connection,
        aws_connection_region=source.aws_connection_region)
    m.freeze_source_endpoint_configuration(other, source.aws_connection)
    s.add(other);s.flush()
    obj=m.ObjectRecord(source_id=other.id,object_key='other',size_bytes=6,storage_class='DEEP_ARCHIVE',state=m.ObjectState.DISCOVERED)
    s.add(obj);s.commit();independent,ci=imported(s,other,[obj])
    assert len(waves(s,independent))==1 and assert_ownership(s,independent,ci,{obj.id})=={obj.id}


def test_stale_import_membership_cannot_steal_an_object_already_in_another_wave(inventory):
    s,source,objects=inventory
    a,ca=imported(s,source,objects[:1]);b,cb=imported(s,source,objects[1:2]);accepted(s,waves(s,a)[0])
    entry=s.scalar(select(m.ImportPipelineItem).where(m.ImportPipelineItem.pipeline_run_id==b.id))
    entry.object_id=objects[0].id;objects[0].state=m.ObjectState.DISCOVERED;s.flush()
    assert m.materialize_import_pipeline_horizon(s,m.runtime_settings(s),b)==[]
    assert objects[0].wave_id==waves(s,a)[0].id and not waves(s,b)


def test_shared_restore_occupancy_includes_other_configs_and_pending_submit_tasks(inventory,monkeypatch):
    s,source,objects=inventory;settings=m.runtime_settings(s)
    a,ca=imported(s,source,objects[:1]);accepted(s,waves(s,a)[0])
    b,cb=imported(s,source,objects[1:2]);accepted(s,waves(s,b)[0])
    c,cc=imported(s,source,objects[2:3])
    # Legacy over-materialization must not authorize another paid restore.
    extra=m.Wave(source_id=source.id,pipeline_run_id=c.id,creation_configuration_id=cc.id,name='legacy-extra',
        max_bytes=10,restore_days=4,restore_tier='BULK',planner_mode='IMPORT_PIPELINE',status='RESTORE_SCHEDULED',
        planned_restore_at=m.utcnow()-timedelta(days=1),restore_submission_deadline_at=m.utcnow()-timedelta(days=1),
        predicted_transfer_seconds=1)
    s.add(extra);s.flush();entry=s.scalar(select(m.ImportPipelineItem).where(m.ImportPipelineItem.pipeline_run_id==c.id))
    entry.wave_id=extra.id;objects[2].wave_id=extra.id;objects[2].state=m.ObjectState.WAVE_ASSIGNED;c.generation_completed_at=m.utcnow();s.commit()
    monkeypatch.setattr(m,'release_dynamic_restore_horizon',RELEASE)
    monkeypatch.setattr(m,'adaptive_global_restore_slot_limit',lambda *_:4)
    monkeypatch.setattr(m,'adaptive_restore_slot_limit',lambda *_:4)
    assert RELEASE(s,settings)==0
    restored(s,waves(s,a)[0]);assert RELEASE(s,settings)==1
    s.commit();s.expire_all()
    assert RELEASE(s,m.runtime_settings(s))==0
    assert list(s.scalars(select(m.Task.wave_id).where(m.Task.kind=='SUBMIT_BATCH_RESTORE')))==[extra.id]


def test_same_pass_buffer_projection_is_shared_across_configuration_boundaries(inventory,monkeypatch):
    s,source,objects=inventory;settings=m.runtime_settings(s)
    a,ca=imported(s,source,objects[:1]);complete(s,a)
    b,cb=imported(s,source,objects[1:3]);restored(s,waves(s,b)[0])
    c,cc=imported(s,source,objects[3:4]);older=waves(s,b)[1];newer=waves(s,c)[0]
    for wave in (older,newer):
        wave.predicted_transfer_seconds=15;wave.predicted_restore_first_seconds=48*3600
        wave.planned_restore_at=m.utcnow()-timedelta(seconds=1);wave.restore_submission_deadline_at=wave.planned_restore_at
    settings.continuous_transfer_min_buffer_seconds=5
    settings.continuous_transfer_target_buffer_seconds=10
    settings.continuous_transfer_max_buffer_seconds=20;s.flush()
    monkeypatch.setattr(m,'adaptive_global_restore_slot_limit',lambda *_:4)
    monkeypatch.setattr(m,'adaptive_restore_slot_limit',lambda *_:4)
    monkeypatch.setattr(m,'continuous_lane_backlog_seconds',lambda *_:0)
    monkeypatch.setattr(m,'global_restore_expiry_preflight',lambda *_a,**_kw:{'safe':True})
    assert RELEASE(s,settings)==1
    assert list(s.scalars(select(m.Task.wave_id).where(m.Task.kind=='SUBMIT_BATCH_RESTORE')))==[older.id]


@pytest.mark.parametrize('hold',['PAUSED','FAILED','NEEDS_ATTENTION'])
def test_queued_successor_submission_is_held_without_attempts_when_predecessor_stops(inventory,hold):
    s,source,objects=inventory
    a,ca=imported(s,source,objects[:1]);accepted(s,waves(s,a)[0])
    b,cb=imported(s,source,objects[1:2]);candidate=waves(s,b)[0]
    candidate.planned_restore_at=m.utcnow()-timedelta(days=1)
    candidate.restore_submission_deadline_at=candidate.planned_restore_at;s.flush()
    assert RELEASE(s,m.runtime_settings(s))==1
    task=s.scalar(select(m.Task).where(m.Task.wave_id==candidate.id))
    if hold=='NEEDS_ATTENTION':a.status=hold
    else:waves(s,a)[0].status=hold
    s.commit()
    assert worker.claim_task(s,60,worker.RAIKOU_RESTORE_TASK_KINDS) is None
    s.refresh(task);assert task.state==m.TaskState.READY and task.attempts==0
    assert waves(s,a)[0].batch_job_id=='test-accepted-'+str(waves(s,a)[0].id)
    # Explicit recovery of the predecessor releases the same task, not a copy.
    a.status='IN_PROGRESS';waves(s,a)[0].status='RESTORING';s.commit()
    claimed=worker.claim_task(s,60,worker.RAIKOU_RESTORE_TASK_KINDS)
    assert claimed.id==task.id and claimed.attempts==1


def test_held_submission_prefix_does_not_starve_accepted_restore_polling(inventory):
    s,source,objects=inventory
    a,ca=imported(s,source,objects[:1]);accepted(s,waves(s,a)[0])
    b,cb=imported(s,source,objects[1:2]);a.status='NEEDS_ATTENTION'
    queued=[m.Task(wave_id=waves(s,b)[0].id,kind='SUBMIT_BATCH_RESTORE',state=m.TaskState.READY)
        for _ in range(65)]
    s.add_all(queued);s.flush()
    poll=m.Task(wave_id=waves(s,a)[0].id,kind='POLL_RESTORE',state=m.TaskState.READY)
    s.add(poll);s.commit()
    claimed=worker.claim_task(s,60,worker.RAIKOU_RESTORE_TASK_KINDS)
    assert claimed.id==poll.id
    assert all(task.state==m.TaskState.READY and task.attempts==0 for task in queued)


def test_already_running_submission_keeps_its_durable_recovery_path(inventory):
    s,source,objects=inventory
    a,ca=imported(s,source,objects[:1]);accepted(s,waves(s,a)[0])
    b,cb=imported(s,source,objects[1:2]);a.status='NEEDS_ATTENTION'
    task=m.Task(wave_id=waves(s,b)[0].id,kind='SUBMIT_BATCH_RESTORE',state=m.TaskState.RUNNING,
        worker_id=worker.WORKER_ID,lease_expires_at=m.utcnow()+timedelta(minutes=1))
    s.add(task);s.commit()
    assert worker.claim_task(s,60,worker.RAIKOU_RESTORE_TASK_KINDS).id==task.id


@pytest.mark.parametrize('guard',['global_budget','project_budget','project_pause','source_deactivated'])
def test_shared_admission_preserves_outer_budgets_and_stop_guards(inventory,monkeypatch,guard):
    s,source,objects=inventory
    project=m.MigrationProject(name='guarded-project');s.add(project);s.flush()
    source.migration_project=project;s.commit()
    a,ca=imported(s,source,objects[:1]);accepted(s,waves(s,a)[0])
    b,cb=imported(s,source,objects[1:3]);candidate=waves(s,b)[0]
    candidate.planned_restore_at=m.utcnow()-timedelta(days=1)
    candidate.restore_submission_deadline_at=candidate.planned_restore_at
    monkeypatch.setattr(m,'adaptive_global_restore_slot_limit',lambda *_:4)
    monkeypatch.setattr(m,'adaptive_restore_slot_limit',lambda *_:4)
    if guard=='global_budget':monkeypatch.setattr(m,'adaptive_global_restore_slot_limit',lambda *_:1)
    elif guard=='project_budget':
        monkeypatch.setattr(m,'project_restore_admission_allocations',lambda *_:{project.id:{'grant':0}})
    elif guard=='project_pause':project.status='PAUSED'
    else:source.archived_at=m.utcnow()
    s.flush()
    if guard in ('project_pause','source_deactivated'):
        restored(s,waves(s,a)[0])
        assert m.materialize_import_pipeline_horizon(s,m.runtime_settings(s),b)==[]
        assert len(waves(s,b))==1
    assert RELEASE(s,m.runtime_settings(s))==0
    assert s.scalar(select(func.count(m.Task.id)))==0


def test_concurrent_configuration_admission_keeps_shared_cap_and_membership(inventory):
    s,source,objects=inventory
    if s.bind.dialect.name!='postgresql':pytest.skip('Real row locks require PostgreSQL')
    a,ca=imported(s,source,objects[:1]);accepted(s,waves(s,a)[0])
    b,cb=imported(s,source,objects[1:3]);restored(s,waves(s,b)[0])
    c,cc=imported(s,source,objects[3:5]);complete(s,a);s.commit()
    barrier=Barrier(2)
    def attempt(identity):
        with Session(s.bind) as other:
            run=other.get(m.DynamicPipelineRun,identity);barrier.wait(timeout=10)
            created=m.materialize_import_pipeline_horizon(other,m.runtime_settings(other),run)
            result=[w.id for w in created];other.commit();return result
    with ThreadPoolExecutor(max_workers=2) as executor:
        jobs=[executor.submit(attempt,run.id) for run in (b,c)]
        for job in jobs:job.result(timeout=30)
    s.expire_all();m.materialize_import_pipeline_horizon(s,m.runtime_settings(s),c);s.commit()
    assert len(pool.active_waves(s,c))==3
    assert assert_ownership(s,b,cb,{o.id for o in objects[1:3]})=={o.id for o in objects[1:3]}
    assert assert_ownership(s,c,cc,{o.id for o in objects[3:5]})=={objects[3].id}
