"""Progressive two-to-three pipeline horizon; no AWS/OCI calls."""

from datetime import timedelta

import pytest
from sqlalchemy import delete, select

from app import main, real_worker as worker
from test_restored_transfer_priority import session


@pytest.fixture(params=['import','dynamic'])
def pipeline(session,request):
    source=main.Source(name='progressive',s3_bucket='source',aws_region='us-east-1',destination_bucket='target')
    settings=main.RuntimeSettings(id=1,max_throughput_mbps=1500)
    session.add_all([source,settings]);session.flush()
    run=main.DynamicPipelineRun(source_id=source.id,status='SCHEDULED',scheduled_restores=True,
        planner_version=main.IMPORT_PIPELINE_PLANNER_VERSION if request.param=='import' else 'v4-adaptive-horizon',
        target_max_bytes=10,target_transfer_seconds=3600,max_objects=100,
        restore_horizon_waves=99,restore_days=4,restore_tier='BULK')
    session.add(run);session.flush()
    objects=[main.ObjectRecord(source_id=source.id,object_key=f'object-{i}',size_bytes=6,
        storage_class='DEEP_ARCHIVE',state=main.ObjectState.DISCOVERED) for i in range(6)]
    session.add_all(objects);session.flush()
    if request.param=='import':
        session.add_all(main.ImportPipelineItem(pipeline_run_id=run.id,object_id=obj.id,sequence=i)
            for i,obj in enumerate(objects,1));session.flush()
    waves=main.materialize_dynamic_pipeline_horizon(session,settings,run)
    assert len(waves)==2
    session.commit()
    return session,settings,run,waves,objects


def test_standard_preparation_with_no_restore_slots(pipeline, monkeypatch):
    from app import restore_submission
    s, settings, run, waves, objects = pipeline
    connection = main.AwsConnection(label='standard', secret_ocid='test', aws_account_id='123456789012',
                                    default_region='us-east-1', control_bucket='control')
    run.source.aws_connection = connection
    run.source.aws_connection_region = main.AwsConnectionRegion(aws_connection=connection,
        aws_region='us-east-1', control_bucket='control', active=True, s3_addressing_style='auto')
    run.source.aws_bucket_region = 'us-east-1'
    main.freeze_source_endpoint_configuration(run.source, connection)
    monkeypatch.setattr(main, 'adaptive_global_restore_slot_limit', lambda *_: 0)
    monkeypatch.setattr(worker, 'aws_clients', lambda *_: pytest.fail('unexpected AWS access'))
    s.flush()
    s.expire_all()  # Dynamic materialization assigns membership via bulk SQL.
    for obj in s.scalars(select(main.ObjectRecord).where(main.ObjectRecord.wave_id.in_([w.id for w in waves]))):
        obj.storage_class = 'STANDARD'
    s.commit()
    for _ in range(2):
        worker.release_dynamic_restore_horizon(s, settings)
    tasks = list(s.scalars(select(main.Task).order_by(main.Task.wave_id)))
    assert [(t.wave_id, t.kind) for t in tasks] == [(w.id, 'PREPARE_STANDARD') for w in waves]
    task = worker.claim_task(s, 300, worker.RAIKOU_RESTORE_TASK_KINDS)
    assert task.kind == 'PREPARE_STANDARD'
    restore_submission.submit(s, task, settings, worker)
    s.expire_all()
    assert s.scalar(select(main.TransferQueueItem.id).where(main.TransferQueueItem.wave_id == task.wave_id))
    assert not s.scalar(select(main.RestoreAttempt.id))
    task = worker.claim_task(s, 300, worker.RAIKOU_RESTORE_TASK_KINDS)
    obj = s.scalar(select(main.ObjectRecord).where(main.ObjectRecord.wave_id == task.wave_id))
    obj.storage_class = 'INTELLIGENT_TIERING'
    s.commit()
    with pytest.raises(worker.RestoreSubmissionError, match='membership changed'):
        restore_submission.submit(s, task, settings, worker)


def test_mixed_wave_waits_without_blocking_standard(pipeline, monkeypatch):
    s, settings, run, waves, objects = pipeline
    s.expire_all()
    monkeypatch.setattr(main, 'adaptive_global_restore_slot_limit', lambda *_: 0)
    s.add(main.ObjectRecord(source_id=run.source_id, wave_id=waves[0].id,
        object_key='extra', size_bytes=1, storage_class='STANDARD', state=main.ObjectState.WAVE_ASSIGNED))
    s.scalar(select(main.ObjectRecord).where(main.ObjectRecord.wave_id == waves[1].id)).storage_class = 'STANDARD'
    run.restore_validation_wave_id = waves[0].id
    s.commit()
    worker.release_dynamic_restore_horizon(s, settings)
    assert not s.scalar(select(main.Task.id))
    run.restore_validation_wave_id = None
    s.commit()
    worker.release_dynamic_restore_horizon(s, settings)
    assert s.execute(select(main.Task.wave_id, main.Task.kind)).all() == [(waves[1].id, 'PREPARE_STANDARD')]


def ready(session,wave,*,event=True):
    wave.status='TRANSFER_DRAINING'
    for obj in session.scalars(select(main.ObjectRecord).where(main.ObjectRecord.wave_id==wave.id)):
        obj.state=main.ObjectState.RESTORED
    if event:
        session.add(main.Event(source_id=wave.source_id,wave_id=wave.id,kind='RESTORE_AVAILABLE',message='All objects available'))
    session.flush()


def test_cold_start_never_materializes_third_even_with_legacy_large_setting(pipeline):
    session,settings,run,waves,objects=pipeline
    assert run.restore_horizon_waves==2
    assert main.continuous_pipeline_wave_horizon(session,run)==2
    for _ in range(3):
        assert main.materialize_dynamic_pipeline_horizon(session,settings,run)==[]


@pytest.mark.parametrize('status',['RESTORE_REQUEST_ACCEPTED','RESTORING','RESTORE_DRAINING'])
def test_batch_acceptance_and_partial_availability_do_not_open_horizon(pipeline,status):
    session,settings,run,waves,objects=pipeline
    waves[0].status=status
    waves[0].batch_job_status='Complete'
    waves[1].status='RESTORING'
    session.add(main.Event(source_id=run.source_id,wave_id=waves[0].id,kind='RESTORE_REQUEST_ACCEPTED',message='accepted'))
    session.flush()
    assert main.continuous_pipeline_wave_horizon(session,run)==2
    assert main.materialize_dynamic_pipeline_horizon(session,settings,run)==[]


def test_later_wave_finishing_first_does_not_open_horizon(pipeline):
    session,settings,run,waves,objects=pipeline
    waves[0].status='RESTORING'
    ready(session,waves[1])
    assert main.continuous_pipeline_wave_horizon(session,run)==2
    assert main.materialize_dynamic_pipeline_horizon(session,settings,run)==[]


@pytest.mark.parametrize('evidence',['event','legacy_objects'])
def test_first_full_restore_adds_third_before_transfer_finishes_even_with_backlog(pipeline,evidence):
    session,settings,run,waves,objects=pipeline
    ready(session,waves[0],event=evidence=='event')
    waves[1].status='RESTORING'
    # No delivered throughput samples: the former buffer gate would reject
    # another wave despite a fully restored first wave and a free horizon slot.
    session.add(main.TransferQueueItem(source_id=run.source_id,wave_id=waves[0].id,
        object_id=objects[0].id,size_bytes=6,state=main.TransferQueueState.READY))
    session.flush()
    assert not main.continuous_pipeline_needs_next_wave(session,run.source_id,settings)
    assert main.continuous_pipeline_wave_horizon(session,run)==3
    following=main.materialize_dynamic_pipeline_horizon(session,settings,run)
    assert len(following)==1 and following[0].status=='RESTORE_SCHEDULED'
    assert waves[0].status=='TRANSFER_DRAINING' and run.restore_horizon_waves==3
    session.commit();session.expire_all()
    assert main.continuous_pipeline_wave_horizon(session,run)==3
    assert main.materialize_dynamic_pipeline_horizon(session,settings,run)==[]


def test_completion_does_not_create_three_future_restores(pipeline):
    session,settings,run,waves,objects=pipeline
    ready(session,waves[0]);waves[1].status='RESTORING'
    third=main.materialize_dynamic_pipeline_horizon(session,settings,run)[0]
    waves[0].status='COMPLETED';objects[0].state=main.ObjectState.TRANSFERRED
    session.flush()
    assert main.materialize_dynamic_pipeline_horizon(session,settings,run)==[]
    # The next full restore opens the transfer position, leaving room for a
    # second future wave again. Total outstanding work still never exceeds 3.
    ready(session,waves[1])
    fourth=main.materialize_dynamic_pipeline_horizon(session,settings,run)
    assert len(fourth)==1 and third.status=='RESTORE_SCHEDULED'
    active=list(session.scalars(select(main.Wave).where(main.Wave.pipeline_run_id==run.id,
        main.Wave.status.not_in(['COMPLETED','VERIFIED','TRANSFERRED','SUPERSEDED']))))
    assert len(active)==3
    assert sum(w.status not in main.CONTINUOUS_PIPELINE_AVAILABLE_STATES for w in active)==2


@pytest.mark.parametrize('blocked',['PAUSED','FAILED','RESTORE_REAPPROVAL_REQUIRED'])
def test_warm_horizon_does_not_bypass_operator_pause_failure_or_reapproval(pipeline,blocked):
    session,settings,run,waves,objects=pipeline
    ready(session,waves[0]);waves[1].status=blocked;session.flush()
    assert main.materialize_dynamic_pipeline_horizon(session,settings,run)==[]


def test_unproven_wave_status_and_unrelated_availability_do_not_expand(pipeline):
    session,settings,run,waves,objects=pipeline
    waves[0].status='TRANSFER_DRAINING'
    # Merely setting a wave status is not complete inventory evidence.
    assert main.continuous_pipeline_wave_horizon(session,run)==2
    session.add(main.Event(source_id=run.source_id,wave_id=waves[1].id,kind='RESTORE_AVAILABLE',message='later only'))
    session.flush()
    assert main.continuous_pipeline_wave_horizon(session,run)==2


def test_empty_wave_is_not_complete_restore_evidence(pipeline):
    session,settings,run,waves,objects=pipeline
    waves[0].status='COMPLETED'
    session.execute(delete(main.ImportPipelineItem).where(main.ImportPipelineItem.wave_id==waves[0].id))
    session.execute(delete(main.ObjectRecord).where(main.ObjectRecord.wave_id==waves[0].id))
    session.flush()
    assert main.continuous_pipeline_wave_horizon(session,run)==2


def test_existing_legacy_waves_above_ceiling_and_accepted_jobs_are_not_rewritten(pipeline):
    session,settings,run,waves,objects=pipeline
    for i,wave in enumerate(waves):
        wave.status='RESTORING';wave.batch_job_id=f'existing-accepted-{i}'
    legacy=main.Wave(source_id=run.source_id,pipeline_run_id=run.id,name='legacy-third',
        max_bytes=10,restore_days=4,restore_tier='BULK',status='RESTORING',batch_job_id='legacy-accepted')
    session.add(legacy);session.flush()
    before=[(w.id,w.status,w.batch_job_id) for w in (*waves,legacy)]
    assert main.materialize_dynamic_pipeline_horizon(session,settings,run)==[]
    assert [(w.id,w.status,w.batch_job_id) for w in (*waves,legacy)]==before


def test_partial_restore_still_occupies_a_restore_slot(pipeline,monkeypatch):
    session,settings,run,waves,objects=pipeline
    ready(session,waves[0]);waves[1].status='RESTORING'
    third=main.materialize_dynamic_pipeline_horizon(session,settings,run)[0]
    # A legacy/reapproval scenario can already have a planned third wave.
    # Partial restore must not disappear from either local/global accounting.
    waves[0].status='RESTORE_DRAINING'
    objects[0].state=main.ObjectState.RESTORING
    for wave in (*waves,third):
        wave.planned_restore_at=main.utcnow()-timedelta(days=2)
        wave.restore_submission_deadline_at=wave.planned_restore_at
    session.flush()
    monkeypatch.setattr(main,'adaptive_global_restore_slot_limit',lambda *_:4)
    monkeypatch.setattr(main,'adaptive_restore_slot_limit',lambda *_:3)
    assert main.release_dynamic_restore_horizon(session,settings)==0
    assert third.status=='RESTORE_SCHEDULED'


def test_operational_help_describes_initial_two_and_warm_three():
    from pathlib import Path
    html=Path('app/static/index.html').read_text()
    assert 'Horizonte inicial<br>(waves)' in html
    assert 'Após o restore completo da primeira' in html and 'até 3 waves não concluídas' in html
