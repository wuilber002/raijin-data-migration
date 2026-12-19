"""Attempt checkpoints remain private and unfenced even after completion."""
from datetime import timedelta
from contextlib import nullcontext

import pytest
from sqlalchemy import select,update

from app import console_flight_board_attempt_jobs as jobs, console_flight_board_attempt_reference as reference
from app import console_source_raw_epochs as raw, console_source_completion_originals as originals, main
from test_console_flight_board_inputs import seed
from test_console_pipeline_statistics import pipeline_postgres
from test_console_source_raw_preparation import root
from test_console_read_models import settle
from test_cost_pricing_reads_postgres import pricing_postgres


def test_attempt_comparison_rejects_boolean_source_identity(monkeypatch):
    from app import console_flight_board_inputs as inputs,console_read_panels as panels
    monkeypatch.setattr(jobs.board_jobs,'_check',lambda *_:None)
    monkeypatch.setattr(jobs,'_read',lambda *_:None)
    monkeypatch.setattr(jobs,'_decode',lambda *_:{'done':True})
    monkeypatch.setattr(panels,'building',lambda *_:nullcontext(object()))
    monkeypatch.setattr(inputs,'build',lambda *_:dict(protocol=inputs.VERSION,source_id=True,wave_id=11))
    with pytest.raises(raw.Unavailable,match='POINT_UNAVAILABLE'):
        jobs.compare(object(),{'tenant_id':'t'},1,11,'f'*32)


def test_attempt_checkpoint_is_atomic_resumable_and_never_promotes(pipeline_postgres):
    engine,factory,_project,source=pipeline_postgres
    waves,_objects,at=seed(factory,source)
    with factory.begin() as session:
        session.add_all([main.RestoreAttempt(wave_id=waves[0],aws_region='us-east-1',created_at=at),
            main.RestoreAttempt(wave_id=waves[1],aws_region='us-east-1',created_at=at),
            main.RestoreAttempt(wave_id=waves[0],aws_region='us-east-1',created_at=at+timedelta(hours=1))])
    with engine.begin() as connection: jobs.metadata.create_all(connection)
    execution='d'*32
    with root(engine) as (connection,current):
        nested=connection.begin_nested();jobs.start(connection,current,source,waves[0],execution);nested.rollback()
        assert connection.execute(select(jobs.jobs)).first() is None
        jobs.start(connection,current,source,waves[0],execution)
        before=connection.scalar(select(jobs.jobs.c.checkpoint_json))
        with pytest.raises(raw.Unavailable,match='CONFLICT_PRESERVED'):
            jobs.start(connection,current,source,waves[0],'e'*32)
        with pytest.raises(originals.OriginalInputUnavailable,match='BYTE_ADMISSION'):
            jobs.advance(connection,current,source,waves[0],execution,limit=2,max_bytes=originals.ROW_BYTES)
        assert connection.scalar(select(jobs.jobs.c.checkpoint_json))==before
        nested=connection.begin_nested()
        assert jobs.advance(connection,current,source,waves[0],execution,limit=1)['cursor']>0
        nested.rollback()
        assert connection.scalar(select(jobs.jobs.c.checkpoint_json))==before
    engine.dispose()
    for _ in range(10):
        with root(engine) as (connection,current):
            state=jobs.advance(connection,current,source,waves[0],execution,limit=1)
        if state['done']:break
    else:pytest.fail('Attempt reference did not complete')
    assert reference.result(state)['restore_attempt_count']==2
    assert not any(key in state for key in ('verified','coverage_verified','reader_approved'))
    with root(engine) as (connection,current):
        connection.execute(update(jobs.jobs).values(checkpoint_json='{"protocol":1,"protocol":1}'))
        with pytest.raises(raw.Unavailable,match='CHECKPOINT_INCOMPATIBLE'):
            jobs.advance(connection,current,source,waves[0],execution,limit=1)


def test_enrollment_page_and_native_replay_commit_or_rollback_together(pipeline_postgres,monkeypatch):
    from app import console_flight_board_attempt_epoch as attempt
    engine,factory,_project,source=pipeline_postgres
    waves,_objects,at=seed(factory,source)
    with factory.begin() as session:
        session.add_all([main.RestoreAttempt(wave_id=waves[0],aws_region='us-east-1',created_at=at),
            main.RestoreAttempt(wave_id=waves[1],aws_region='us-east-1',created_at=at),
            main.RestoreAttempt(wave_id=waves[0],aws_region='us-east-1',created_at=at+timedelta(hours=1))])
    with engine.begin() as connection:jobs.metadata.create_all(connection)
    execution='a'*32
    with root(engine) as (connection,current):
        raw.prepare(connection)
        raw.prime_groups(connection,[('wave-objects',wave) for wave in waves])
        raw.install(connection)
        with pytest.raises(ValueError):jobs.start(connection,current,source,waves[0],execution,enroll_attempts=True)
        with pytest.raises(ValueError):jobs.start_enrolled(connection,current,source,waves[0],execution,work_budget=3)
        with pytest.raises(raw.Unavailable,match='HOOK_NOT_READY'):
            jobs.start_enrolled(connection,current,source,waves[0],execution,work_budget=4)
        assert connection.execute(select(jobs.jobs)).first() is None
        attempt.install(connection)
        started=jobs.start_enrolled(connection,current,source,waves[0],execution,work_budget=4)
        assert started['used']==4 and started['state']['cursor']==0
        assert jobs.start_enrolled(connection,current,source,waves[0],execution,work_budget=1)['used']==1
        with pytest.raises(raw.Unavailable,match='CONFLICT_PRESERVED'):
            jobs.advance(connection,current,source,waves[0],execution,limit=1)
        before=connection.scalar(select(jobs.jobs.c.checkpoint_json))
        original=raw.enroll_and_replay
        def fail(*args,**kwargs):
            original(*args,**kwargs)
            raise RuntimeError('after native replay')
        monkeypatch.setattr(raw,'enroll_and_replay',fail)
        with pytest.raises(RuntimeError,match='after native replay'):
            jobs.advance_enrolled(connection,current,source,waves[0],execution,limit=2,work_budget=5)
        assert connection.scalar(select(jobs.jobs.c.checkpoint_json))==before
        assert not raw.pending(connection,source)
        monkeypatch.setattr(raw,'enroll_and_replay',original)
        with pytest.raises(ValueError):jobs.advance(connection,current,source,waves[0],execution,enroll_attempts=True)
        with pytest.raises(ValueError):jobs.advance_enrolled(connection,current,source,waves[0],execution,work_budget=2)
        first=jobs.advance_enrolled(connection,current,source,waves[0],execution,limit=100,work_budget=3)
        assert first['used']==3 and first['state']['cursor']>0 and raw.pending(connection,source)
    engine.dispose()
    for _ in range(10):
        with root(engine) as (connection,current):
            batch=jobs.advance_enrolled(connection,current,source,waves[0],execution,limit=100,work_budget=3)
            assert 0<=batch['used']<=3
            state=batch['state']
        if state['done']:break
    else:pytest.fail('Enrollment scan did not finish')
    assert reference.result(state)['restore_attempt_count']==2
    with root(engine) as (connection,current):
        completed=jobs.advance_enrolled(connection,current,source,waves[0],execution,work_budget=3)
        assert completed['used']==1 and completed['state']==state
        rows=raw.change_page(connection,source,lock=False)
        assert len([row for row in rows if row['kind']=='restore_attempts'])==2
        assert raw.pending(connection,source)


def test_attempt_comparison_detects_change_but_matching_old_values_do_not_certify(pipeline_postgres,monkeypatch):
    engine,factory,_project,source=pipeline_postgres
    waves,_objects,at=seed(factory,source)
    with factory.begin() as session:
        session.add(main.RestoreAttempt(wave_id=waves[0],aws_region='us-east-1',created_at=at))
    settle(engine)
    with engine.begin() as connection:jobs.metadata.create_all(connection)
    execution='f'*32
    with root(engine) as (connection,current):
        jobs.start(connection,current,source,waves[0],execution)
        with pytest.raises(raw.Unavailable,match='REFERENCE_INCOMPLETE'):
            jobs.compare(connection,current,source,waves[0],execution)
    for _ in range(10):
        with root(engine) as (connection,current):state=jobs.advance(connection,current,source,waves[0],execution,limit=1)
        if state['done']:break
    else:pytest.fail('Attempt reference did not complete')
    with root(engine) as (connection,current):
        matching=jobs.compare(connection,current,source,waves[0],execution)
        assert matching['agreement'] and not matching['reader_approved'] and not matching['coverage_verified']
    with factory.begin() as session:
        session.add(main.RestoreAttempt(wave_id=waves[0],aws_region='us-east-1',created_at=at+timedelta(hours=1)))
    with root(engine) as (connection,current):
        assert jobs.compare(connection,current,source,waves[0],execution)['agreement']
    settle(engine)
    with root(engine) as (connection,current):
        result=jobs.compare(connection,current,source,waves[0],execution)
        assert result['different_fields']==['restore_attempt_count','latest_restore_attempt']
        assert not result['agreement'] and not result['reader_approved']
        from app import console_flight_board_inputs as inputs,console_read_panels as panels
        with panels.building(connection,current['tenant_id']) as view:point=inputs.build(view,waves[0])
        for bad,code in (({**point,'source_id':source+1},'POINT_UNAVAILABLE'),
                         ({**point,'source_id':True},'POINT_UNAVAILABLE'),
                         ({**point,'restore_attempt_count':True},'POINT_INCOMPATIBLE'),
                         ({**point,'latest_restore_attempt':{'id':True,'created_at':at}},'POINT_INCOMPATIBLE')):
            monkeypatch.setattr(inputs,'build',lambda *_args,value=bad:value)
            with pytest.raises(raw.Unavailable,match=code):jobs.compare(connection,current,source,waves[0],execution)
