"""Private second pass remains explicitly unfenced and unapproved."""
from datetime import timedelta
import json
import time
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest
from sqlalchemy import delete,select,text,update
from sqlalchemy.exc import DBAPIError

from app import (console_flight_board_attempt_jobs as jobs,console_flight_board_attempt_verify as verify,
                 console_flight_board_attempt_epoch as attempt,console_source_raw_epochs as raw,
                 console_read_models as rm,main)
from test_console_flight_board_inputs import seed
from test_console_pipeline_statistics import pipeline_postgres
from test_console_read_models import settle
from test_console_source_raw_preparation import root
from test_console_source_raw_replay import drain
from test_cost_pricing_reads_postgres import pricing_postgres


def test_second_pass_detects_pending_and_changes_without_certifying(pipeline_postgres,monkeypatch):
    engine,factory,_project,source=pipeline_postgres
    waves,objects,at=seed(factory,source)
    with factory.begin() as session:
        rows=[main.RestoreAttempt(wave_id=waves[0],aws_region='us-east-1',created_at=at),
              main.RestoreAttempt(wave_id=waves[0],aws_region='us-east-1',created_at=at+timedelta(hours=1))]
        session.add_all(rows);session.flush();identity=rows[0].id
    settle(engine)
    with engine.begin() as connection:
        jobs.metadata.create_all(connection);verify.metadata.create_all(connection)
    execution='e'*32
    with root(engine) as (connection,current):
        raw.prepare(connection);raw.prime_groups(connection,[('wave-objects',wave) for wave in waves]);raw.install(connection)
        attempt.install(connection)
        before=connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id==current['tenant_id'],
            rm.ledger.c.entity_type=='restore_attempts',rm.ledger.c.entity_id==identity))
        assert before is not None
    with engine.begin() as connection:
        connection.execute(update(main.RestoreAttempt).where(main.RestoreAttempt.id==identity)
            .values(created_at=at+timedelta(minutes=30)))
        # Suppress only the laboratory row's ordinary wakeup to demonstrate
        # that enrollment and the real Root replay this otherwise missed edit.
        connection.execute(delete(rm.changes).where(rm.changes.c.entity_type=='restore_attempts',rm.changes.c.entity_id==identity))
    with root(engine) as (connection,current):
        args = connection,current,source,waves[0],execution
        assert verify.prepare_unit(*args,work_budget=5)['phase']=='REPLAY_PENDING'
    assert drain(engine,limit=12)>=1
    with root(engine) as (connection,current):
        args = connection,current,source,waves[0],execution
        assert verify.prepare_unit(*args,work_budget=4)['phase']=='DEFERRED'
        step=verify.prepare_unit(*args,work_budget=5)
        assert step['phase']=='ATTEMPTS_STARTED' and step['used']==5
    replay_seen=False
    for _ in range(10):
        with root(engine) as (connection,current):
            step=verify.prepare_unit(connection,current,source,waves[0],execution,work_budget=4)
            assert 0 < step['used'] <= 4
            if step['phase']=='REPLAY_PENDING':
                replay_seen=True
                assert any(row['kind']=='restore_attempts' for row in raw.change_page(connection,source,lock=False))
                with pytest.raises(raw.Unavailable,match='REFERENCE_INCOMPLETE'):
                    verify.start(connection,current,source,waves[0],execution,work_budget=2)
        if step['phase']=='REPLAY_PENDING':
            assert drain(engine,limit=12)>=1
        elif step['phase']=='ATTEMPTS_DRAIN':break
    else:pytest.fail('First attempt pass did not finish')
    assert replay_seen
    drain(engine,limit=12)
    with engine.connect() as connection:
        assert not raw.pending(connection,source)
        after=connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id==current['tenant_id'],
            rm.ledger.c.entity_type=='restore_attempts',rm.ledger.c.entity_id==identity))
        assert json.loads(after)!=json.loads(before)
        assert rm.facts.timestamp(json.loads(after)['board_attempt_created_at'])==rm.facts.timestamp(at+timedelta(minutes=30))
    with root(engine) as (connection,current):
        step=verify.prepare_unit(connection,current,source,waves[0],execution,work_budget=3)
        assert step['phase']=='VERIFY_STARTED' and step['used']==3
        with pytest.raises(raw.Unavailable,match='VERIFY_INCOMPLETE'):
            verify.compare(connection,current,source,waves[0],execution)
        first=verify.advance(connection,current,source,waves[0],execution,work_budget=2)
        assert first['used']==2 and not first['state']['done']
    for _ in range(10):
        with root(engine) as (connection,current):
            result=verify.prepare_unit(connection,current,source,waves[0],execution,work_budget=3)
        if result['phase']=='ATTEMPTS_COMPARED':
            assert result['comparison']['agreement'] and result['projection']['agreement']
            assert not result['reader_approved'] and not result['coverage_verified']
            break
    else:pytest.fail('Unchanged verification pass did not finish')
    result=verify.compare_attempt_in_own_transaction(engine,source,waves[0],execution,budget_seconds=2)
    assert result['agreement'] and not result['coverage_verified'] and not result['reader_approved']
    comparison=verify.compare_attempt_in_own_transaction(engine,source,waves[0],execution,budget_seconds=2,compare_projection=True)
    assert comparison['agreement'] and comparison['projection_agreement']
    assert comparison['projection_different_fields']==[]
    assert not comparison['coverage_verified'] and not comparison['reader_approved']
    fenced=verify.compare_attempt_in_own_transaction(engine,source,waves[0],execution,budget_seconds=2,
        compare_projection=True,fence_wave_objects=True)
    assert fenced['scope']=='ATTEMPTS_AND_WAVE_OBJECTS_LOCKED_INCOMPLETE'
    assert fenced['agreement'] and fenced['projection_agreement']
    assert not fenced['coverage_verified'] and not fenced['reader_approved']
    from app import console_flight_board_inputs as inputs
    original_build=inputs.build
    def divergent(view,wave):
        point=original_build(view,wave)
        return {**point,'restore_attempt_count':point['restore_attempt_count']+1}
    with monkeypatch.context() as changes:
        changes.setattr(inputs,'build',divergent)
        mismatch=verify.compare_attempt_in_own_transaction(engine,source,waves[0],execution,budget_seconds=2,compare_projection=True)
    assert mismatch['agreement'] and not mismatch['projection_agreement']
    assert mismatch['projection_different_fields']==['restore_attempt_count']
    assert not mismatch['coverage_verified'] and not mismatch['reader_approved']
    # Returning from the wrapper has already committed and released its lock.
    with engine.connect() as writer:
        transaction=writer.begin();writer.execute(text("SET LOCAL lock_timeout='250ms'"))
        writer.execute(text('UPDATE restore_attempts SET created_at=created_at WHERE id=:id'),dict(id=identity))
        transaction.rollback()
    original=verify.compare_with_experimental_wave_lock
    def slow_sql_after_lock(*args):
        result=original(*args)
        args[0].execute(text('SELECT pg_sleep(3)'))
        return result
    with monkeypatch.context() as changes:
        changes.setattr(verify,'compare_with_experimental_wave_lock',slow_sql_after_lock)
        with pytest.raises(DBAPIError) as error:
            verify.compare_attempt_in_own_transaction(engine,source,waves[0],execution,budget_seconds=1)
        assert getattr(error.value.orig,'sqlstate',None)=='57014'
    with engine.connect() as writer:
        transaction=writer.begin();writer.execute(text("SET LOCAL lock_timeout='250ms'"))
        writer.execute(text('UPDATE restore_attempts SET created_at=created_at WHERE id=:id'),dict(id=identity))
        transaction.rollback()
    with pytest.raises(ValueError):
        verify.compare_attempt_in_own_transaction(engine,source,waves[0],execution,budget_seconds=3)
    def fail_after_lock(*args):
        original(*args)
        raise RuntimeError('injected after lock')
    with monkeypatch.context() as changes:
        changes.setattr(verify,'compare_with_experimental_wave_lock',fail_after_lock)
        with pytest.raises(RuntimeError,match='injected after lock'):
            verify.compare_attempt_in_own_transaction(engine,source,waves[0],execution,budget_seconds=2)
    with engine.connect() as writer:
        transaction=writer.begin();writer.execute(text("SET LOCAL lock_timeout='250ms'"))
        writer.execute(text('UPDATE restore_attempts SET created_at=created_at WHERE id=:id'),dict(id=identity))
        transaction.rollback()
    with root(engine) as (connection,current):
        savepoint=connection.begin_nested()
        connection.execute(update(raw.keys).where(raw.keys.c.kind=='waves',raw.keys.c.identity_id==waves[0])
            .values(subscribers_json='[]'))
        with pytest.raises(raw.Unavailable,match='VERIFY_SUBSCRIPTION_UNAVAILABLE'):
            verify.compare_with_experimental_wave_lock(connection,current,source,waves[0],execution)
        savepoint.rollback()
    with engine.connect() as writer:
        transaction=writer.begin()
        writer.execute(text('UPDATE restore_attempts SET created_at=created_at WHERE id=:id'),dict(id=identity))
        with root(engine) as (connection,current):
            with pytest.raises(raw.Unavailable,match='VERIFY_WAVE_BUSY'):
                verify.compare_with_experimental_wave_lock(connection,current,source,waves[0],execution)
            # The group lock is acquired first; failure on the second key
            # must release the group savepoint even before this outer commit.
            with pytest.raises(raw.Unavailable,match='VERIFY_WAVE_BUSY'):
                verify.compare_with_experimental_wave_lock(connection,current,source,waves[0],execution,fence_wave_objects=True)
            with engine.connect() as other:
                other_transaction=other.begin();other.execute(text("SET LOCAL lock_timeout='250ms'"))
                other.execute(update(main.ObjectRecord).where(main.ObjectRecord.id==objects[0])
                    .values(size_bytes=main.ObjectRecord.size_bytes+1))
                other_transaction.rollback()
        transaction.rollback()
    with engine.connect() as writer:
        transaction=writer.begin()
        writer.execute(update(main.ObjectRecord).where(main.ObjectRecord.id==objects[0])
            .values(size_bytes=main.ObjectRecord.size_bytes+1))
        with pytest.raises(raw.Unavailable,match='VERIFY_WAVE_BUSY'):
            verify.compare_attempt_in_own_transaction(engine,source,waves[0],execution,budget_seconds=2,
                fence_wave_objects=True)
        with root(engine) as (connection,current):
            with pytest.raises(raw.Unavailable,match='VERIFY_WAVE_BUSY'):
                verify.compare_with_experimental_wave_lock(connection,current,source,waves[0],execution,fence_wave_objects=True)
        transaction.rollback()
    with root(engine) as (connection,current):
        locked=verify.compare_with_experimental_wave_lock(connection,current,source,waves[0],execution)
        assert locked['agreement'] and not locked['coverage_verified'] and not locked['reader_approved']
        assert locked['scope']=='ATTEMPTS_WAVE_LOCKED_INCOMPLETE'
        with engine.begin() as writer:
            writer.execute(text("SET LOCAL lock_timeout='250ms'"))
            with pytest.raises(DBAPIError) as error:
                with writer.begin_nested():
                    writer.execute(text('UPDATE restore_attempts SET created_at=created_at WHERE id=:id'),dict(id=identity))
            assert getattr(error.value.orig,'sqlstate',None)=='55P03'
    with root(engine) as (connection,current):
        locked=verify.compare_with_experimental_wave_lock(connection,current,source,waves[0],execution,fence_wave_objects=True)
        assert locked['scope']=='ATTEMPTS_AND_WAVE_OBJECTS_LOCKED_INCOMPLETE'
        assert not locked['coverage_verified'] and not locked['reader_approved']
        with engine.begin() as writer:
            writer.execute(text("SET LOCAL lock_timeout='250ms'"))
            with pytest.raises(DBAPIError) as error:
                with writer.begin_nested():
                    writer.execute(update(main.ObjectRecord).where(main.ObjectRecord.id==objects[0])
                        .values(size_bytes=main.ObjectRecord.size_bytes+1))
            assert getattr(error.value.orig,'sqlstate',None)=='55P03'
    with engine.connect() as writer:
        transaction=writer.begin();writer.execute(text("SET LOCAL lock_timeout='250ms'"))
        writer.execute(update(main.ObjectRecord).where(main.ObjectRecord.id==objects[0])
            .values(size_bytes=main.ObjectRecord.size_bytes+1))
        transaction.rollback()
    with root(engine) as (connection,current):
        comparison=verify.compare(connection,current,source,waves[0],execution)
        assert comparison['agreement'] and not comparison['coverage_verified'] and not comparison['reader_approved']
        # This deliberately commits an original write after comparison but
        # before the verifier transaction commits. The private comparison is
        # not a commit fence and must never be treated as reader approval.
        with factory.begin() as session:
            session.execute(text("SET LOCAL lock_timeout = '2s'"))
            session.get(main.RestoreAttempt,identity).created_at=at+timedelta(days=1)
    with root(engine) as (connection,current):
        previous=connection.scalar(select(verify.verifications.c.checkpoint_json))
        with pytest.raises(raw.Unavailable,match='VERIFY_CHANGED'):
            verify.advance(connection,current,source,waves[0],execution,work_budget=2)
        with pytest.raises(raw.Unavailable,match='VERIFY_CHANGED'):
            verify.compare(connection,current,source,waves[0],execution)
        assert connection.scalar(select(verify.verifications.c.checkpoint_json))==previous
        assert raw.pending(connection,source)
    # Let the actual consolidator apply and acknowledge the changed attempt;
    # the old first pass remains deliberately stale after the replay.
    assert drain(engine,limit=12)>=1
    with root(engine) as (connection,current):
        assert not raw.pending(connection,source)
        projected=connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id==current['tenant_id'],
            rm.ledger.c.entity_type=='restore_attempts',rm.ledger.c.entity_id==identity))
        assert rm.facts.timestamp(json.loads(projected)['board_attempt_created_at'])==rm.facts.timestamp(at+timedelta(days=1))
        stale=jobs.compare(connection,current,source,waves[0],execution,enroll_attempts=True)
        assert not stale['agreement'] and stale['different_fields']==['latest_restore_attempt']
        assert not stale['coverage_verified'] and not stale['reader_approved']
        # Replace only this test-created verifier to exercise a fresh second
        # pass against the deliberately stale first pass.
        connection.execute(delete(verify.verifications).where(verify.verifications.c.source_id==source,
            verify.verifications.c.wave_id==waves[0]))
        verify.start(connection,current,source,waves[0],execution,work_budget=2)
    for _ in range(10):
        with root(engine) as (connection,current):
            result=verify.advance(connection,current,source,waves[0],execution,work_budget=2)
            assert 1<=result['used']<=2
        if result['state']['done']:break
    else:pytest.fail('Second attempt pass did not finish')
    with root(engine) as (connection,current):
        comparison=verify.compare(connection,current,source,waves[0],execution)
        assert not comparison['agreement'] and not comparison['coverage_verified'] and not comparison['reader_approved']
    mismatch=verify.compare_attempt_in_own_transaction(engine,source,waves[0],execution,budget_seconds=2,compare_projection=True)
    assert not mismatch['agreement'] and mismatch['projection_agreement'] is None and not mismatch['reader_approved']
    with root(engine) as (connection,current):
        connection.execute(delete(verify.verifications).where(verify.verifications.c.source_id==source,
            verify.verifications.c.wave_id==waves[0]))
        verify.start(connection,current,source,waves[0],execution,work_budget=2)
        assert not verify.advance(connection,current,source,waves[0],execution,work_budget=2)['state']['done']
    with factory.begin() as session:
        session.get(main.RestoreAttempt,identity).created_at=at+timedelta(days=2)
    with root(engine) as (connection,current):
        previous=connection.scalar(select(verify.verifications.c.checkpoint_json))
        with pytest.raises(raw.Unavailable,match='VERIFY_CHANGED'):
            verify.advance(connection,current,source,waves[0],execution,work_budget=2)
        assert connection.scalar(select(verify.verifications.c.checkpoint_json))==previous


def test_object_change_during_attempt_point_comparison_is_not_approved(pipeline_postgres,monkeypatch):
    from app import console_flight_board_inputs as inputs
    engine,factory,_project,source=pipeline_postgres
    waves,objects,at=seed(factory,source)
    with factory.begin() as session:
        session.add(main.RestoreAttempt(wave_id=waves[0],aws_region='us-east-1',created_at=at))
    settle(engine)
    with engine.begin() as connection:
        jobs.metadata.create_all(connection);verify.metadata.create_all(connection)
    execution='9'*32
    with root(engine) as (connection,current):
        raw.prepare(connection);raw.prime_groups(connection,[('wave-objects',wave) for wave in waves]);raw.install(connection)
        attempt.install(connection)
        jobs.start_enrolled(connection,current,source,waves[0],execution,work_budget=4)
    for _ in range(20):
        with root(engine) as (connection,current):
            state=jobs.advance_enrolled(connection,current,source,waves[0],execution,work_budget=3)['state']
        if state['done']:break
    else:pytest.fail('First attempt pass did not finish')
    drain(engine,limit=12)
    with root(engine) as (connection,current):
        verify.start(connection,current,source,waves[0],execution,work_budget=2)
    for _ in range(20):
        with root(engine) as (connection,current):
            state=verify.advance(connection,current,source,waves[0],execution,work_budget=3)['state']
        if state['done']:break
    else:pytest.fail('Second attempt pass did not finish')
    original=inputs.build
    def change_after_point(view,wave):
        point=original(view,wave)
        with factory.begin() as session:
            session.execute(text("SET LOCAL lock_timeout='1s'"))
            obj=session.get(main.ObjectRecord,objects[0]);obj.size_bytes+=1
        return point
    monkeypatch.setattr(inputs,'build',change_after_point)
    with pytest.raises(raw.Unavailable,match='VERIFY_CHANGED'):
        verify.compare_attempt_in_own_transaction(engine,source,waves[0],execution,budget_seconds=2,compare_projection=True)
    with engine.connect() as connection:
        assert raw.pending(connection,source)


def test_object_fence_contention_lab_does_not_certify_reader(pipeline_postgres):
    """Small local contention sample, not a production throughput test."""
    engine,factory,_project,source=pipeline_postgres
    waves,objects,at=seed(factory,source)
    with factory.begin() as session:
        session.add(main.RestoreAttempt(wave_id=waves[0],aws_region='us-east-1',created_at=at))
    settle(engine)
    with engine.begin() as connection:
        jobs.metadata.create_all(connection);verify.metadata.create_all(connection)
    execution='8'*32
    with root(engine) as (connection,current):
        raw.prepare(connection);raw.prime_groups(connection,[('wave-objects',wave) for wave in waves]);raw.install(connection)
        attempt.install(connection);jobs.start_enrolled(connection,current,source,waves[0],execution,work_budget=4)
    for _ in range(20):
        with root(engine) as (connection,current):
            state=jobs.advance_enrolled(connection,current,source,waves[0],execution,work_budget=3)['state']
        if state['done']:break
    else:pytest.fail('First attempt pass did not finish')
    drain(engine,limit=12)
    with root(engine) as (connection,current):verify.start(connection,current,source,waves[0],execution,work_budget=2)
    for _ in range(20):
        with root(engine) as (connection,current):state=verify.advance(connection,current,source,waves[0],execution,work_budget=3)['state']
        if state['done']:break
    else:pytest.fail('Second attempt pass did not finish')
    with root(engine) as (connection,current):
        with pytest.raises(raw.Unavailable,match='VERIFY_NOT_CHANGED'):
            verify.restart_changed(connection,current,source,waves[0],execution,work_budget=2)
    start=Barrier(4)
    def writer(identity):
        elapsed=[];start.wait(timeout=10)
        for _ in range(12):
            begin=time.monotonic()
            with engine.begin() as connection:
                connection.execute(text("SET LOCAL lock_timeout='5s'"))
                connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id==identity)
                    .values(size_bytes=main.ObjectRecord.size_bytes+1))
            elapsed.append((time.monotonic()-begin)*1000)
        return elapsed
    def verifier():
        attempts=[];start.wait(timeout=10)
        for _ in range(12):
            begin=time.monotonic()
            try:
                result=verify.compare_attempt_in_own_transaction(engine,source,waves[0],execution,
                    budget_seconds=2,compare_projection=True,fence_wave_objects=True)
                assert not result['coverage_verified'] and not result['reader_approved']
                outcome='unapproved'
            except raw.Unavailable as error:
                outcome=str(error)
                assert any(code in outcome for code in ('VERIFY_WAVE_BUSY','VERIFY_CHANGED','RAW_EPOCH_PENDING'))
            attempts.append((outcome,round((time.monotonic()-begin)*1000,2)))
        return attempts
    with ThreadPoolExecutor(max_workers=4) as pool:
        writes=[pool.submit(writer,identity) for identity in objects[:3]]
        comparisons=pool.submit(verifier)
        durations=sorted(value for future in writes for value in future.result(timeout=30))
        samples=comparisons.result(timeout=30)
    assert len(durations)==36 and len(samples)==12
    print(f'WAVE_FENCE_LAB writers=3 writes=36 writer_ms_p50={durations[len(durations)//2]:.2f} '
          f'writer_ms_max={durations[-1]:.2f} comparisons={samples}')
    with root(engine) as (connection,current):
        with pytest.raises(raw.Unavailable,match='RAW_EPOCH_PENDING'):
            verify.restart_changed(connection,current,source,waves[0],execution,work_budget=2)
    drain(engine,limit=12)
    with root(engine) as (connection,current):
        before=connection.scalar(select(verify.verifications.c.checkpoint_json))
        with pytest.raises(raw.Unavailable,match='CONFLICT_PRESERVED'):
            verify.restart_changed(connection,current,source,waves[0],'7'*32,work_budget=2)
        savepoint=connection.begin_nested()
        restarted=verify.restart_changed(connection,current,source,waves[0],execution,work_budget=2)
        assert restarted['used']==2 and not restarted['reader_approved'] and not restarted['coverage_verified']
        savepoint.rollback()
        assert connection.scalar(select(verify.verifications.c.checkpoint_json))==before
        verify.restart_changed(connection,current,source,waves[0],execution,work_budget=2)
    for _ in range(20):
        with root(engine) as (connection,current):state=verify.advance(connection,current,source,waves[0],execution,work_budget=3)['state']
        if state['done']:break
    else:pytest.fail('Restarted attempt pass did not finish')
    result=verify.compare_attempt_in_own_transaction(engine,source,waves[0],execution,budget_seconds=2,
        compare_projection=True,fence_wave_objects=True)
    assert result['agreement'] and result['projection_agreement']
    assert not result['coverage_verified'] and not result['reader_approved']
