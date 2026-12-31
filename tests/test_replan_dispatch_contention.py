"""PostgreSQL evidence for the source admission fence and transfer writes."""
import pytest
import random
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from fastapi import HTTPException
from sqlalchemy import event, insert, select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import sessionmaker

from app import main
from test_controller_source_lock_boundaries import seed as _seed
from test_restored_transfer_priority import session


def seed(session, kind, label):
    source_id, run_id = _seed(session, kind, label)
    # These tests exercise forecast publication, independently of the
    # separate first-pass repack for a model-version upgrade.
    session.get(main.DynamicPipelineRun, run_id).planner_version = main.CONTINUOUS_LANE_FORECAST_VERSION
    session.commit()
    return source_id, run_id


def test_publication_budget_is_independent_of_history_age():
    now = time.monotonic()
    main._ensure_replan_evidence_fresh(dict(started=now - 20, publication_started=now))
    with pytest.raises(main.DynamicReplanEvidenceChanged, match='publication budget'):
        main._ensure_replan_evidence_fresh(dict(started=now - 20, publication_started=now - 6))


def test_large_inventory_reforecasts_without_rewriting_membership(session, monkeypatch):
    source, run = _seed(session, 'dynamic', 'bounded')
    wave = session.scalar(select(main.Wave).where(main.Wave.pipeline_run_id == run))
    wave.status, wave.batch_job_id = 'RESTORE_SCHEDULED', None
    obj = main.ObjectRecord(source_id=source, wave_id=wave.id, object_key='original',
        size_bytes=1000, state=main.ObjectState.WAVE_ASSIGNED, storage_class='DEEP_ARCHIVE')
    session.add(obj)
    settings = main.runtime_settings(session)
    session.commit()
    session.expire_all()
    monkeypatch.setattr(main, 'REPLAN_REPACK_MAX_ROWS', 0)
    monkeypatch.setattr(main, 'repackage_unsubmitted_dynamic_waves',
        lambda *a, **kw: pytest.fail('unbounded repack'))
    main.replan_dynamic_pipeline(session, settings, _source_id=source)
    session.commit()
    session.expire_all()
    assert session.info['replan_evidence'][0]['calendar_only']
    assert obj.wave_id == wave.id and obj.state == main.ObjectState.WAVE_ASSIGNED
    assert wave.planned_transfer_start_at is not None


def test_publication_timeout_rolls_back_only_current_source(session, monkeypatch):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL statement timeout')
    from app import real_worker
    first, run = seed(session, 'dynamic', 'slow')
    second, _ = seed(session, 'dynamic', 'next')
    main.runtime_settings(session)
    session.commit()
    seen = []
    original = main.wave_configurations.admit_run
    def admit(current, item, **kw):
        seen.append(item.source_id)
        if item.source_id == first:
            assert current.scalar(text("SHOW statement_timeout")) == '3s'
            item.planner_version = 'must rollback'
            current.flush()
            current.execute(text("SET LOCAL statement_timeout = '30ms'"))
            current.execute(text('SELECT pg_sleep(0.2)'))
        return original(current, item, **kw)
    monkeypatch.setattr(main.wave_configurations, 'admit_run', admit)
    real_worker.replan_controller_sources(session)
    assert seen == [first, second]
    assert session.get(main.DynamicPipelineRun, run).planner_version == main.CONTINUOUS_LANE_FORECAST_VERSION
    assert session.scalar(text("SHOW statement_timeout")) == '0'


def test_next_wave_plan_reuses_supplied_history(monkeypatch):
    settings = SimpleNamespace(multipart_part_size_mib=64, max_throughput_mbps=100)
    monkeypatch.setattr(main, 'runtime_settings', lambda _session: settings)
    def unexpected(*_args, **_kwargs):
        pytest.fail('cached history must not be re-read')
    monkeypatch.setattr(main, 'transfer_history_profiles', unexpected)
    monkeypatch.setattr(main, 'hierarchical_lane_capacity_profile', unexpected)
    class Rows:
        def yield_per(self, _count):
            return iter(())
    class Session:
        def scalars(self, _statement):
            # No competing Express scopes in this history reuse scenario.
            return []
        def execute(self, _statement):
            return Rows()
    profiles = {'small': {'samples': 5, 'p75_seconds': 1}}
    result, actual_profiles, actual_settings = main.next_dynamic_wave_plan(
        Session(), 1, 100, 60, 10, _profiles=profiles,
        _lane_profile={'samples': 1, 'effective_mbps': 100})
    assert result is None
    assert actual_profiles is profiles
    assert actual_settings is settings


def test_repack_reads_history_once_for_multiple_waves(session, monkeypatch):
    source_id, run_id = seed(session, 'dynamic', 'repack-reused-history')
    wave = session.scalar(select(main.Wave).where(main.Wave.pipeline_run_id == run_id))
    wave.status = 'RESTORE_SCHEDULED'
    session.add(main.Wave(source_id=source_id, pipeline_run_id=run_id,
                          name='second-repack-wave', max_bytes=10,
                          restore_days=4, restore_tier='BULK', status='RESTORE_SCHEDULED'))
    settings = main.runtime_settings(session)
    session.commit()
    calls = []
    profiles, lane = {}, {'samples': 0, 'effective_mbps': 100}
    monkeypatch.setattr(main, 'transfer_history_profiles',
                        lambda *_args: calls.append('history') or profiles)
    monkeypatch.setattr(main, 'hierarchical_lane_capacity_profile',
                        lambda *_args: calls.append('lane') or lane)
    def next_wave(*_args, **kwargs):
        assert kwargs['_profiles'] is profiles
        assert kwargs['_lane_profile'] is lane
        calls.append('slice')
        return None, profiles, settings
    monkeypatch.setattr(main, 'next_dynamic_wave_plan', next_wave)
    assert main.repackage_unsubmitted_dynamic_waves(
        session, settings, session.get(main.DynamicPipelineRun, run_id), main.utcnow()) == 0
    assert calls == ['history', 'lane', 'slice', 'slice']


def test_streamed_lane_window_matches_previous_semantics_with_legacy_evidence():
    at = datetime(2026, 1, 1, tzinfo=timezone.utc)
    randomizer = random.Random(20261219)
    class Wave:
        id = 1
        transfer_observed_completed_at = None
    class Session:
        def __init__(self, rows):
            self.rows = rows
        def execute(self, statement):
            assert statement.get_execution_options()['yield_per'] == 256
            return iter(self.rows)
    for terminal_offset in (None, -10, 0, 10, 50):
        wave = Wave()
        wave.transfer_observed_completed_at = at + timedelta(seconds=terminal_offset) if terminal_offset is not None else None
        for count in (0, 1, 10, 1000):
            rows = []
            for _ in range(count):
                start = at + timedelta(seconds=randomizer.randrange(-20, 80))
                end_delta = randomizer.choice((None, -2, 0, 2, 10))
                rows.append((start, start + timedelta(seconds=end_delta) if end_delta is not None else None,
                             randomizer.choice((None, 0, 1.5, 30))))
            terminal = wave.transfer_observed_completed_at
            prior = bool(terminal and any(start < terminal for start, _end, _elapsed in rows))
            ends = []
            for start, end, elapsed in rows:
                if end and end > start:
                    ends.append(end)
                elif terminal is not None and (terminal > start or prior):
                    ends.append(max(start, terminal))
                elif float(elapsed or 0) > 0:
                    ends.append(start + timedelta(seconds=float(elapsed)))
                else:
                    ends.append(start)
            expected = (min(row[0] for row in rows), max(ends)) if rows else (None, None)
            assert main.observed_transfer_lane_window(Session(rows), wave) == expected


def test_replan_source_fence_does_not_block_dispatch_foreign_key(session):
    engine = session.get_bind()
    if engine.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL row-lock modes and FK checks are required')
    source_id, run_id = seed(session, 'dynamic', 'replan-dispatch')
    wave_id = session.scalar(select(main.Wave.id).where(main.Wave.pipeline_run_id == run_id))
    session.commit()
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    with factory() as planning, factory() as transfer:
        run = planning.get(main.DynamicPipelineRun, run_id)
        assert main.wave_configurations.admit_run(planning, run, allow_reference_inserts=True)
        transfer.execute(text("SET LOCAL lock_timeout = '500ms'"))
        transfer.execute(insert(main.TransferDispatchBatch).values(source_id=source_id, wave_id=wave_id))
        transfer.commit()
        with factory() as competing:
            with pytest.raises(HTTPException) as error:
                main.wave_configurations.lock_source(competing, source_id, nowait=True)
            assert error.value.status_code == 409
        planning.rollback()


def test_dispatch_fk_contention_before_and_after_with_small_and_large_batches(session):
    engine = session.get_bind()
    if engine.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL row-lock modes and FK checks are required')
    source_id, run_id = seed(session, 'dynamic', 'replan-synthetic-rate')
    wave_id = session.scalar(select(main.Wave.id).where(main.Wave.pipeline_run_id == run_id))
    session.commit()
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    results = {}
    for allow_references in (False, True):
        with factory() as planning:
            main.wave_configurations.lock_source(planning, source_id,
                allow_reference_inserts=allow_references)
            started, accepted, blocked = time.monotonic(), 0, 0
            for index in range(8):
                try:
                    with factory.begin() as transfer:
                        transfer.execute(text("SET LOCAL lock_timeout = '100ms'"))
                        transfer.execute(insert(main.TransferDispatchBatch).values(
                            source_id=source_id, wave_id=wave_id,
                            bytes_planned=1024 if index % 2 == 0 else 1024**3))
                    accepted += 1
                except DBAPIError as error:
                    assert getattr(error.orig, 'sqlstate', None) == '55P03'
                    blocked += 1
            results[allow_references] = (accepted, blocked, time.monotonic() - started)
            planning.rollback()
    print('Synthetic dispatch FK attempts: old=', results[False], 'new=', results[True])
    assert results[False][0:2] == (0, 8)
    assert results[True][0:2] == (8, 0)


@pytest.mark.parametrize('size_bytes', [1024, 1024**3])
def test_transfer_progress_and_batch_continue_while_real_replan_reads_history(session, monkeypatch, size_bytes):
    engine = session.get_bind()
    if engine.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL row-lock modes and FK checks are required')
    source_id, run_id = seed(session, 'dynamic', 'replan-real')
    wave_id = session.scalar(select(main.Wave.id).where(main.Wave.pipeline_run_id == run_id))
    obj = main.ObjectRecord(source_id=source_id, wave_id=wave_id, object_key='test-only',
                            size_bytes=size_bytes, state=main.ObjectState.RESTORED)
    session.add(obj)
    main.runtime_settings(session)
    session.commit()
    obj_id = obj.id
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    entered, release = threading.Event(), threading.Event()
    class StopAfterRead(Exception):
        pass
    def hold_history(*_args, **_kwargs):
        entered.set()
        if not release.wait(10):
            raise TimeoutError('test did not release history')
        raise StopAfterRead()
    monkeypatch.setattr(main, 'transfer_history_profiles', hold_history)
    def planning():
        with factory() as current:
            with pytest.raises(StopAfterRead):
                main.replan_dynamic_pipeline(current, current.get(main.RuntimeSettings, 1), _source_id=source_id)
            current.rollback()
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(planning)
        try:
            assert entered.wait(10), 'planner did not reach the history read'
            with factory.begin() as transfer:
                transfer.execute(text("SET LOCAL lock_timeout = '1s'"))
                transfer.execute(insert(main.TransferDispatchBatch).values(source_id=source_id, wave_id=wave_id))
                transfer.execute(update(main.Wave).where(main.Wave.id == wave_id).values(active_transfer_workers=1))
                transfer.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == obj_id)
                                 .values(transfer_progress_bytes=size_bytes))
        finally:
            release.set()
        future.result(timeout=10)
    with factory() as verify:
        assert verify.get(main.Wave, wave_id).active_transfer_workers == 1
        assert verify.get(main.ObjectRecord, obj_id).transfer_progress_bytes == size_bytes


def test_earlier_wave_update_does_not_lock_transfer_during_later_history_read(session, monkeypatch):
    engine = session.get_bind()
    if engine.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL row-lock proof is required')
    source_id, run_id = seed(session, 'dynamic', 'replan-two-waves')
    first_id = session.scalar(select(main.Wave.id).where(main.Wave.pipeline_run_id == run_id))
    second = main.Wave(source_id=source_id, pipeline_run_id=run_id, name='second-test-wave',
                       max_bytes=10, restore_days=4, restore_tier='BULK', status='RESTORING')
    session.add(second)
    main.runtime_settings(session)
    session.commit()
    second_id = second.id
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    entered, release = threading.Event(), threading.Event()
    class StopAfterRead(Exception):
        pass
    def history(_session, wave):
        if wave.id == second_id:
            entered.set()
            if not release.wait(10):
                raise TimeoutError('test did not release history')
            raise StopAfterRead()
        now = main.utcnow()
        return now - timedelta(minutes=2), now - timedelta(minutes=1)
    monkeypatch.setattr(main, 'observed_transfer_lane_window', history)
    monkeypatch.setattr(main, 'transfer_history_profiles', lambda *_args: {})
    monkeypatch.setattr(main, 'continuous_lane_forecast_profile', lambda *_args: {'samples': 0})
    monkeypatch.setattr(main, 'repackage_unsubmitted_dynamic_waves', lambda *_args: 0)
    def planning():
        with factory() as current:
            with pytest.raises(StopAfterRead):
                main.replan_dynamic_pipeline(current, current.get(main.RuntimeSettings, 1), _source_id=source_id)
            current.rollback()
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(planning)
        try:
            assert entered.wait(10), 'planner did not reach the second wave'
            with factory.begin() as transfer:
                transfer.execute(text("SET LOCAL lock_timeout = '1s'"))
                transfer.execute(update(main.Wave).where(main.Wave.id == first_id).values(active_transfer_workers=1))
        finally:
            release.set()
        future.result(timeout=10)


def test_restore_submission_is_serialized_with_forecast_publication(session, monkeypatch):
    engine = session.get_bind()
    if engine.dialect.name != 'postgresql':
        pytest.skip('Concurrent PostgreSQL transaction proof is required')
    source_id, run_id = seed(session, 'dynamic', 'replan-task-race')
    wave = session.scalar(select(main.Wave).where(main.Wave.pipeline_run_id == run_id))
    original = main.utcnow() + timedelta(days=5)
    wave.status = 'RESTORE_SCHEDULED'
    wave.planned_restore_at = original
    wave.planned_transfer_start_at = original + timedelta(days=1)
    wave.predicted_transfer_seconds = 1
    wave_id = wave.id
    main.runtime_settings(session)
    session.commit()
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    entered, release = threading.Event(), threading.Event()
    thread_id = []
    monkeypatch.setattr(main, 'transfer_history_profiles', lambda *_args: {})
    monkeypatch.setattr(main, 'continuous_lane_forecast_profile', lambda *_args: {'samples': 0})
    monkeypatch.setattr(main, 'repackage_unsubmitted_dynamic_waves', lambda *_args: 0)
    monkeypatch.setattr(main, 'observed_transfer_lane_window', lambda *_args: (None, None))
    def after_query(_connection, _cursor, sql, _parameters, _context, _many):
        lower = ' '.join(sql.lower().split())
        if (thread_id and threading.get_ident() == thread_id[0] and not entered.is_set()
                and lower.startswith('select tasks.id') and 'tasks.wave_id' in lower
                and 'tasks.kind' in lower and 'tasks.state' in lower):
            entered.set()
            if not release.wait(10):
                raise TimeoutError('test did not release task check')
    event.listen(engine, 'after_cursor_execute', after_query)
    def planning():
        thread_id.append(threading.get_ident())
        with factory.begin() as current:
            main.replan_dynamic_pipeline(current, current.get(main.RuntimeSettings, 1), _source_id=source_id)
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(planning)
            try:
                assert entered.wait(10), 'planner did not reach the task existence check'
                with pytest.raises(DBAPIError) as blocked:
                    with factory.begin() as submit:
                        submit.execute(text("SET LOCAL lock_timeout = '1s'"))
                        submit.add(main.Task(wave_id=wave_id, kind='SUBMIT_BATCH_RESTORE', state='READY'))
                        submit.flush()
                assert getattr(blocked.value.orig, 'sqlstate', None) == '55P03'
            finally:
                release.set()
            future.result(timeout=10)
    finally:
        event.remove(engine, 'after_cursor_execute', after_query)
    with factory() as verify:
        published = verify.get(main.Wave, wave_id).planned_restore_at
    with factory.begin() as submit:
        submit.add(main.Task(wave_id=wave_id, kind='SUBMIT_BATCH_RESTORE', state='READY'))
    with factory() as verify:
        assert verify.get(main.Wave, wave_id).planned_restore_at == published


def test_repack_fences_scheduled_wave_before_task_check(session):
    engine = session.get_bind()
    if engine.dialect.name != 'postgresql':
        pytest.skip('Concurrent PostgreSQL transaction proof is required')
    source_id, run_id = seed(session, 'dynamic', 'repack-task-race')
    wave = session.scalar(select(main.Wave).where(main.Wave.pipeline_run_id == run_id))
    wave.status = 'RESTORE_SCHEDULED'
    wave_id = wave.id
    main.runtime_settings(session)
    session.commit()
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    entered, release = threading.Event(), threading.Event()
    thread_id = []
    class StopAfterCheck(Exception):
        pass
    def after_query(_connection, _cursor, sql, _parameters, _context, _many):
        lower = ' '.join(sql.lower().split())
        if (thread_id and threading.get_ident() == thread_id[0]
                and lower.startswith('select tasks.id') and 'tasks.wave_id' in lower):
            entered.set()
            if not release.wait(10):
                raise TimeoutError('test did not release repack task check')
            raise StopAfterCheck()
    event.listen(engine, 'after_cursor_execute', after_query)
    def repack():
        thread_id.append(threading.get_ident())
        with factory() as current:
            with pytest.raises(StopAfterCheck):
                main.repackage_unsubmitted_dynamic_waves(
                    current, current.get(main.RuntimeSettings, 1),
                    current.get(main.DynamicPipelineRun, run_id), main.utcnow())
            current.rollback()
    try:
        with ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(repack)
            try:
                assert entered.wait(10), 'repack did not reach the task check'
                with pytest.raises(DBAPIError) as blocked:
                    with factory.begin() as submit:
                        submit.execute(text("SET LOCAL lock_timeout = '300ms'"))
                        submit.add(main.Task(wave_id=wave_id, kind='SUBMIT_BATCH_RESTORE', state='READY'))
                        submit.flush()
                assert getattr(blocked.value.orig, 'sqlstate', None) == '55P03'
            finally:
                release.set()
            future.result(timeout=10)
    finally:
        event.remove(engine, 'after_cursor_execute', after_query)


def test_existing_restore_task_state_is_fenced_for_publication(session):
    engine = session.get_bind()
    if engine.dialect.name != 'postgresql':
        pytest.skip('Concurrent PostgreSQL transaction proof is required')
    source_id, run_id = seed(session, 'dynamic', 'restore-task-state-race')
    wave = session.scalar(select(main.Wave).where(main.Wave.pipeline_run_id == run_id))
    task = main.Task(wave_id=wave.id, kind='SUBMIT_BATCH_RESTORE', state='FAILED')
    session.add(task)
    session.commit()
    wave_id, task_id = wave.id, task.id
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    with factory.begin() as planning:
        main._lock_restore_task_states(planning, wave_id)
        with pytest.raises(DBAPIError) as blocked:
            with factory.begin() as writer:
                writer.execute(text("SET LOCAL lock_timeout = '300ms'"))
                writer.execute(update(main.Task).where(main.Task.id == task_id).values(state='READY'))
        assert getattr(blocked.value.orig, 'sqlstate', None) == '55P03'
    with factory.begin() as writer:
        writer.execute(update(main.Task).where(main.Task.id == task_id).values(state='READY'))


def test_restore_submitted_during_history_read_keeps_original_restore_time(session, monkeypatch):
    engine = session.get_bind()
    if engine.dialect.name != 'postgresql':
        pytest.skip('Concurrent PostgreSQL transaction proof is required')
    source_id, run_id = seed(session, 'dynamic', 'replan-task-before-fence')
    wave = session.scalar(select(main.Wave).where(main.Wave.pipeline_run_id == run_id))
    original = main.utcnow() + timedelta(days=5)
    wave.status = 'RESTORE_SCHEDULED'
    wave.planned_restore_at = original
    wave.planned_transfer_start_at = original + timedelta(days=1)
    wave.predicted_transfer_seconds = 1
    wave_id = wave.id
    main.runtime_settings(session)
    session.commit()
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    entered, release = threading.Event(), threading.Event()
    monkeypatch.setattr(main, 'transfer_history_profiles', lambda *_args: {})
    monkeypatch.setattr(main, 'continuous_lane_forecast_profile', lambda *_args: {'samples': 0})
    monkeypatch.setattr(main, 'repackage_unsubmitted_dynamic_waves', lambda *_args: 0)
    def history(*_args):
        entered.set()
        if not release.wait(10):
            raise TimeoutError('test did not release history')
        return None, None
    monkeypatch.setattr(main, 'observed_transfer_lane_window', history)
    def planning():
        with factory.begin() as current:
            main.replan_dynamic_pipeline(current, current.get(main.RuntimeSettings, 1), _source_id=source_id)
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(planning)
        try:
            assert entered.wait(10), 'planner did not reach history'
            with factory.begin() as submit:
                submit.execute(text("SET LOCAL lock_timeout = '1s'"))
                submit.add(main.Task(wave_id=wave_id, kind='SUBMIT_BATCH_RESTORE', state='READY'))
        finally:
            release.set()
        future.result(timeout=10)
    with factory() as verify:
        assert verify.get(main.Wave, wave_id).planned_restore_at == original


def test_lost_planner_connection_rolls_back_and_releases_source_fence(session):
    engine = session.get_bind()
    if engine.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL connection interruption proof is required')
    source_id, run_id = seed(session, 'dynamic', 'replan-connection-loss')
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    with factory() as planning:
        run = planning.get(main.DynamicPipelineRun, run_id)
        assert main.wave_configurations.admit_run(planning, run, allow_reference_inserts=True)
        run.planner_version = 'interrupted-must-not-persist'
        planning.flush()
        planning.invalidate()
    with factory.begin() as resumed:
        resumed.execute(text("SET LOCAL lock_timeout = '1s'"))
        assert main.wave_configurations.lock_source(resumed, source_id).id == source_id
        assert resumed.get(main.DynamicPipelineRun, run_id).planner_version != 'interrupted-must-not-persist'


def test_wave_change_during_history_read_discards_prepared_forecast(session, monkeypatch):
    engine = session.get_bind()
    if engine.dialect.name != 'postgresql':
        pytest.skip('Concurrent PostgreSQL transaction proof is required')
    source_id, run_id = seed(session, 'dynamic', 'replan-wave-change')
    wave = session.scalar(select(main.Wave).where(main.Wave.pipeline_run_id == run_id))
    wave.status = 'RESTORE_SCHEDULED'
    original = main.utcnow() + timedelta(days=5)
    wave.planned_restore_at = original
    wave_id = wave.id
    main.runtime_settings(session)
    session.commit()
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    entered, release = threading.Event(), threading.Event()
    monkeypatch.setattr(main, 'transfer_history_profiles', lambda *_args: {})
    monkeypatch.setattr(main, 'continuous_lane_forecast_profile', lambda *_args: {'samples': 0})
    monkeypatch.setattr(main, 'repackage_unsubmitted_dynamic_waves', lambda *_args: 0)
    def history(*_args):
        entered.set()
        if not release.wait(10):
            raise TimeoutError('test did not release history')
        return None, None
    monkeypatch.setattr(main, 'observed_transfer_lane_window', history)
    def planning():
        with factory() as current:
            with pytest.raises(main.DynamicReplanEvidenceChanged):
                main.replan_dynamic_pipeline(current, current.get(main.RuntimeSettings, 1), _source_id=source_id)
            current.rollback()
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(planning)
        try:
            assert entered.wait(10), 'planner did not reach history'
            with factory.begin() as transfer:
                transfer.execute(text("SET LOCAL lock_timeout = '1s'"))
                transfer.execute(update(main.Wave).where(main.Wave.id == wave_id).values(status='RESTORING'))
        finally:
            release.set()
        future.result(timeout=10)
    with factory() as verify:
        wave = verify.get(main.Wave, wave_id)
        assert wave.status == 'RESTORING'
        assert wave.planned_restore_at == original


def test_busy_forecast_wave_is_deferred_without_waiting_for_transfer(session, monkeypatch):
    engine = session.get_bind()
    if engine.dialect.name != 'postgresql':
        pytest.skip('Concurrent PostgreSQL row-lock proof is required')
    source_id, run_id = seed(session, 'dynamic', 'replan-busy-wave')
    wave = session.scalar(select(main.Wave).where(main.Wave.pipeline_run_id == run_id))
    wave.status = 'RESTORE_SCHEDULED'
    wave_id = wave.id
    main.runtime_settings(session)
    session.commit()
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    monkeypatch.setattr(main, 'transfer_history_profiles', lambda *_args: {})
    monkeypatch.setattr(main, 'continuous_lane_forecast_profile', lambda *_args: {'samples': 0})
    monkeypatch.setattr(main, 'repackage_unsubmitted_dynamic_waves', lambda *_args: 0)
    monkeypatch.setattr(main, 'observed_transfer_lane_window', lambda *_args: (None, None))
    with factory.begin() as transfer:
        transfer.execute(update(main.Wave).where(main.Wave.id == wave_id).values(active_transfer_workers=1))
        with factory() as planning:
            planning.execute(text("SET LOCAL statement_timeout = '2s'"))
            with pytest.raises(main.DynamicReplanEvidenceChanged, match='being updated'):
                main.replan_dynamic_pipeline(planning, planning.get(main.RuntimeSettings, 1), _source_id=source_id)
            planning.rollback()
    with factory() as verify:
        assert verify.get(main.Wave, wave_id).active_transfer_workers == 1


def test_transfer_start_during_history_read_rejects_stale_wave_forecast(session, monkeypatch):
    engine = session.get_bind()
    if engine.dialect.name != 'postgresql':
        pytest.skip('Concurrent PostgreSQL transaction proof is required')
    source_id, run_id = seed(session, 'dynamic', 'replan-new-segment')
    wave = session.scalar(select(main.Wave).where(main.Wave.pipeline_run_id == run_id))
    wave.status = 'TRANSFER_DRAINING'
    wave_id = wave.id
    obj = main.ObjectRecord(source_id=source_id, wave_id=wave_id, object_key='new-segment-test',
                            size_bytes=1024, state=main.ObjectState.RESTORED)
    session.add(obj)
    session.flush()
    item = main.TransferQueueItem(source_id=source_id, wave_id=wave_id, object_id=obj.id,
                                  size_bytes=1024, state=main.TransferQueueState.READY)
    session.add(item)
    main.runtime_settings(session)
    session.commit()
    item_id = item.id
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    entered, release = threading.Event(), threading.Event()
    original_history = main.observed_transfer_lane_window
    monkeypatch.setattr(main, 'transfer_history_profiles', lambda *_args: {})
    monkeypatch.setattr(main, 'continuous_lane_forecast_profile', lambda *_args: {'samples': 0})
    monkeypatch.setattr(main, 'repackage_unsubmitted_dynamic_waves', lambda *_args: 0)
    def history(current, selected_wave):
        result = original_history(current, selected_wave)
        entered.set()
        if not release.wait(10):
            raise TimeoutError('test did not release history')
        return result
    monkeypatch.setattr(main, 'observed_transfer_lane_window', history)
    def planning():
        with factory() as current:
            with pytest.raises(main.DynamicReplanEvidenceChanged):
                main.replan_dynamic_pipeline(current, current.get(main.RuntimeSettings, 1), _source_id=source_id)
            current.rollback()
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(planning)
        try:
            assert entered.wait(10), 'planner did not reach history'
            with factory.begin() as transfer:
                transfer.execute(text("SET LOCAL lock_timeout = '1s'"))
                transfer.add(main.TransferLaneSegment(source_id=source_id, wave_id=wave_id,
                    queue_item_id=item_id, worker_slot=1, started_at=main.utcnow()))
                transfer.execute(update(main.Wave).where(main.Wave.id == wave_id).values(active_transfer_workers=1))
        finally:
            release.set()
        future.result(timeout=10)
    with factory() as verify:
        assert verify.get(main.Wave, wave_id).active_transfer_workers == 1
        assert verify.scalar(select(main.TransferLaneSegment.id).where(
            main.TransferLaneSegment.queue_item_id == item_id)) is not None


def test_segment_replacement_with_unchanged_worker_count_uses_dated_snapshot(session, monkeypatch):
    engine = session.get_bind()
    if engine.dialect.name != 'postgresql':
        pytest.skip('Concurrent PostgreSQL transaction proof is required')
    source_id, run_id = seed(session, 'dynamic', 'replan-same-worker-count')
    wave = session.scalar(select(main.Wave).where(main.Wave.pipeline_run_id == run_id))
    wave.status, wave.active_transfer_workers = 'TRANSFER_DRAINING', 1
    wave_id = wave.id
    ids = []
    for index in range(2):
        obj = main.ObjectRecord(source_id=source_id, wave_id=wave_id, object_key=f'swap-{index}',
                                size_bytes=1024, state=main.ObjectState.RESTORED)
        session.add(obj); session.flush()
        item = main.TransferQueueItem(source_id=source_id, wave_id=wave_id, object_id=obj.id,
                                      size_bytes=1024, state=main.TransferQueueState.READY)
        session.add(item); session.flush(); ids.append(item.id)
    old = main.TransferLaneSegment(source_id=source_id, wave_id=wave_id, queue_item_id=ids[0],
                                   worker_slot=1, started_at=main.utcnow() - timedelta(seconds=5))
    session.add(old); main.runtime_settings(session); session.commit()
    old_id = old.id
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    entered, release = threading.Event(), threading.Event()
    original_history = main.observed_transfer_lane_window
    monkeypatch.setattr(main, 'transfer_history_profiles', lambda *_args: {})
    monkeypatch.setattr(main, 'continuous_lane_forecast_profile', lambda *_args: {'samples': 0})
    monkeypatch.setattr(main, 'repackage_unsubmitted_dynamic_waves', lambda *_args: 0)
    def history(current, selected_wave):
        result = original_history(current, selected_wave)
        entered.set()
        if not release.wait(10):
            raise TimeoutError('test did not release history')
        return result
    monkeypatch.setattr(main, 'observed_transfer_lane_window', history)
    def planning():
        with factory.begin() as current:
            main.replan_dynamic_pipeline(current, current.get(main.RuntimeSettings, 1), _source_id=source_id)
            assert current.info['replan_evidence'][0]['captured_at'] is not None
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(planning)
        try:
            assert entered.wait(10), 'planner did not reach history'
            with factory.begin() as transfer:
                transfer.execute(text("SET LOCAL lock_timeout = '1s'"))
                transfer.get(main.TransferLaneSegment, old_id).completed_at = main.utcnow()
                transfer.add(main.TransferLaneSegment(source_id=source_id, wave_id=wave_id,
                    queue_item_id=ids[1], worker_slot=1, started_at=main.utcnow()))
        finally:
            release.set()
        future.result(timeout=10)


def test_delivery_before_segment_settlement_uses_dated_snapshot(session, monkeypatch):
    engine = session.get_bind()
    if engine.dialect.name != 'postgresql':
        pytest.skip('Concurrent PostgreSQL transaction proof is required')
    source_id, run_id = seed(session, 'dynamic', 'replan-object-history-change')
    wave_id = session.scalar(select(main.Wave.id).where(main.Wave.pipeline_run_id == run_id))
    obj = main.ObjectRecord(source_id=source_id, wave_id=wave_id, object_key='in-flight-test',
                            size_bytes=1024, state=main.ObjectState.TRANSFERRING)
    session.add(obj); main.runtime_settings(session); session.commit()
    object_id = obj.id
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    entered, release = threading.Event(), threading.Event()
    monkeypatch.setattr(main, 'repackage_unsubmitted_dynamic_waves', lambda *_args: 0)
    def history(*_args):
        entered.set()
        if not release.wait(10):
            raise TimeoutError('test did not release history')
        return {}
    monkeypatch.setattr(main, 'transfer_history_profiles', history)
    def planning():
        with factory.begin() as current:
            main.replan_dynamic_pipeline(current, current.get(main.RuntimeSettings, 1), _source_id=source_id)
            assert current.info['replan_evidence'][0]['captured_at'] is not None
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(planning)
        try:
            assert entered.wait(10), 'planner did not reach history'
            with factory.begin() as transfer:
                transfer.execute(text("SET LOCAL lock_timeout = '1s'"))
                transfer.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == object_id).values(
                    state=main.ObjectState.TRANSFERRED, transferred_at=main.utcnow(), transfer_elapsed_seconds=2))
        finally:
            release.set()
        future.result(timeout=10)


def test_concurrent_delivery_is_excluded_from_consistent_dated_snapshot(session, monkeypatch):
    engine = session.get_bind()
    if engine.dialect.name != 'postgresql':
        pytest.skip('Concurrent PostgreSQL transaction proof is required')
    source_id, run_id = seed(session, 'dynamic', 'replan-after-check')
    wave_id = session.scalar(select(main.Wave.id).where(main.Wave.pipeline_run_id == run_id))
    obj = main.ObjectRecord(source_id=source_id, wave_id=wave_id, object_key='after-check-test',
                            size_bytes=1024, state=main.ObjectState.TRANSFERRING)
    session.add(obj); main.runtime_settings(session); session.commit()
    object_id = obj.id
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    entered, release = threading.Event(), threading.Event()
    original_profiles = main.transfer_history_profiles
    def history(reader, *args):
        entered.set()
        if not release.wait(10):
            raise TimeoutError('test did not release snapshot read')
        return original_profiles(reader, *args)
    monkeypatch.setattr(main, 'transfer_history_profiles', history)
    def planning():
        with factory() as current:
            return main._read_replan_evidence(current, run_id, source_id, 64, 100)
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(planning)
        try:
            assert entered.wait(10), 'planner did not establish snapshot'
            with factory.begin() as transfer:
                transfer.execute(text("SET LOCAL lock_timeout = '1s'"))
                transfer.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == object_id).values(
                    state=main.ObjectState.TRANSFERRED, transferred_at=main.utcnow(), transfer_elapsed_seconds=2))
        finally:
            release.set()
        evidence = future.result(timeout=10)
    assert evidence['captured_at'] is not None
    assert evidence['profiles'] == {}
    assert evidence['histories'][wave_id][0][1] is None
    main._ensure_replan_evidence_fresh(evidence)


def test_history_older_than_thirty_seconds_is_not_published(monkeypatch):
    monkeypatch.setattr(main.time, 'monotonic', lambda: 130.001)
    with pytest.raises(main.DynamicReplanEvidenceChanged, match='older than 30 seconds'):
        main._ensure_replan_evidence_fresh({'started': 100.0})


def test_fifo_repack_collects_history_once_before_any_source_lock(session, monkeypatch):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL source lock proof')
    source_id, run_id = _seed(session, 'dynamic', 'queued-repack')
    wave = session.scalar(select(main.Wave).where(main.Wave.pipeline_run_id == run_id))
    wave.status = 'RESTORE_SCHEDULED'
    wave.batch_job_id = None
    queued = main.DynamicPipelineRun(source_id=source_id, status='QUEUED', scheduled_restores=True)
    session.add(queued)
    settings = main.runtime_settings(session)
    session.commit()
    calls = []
    factory = sessionmaker(bind=session.bind)

    def observe(name, original):
        def wrapped(reader, *args):
            assert reader.scalar(text('SHOW transaction_read_only')) == 'on'
            with factory.begin() as other:
                main.wave_configurations.lock_source(other, source_id, nowait=True)
            calls.append(name)
            return original(reader, *args)
        return wrapped

    for name in ('transfer_history_profiles', 'hierarchical_lane_capacity_profile'):
        monkeypatch.setattr(main, name, observe(name, getattr(main, name)))
    main.replan_dynamic_pipeline(session, settings, _source_id=source_id)
    session.commit()
    assert calls == ['transfer_history_profiles', 'hierarchical_lane_capacity_profile']
    assert queued.status == 'QUEUED'
    assert session.get(main.DynamicPipelineRun, run_id).planner_version == main.CONTINUOUS_LANE_FORECAST_VERSION


@pytest.mark.parametrize('kind', ['settings', 'source', 'run'])
def test_operational_change_during_snapshot_defers_publication(session, monkeypatch, kind):
    engine = session.get_bind()
    if engine.dialect.name != 'postgresql':
        pytest.skip('Concurrent PostgreSQL transaction proof is required')
    source_id, run_id = seed(session, 'dynamic', f'replan-{kind}-change')
    settings_id = main.runtime_settings(session).id
    session.commit()
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    entered, release = threading.Event(), threading.Event()
    def history(*_args):
        entered.set()
        if not release.wait(10):
            raise TimeoutError('test did not release snapshot')
        return {}
    monkeypatch.setattr(main, 'transfer_history_profiles', history)
    monkeypatch.setattr(main, 'continuous_lane_forecast_profile', lambda *_args: {'samples': 0})
    def planning():
        with factory() as current:
            with pytest.raises(main.DynamicReplanEvidenceChanged):
                main.replan_dynamic_pipeline(current, current.get(main.RuntimeSettings, settings_id), _source_id=source_id)
            current.rollback()
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(planning)
        try:
            assert entered.wait(10)
            with factory.begin() as writer:
                writer.execute(text("SET LOCAL lock_timeout = '1s'"))
                if kind == 'settings':
                    row = writer.get(main.RuntimeSettings, settings_id)
                    row.max_throughput_mbps += 1
                elif kind == 'source':
                    writer.get(main.Source, source_id).name += '-changed'
                else:
                    writer.get(main.DynamicPipelineRun, run_id).target_max_bytes += 1
        finally:
            release.set()
        future.result(timeout=10)
