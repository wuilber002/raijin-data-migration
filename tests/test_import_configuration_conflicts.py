"""Local-only creation, bounded whole-transaction retries and fresh guards."""
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from sqlalchemy import event, func, select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session

from app import main as m, wave_configurations as config
from app.main import release_dynamic_restore_horizon as controller_release
from test_restored_transfer_priority import session
from test_wave_configurations import inventory
from test_import_missing_reports import approved, payload as missing_payload, request


def payload(source, objects):
    return m.PrioritizedWaveImport(content='\n'.join(
        f's3://{source.s3_bucket}/{obj.object_key}' for obj in objects[:3]),
        max_bytes=100, restore_days=4, restore_tier='BULK')


def conflict(sqlstate):
    error = DBAPIError('conflict injected after local writes', {}, Exception('conflict'))
    error.orig = SimpleNamespace(sqlstate=sqlstate)
    return error


def assert_empty(current):
    for model in (m.WaveCreationConfiguration, m.DynamicPipelineRun, m.ImportPipelineItem, m.Wave, m.Task):
        assert current.scalar(select(func.count()).select_from(model)) == 0
    assert current.scalar(select(func.count(m.Event.id)).where(
        m.Event.kind.in_(['WAVE_CONFIGURATION_CREATED', 'IMPORT_CONTINUOUS_PIPELINE_STARTED']))) == 0


def test_creation_does_not_run_global_scheduler_or_submit_restore(inventory, monkeypatch):
    current, source, objects = inventory
    def forbidden(*_args, **_kwargs):
        pytest.fail('A local configuration request must not run the global restore scheduler')
    monkeypatch.setattr(m, 'release_dynamic_restore_horizon', forbidden)
    result = m.create_import_continuous_pipeline(source.id, payload(source, objects), current)
    assert result['objects'] == 3 and result['waves'] == 1
    assert current.scalar(select(func.count(m.Task.id))) == 0
    assert current.scalar(select(func.count(m.WaveCreationConfiguration.id))) == 1


def test_response_serialization_does_not_query_or_retry_after_commit(inventory):
    current, source, objects = inventory
    source_id, data = source.id, payload(source, objects)
    current.commit()
    committed = []
    def mark_commit(_session): committed.append(True)
    def refuse_post_commit_sql(*_args):
        assert not committed, 'No ORM/SQL response reads after durable commit'
    with Session(current.bind, expire_on_commit=True) as requester:
        event.listen(requester, 'after_commit', mark_commit)
        event.listen(current.bind, 'before_cursor_execute', refuse_post_commit_sql)
        try:
            result = m.create_import_continuous_pipeline(source_id, data, requester)
            assert committed == [True] and result['objects'] == 3
        finally:
            event.remove(current.bind, 'before_cursor_execute', refuse_post_commit_sql)


def test_controller_releases_committed_import_without_a_second_creation(inventory):
    current, source, objects = inventory
    result = m.create_import_continuous_pipeline(source.id, payload(source, objects), current)
    assert current.scalar(select(func.count(m.Task.id))) == 0
    now = m.utcnow()
    # SQLite drops timezone metadata on round trips; the existing scheduler
    # tests pass a matching naive clock there. Production PostgreSQL keeps UTC.
    if current.bind.dialect.name == 'sqlite': now = now.replace(tzinfo=None)
    assert controller_release(current, m.runtime_settings(current), now=now) == 1
    current.commit()
    assert current.scalar(select(func.count(m.Task.id)).where(m.Task.kind == 'SUBMIT_BATCH_RESTORE')) == 1
    assert controller_release(current, m.runtime_settings(current), now=now) == 0
    current.commit()
    assert current.scalar(select(func.count(m.WaveCreationConfiguration.id))) == 1
    assert current.get(m.DynamicPipelineRun, result['pipeline_run_id']) is not None


@pytest.mark.parametrize('sqlstate', ['55P03', '40P01', '40001'])
def test_conflict_rolls_back_before_wait_and_retries_whole_creation_once(inventory, monkeypatch, sqlstate):
    current, source, objects = inventory
    data = payload(source, objects)
    calls, sleeps = [], []
    real = m.materialize_dynamic_pipeline_horizon
    def materialize(*args, **kwargs):
        # Configuration, run and all reservations exist but are NOT durable.
        calls.append(current.scalar(select(func.count(m.WaveCreationConfiguration.id))))
        assert current.scalar(select(func.count(m.ImportPipelineItem.id))) == 3
        if len(calls) == 1:
            raise conflict(sqlstate)
        return real(*args, **kwargs)
    def pause(delay):
        assert not current.in_transaction(), 'Retry backoff must not hold locks'
        sleeps.append(delay)
    monkeypatch.setattr(m, 'materialize_dynamic_pipeline_horizon', materialize)
    monkeypatch.setattr(m.time, 'sleep', pause)
    result = m.create_import_continuous_pipeline(source.id, data, current)
    assert calls == [1, 1] and sleeps == [0.2]
    assert result['objects'] == 3
    assert current.scalar(select(func.count(m.DynamicPipelineRun.id))) == 1
    assert current.scalar(select(func.count(m.Wave.id))) == 1
    assert current.scalar(select(func.count(m.Task.id))) == 0
    assert current.scalar(select(func.count(m.Event.id)).where(m.Event.kind == 'WAVE_CONFIGURATION_CREATED')) == 1


@pytest.mark.parametrize('sqlstate', ['55P03', '40P01', '40001'])
def test_exhausted_conflicts_are_explicit_409_without_partial_creation(inventory, monkeypatch, sqlstate):
    current, source, objects = inventory
    source_id, data = source.id, payload(source, objects)
    attempts, delays = [], []
    def fail(*_args, **_kwargs):
        attempts.append(1)
        raise conflict(sqlstate)
    def pause(delay):
        assert not current.in_transaction()
        delays.append(delay)
    monkeypatch.setattr(m, 'materialize_dynamic_pipeline_horizon', fail)
    monkeypatch.setattr(m.time, 'sleep', pause)
    with pytest.raises(HTTPException) as error:
        m.create_import_continuous_pipeline(source_id, data, current)
    assert error.value.status_code == 409
    assert error.value.headers['X-Raijin-Error-Code'] == config.SOURCE_BUSY_CODE
    assert len(attempts) == 3 and delays == [0.2, 0.5]
    assert not current.in_transaction()
    assert_empty(current)


@pytest.mark.parametrize('sqlstate', ['57014', '23505', '08006'])
def test_timeout_constraint_and_ambiguous_connection_errors_are_not_replayed(inventory, monkeypatch, sqlstate):
    current, source, objects = inventory
    attempts = []
    def fail(*_args, **_kwargs):
        attempts.append(1)
        raise conflict(sqlstate)
    monkeypatch.setattr(m, 'materialize_dynamic_pipeline_horizon', fail)
    monkeypatch.setattr(m.time, 'sleep', lambda _delay: pytest.fail('Unsafe automatic replay'))
    with pytest.raises(DBAPIError):
        m.create_import_continuous_pipeline(source.id, payload(source, objects), current)
    assert len(attempts) == 1
    current.rollback()
    assert_empty(current)


@pytest.mark.parametrize('change', ['archived', 'object-unavailable', 'consent-withdrawn'])
def test_retries_revalidate_archival_selection_and_audited_consent(inventory, monkeypatch, change):
    current, source, objects = inventory
    data = payload(source, objects)
    if change == 'consent-withdrawn':
        _report, data = approved(current, source, missing_payload(source, objects))
    source_id, object_id = source.id, objects[0].id
    current.commit()
    attempts = []
    def fail(*_args, **_kwargs):
        attempts.append(1)
        raise conflict('40P01')
    def change_while_unlocked(_delay):
        assert not current.in_transaction()
        with Session(current.bind) as other:
            if change == 'archived':
                other.get(m.Source, source_id).archived_at = m.utcnow()
            elif change == 'object-unavailable':
                other.get(m.ObjectRecord, object_id).state = m.ObjectState.TRANSFERRED
            else:
                from app import import_missing_reports as reports
                other.execute(update(reports.reports).values(confirmed_at=None))
            other.commit()
    monkeypatch.setattr(m, 'materialize_dynamic_pipeline_horizon', fail)
    monkeypatch.setattr(m.time, 'sleep', change_while_unlocked)
    with pytest.raises(HTTPException) as error:
        m.create_import_continuous_pipeline(source_id, data, current, request())
    assert error.value.status_code == 409 and len(attempts) == 1
    current.rollback()
    assert_empty(current)


@pytest.mark.parametrize('change', ['unlock', 'archived', 'object-unavailable'])
def test_real_postgres_nowait_retry_sees_fresh_committed_state(inventory, monkeypatch, change):
    current, source, objects = inventory
    if current.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL row locks only')
    source_id, object_id, data = source.id, objects[0].id, payload(source, objects)
    current.commit()
    delays = []
    with Session(current.bind) as holder, Session(current.bind) as requester:
        # Cache the old active state, then contend against an actual row lock.
        requester.get(m.Source, source_id)
        config.lock_source(holder, source_id)
        def release_after_rollback(delay):
            assert not requester.in_transaction()
            delays.append(delay)
            if change == 'archived':
                holder.get(m.Source, source_id).archived_at = m.utcnow()
            elif change == 'object-unavailable':
                holder.get(m.ObjectRecord, object_id).state = m.ObjectState.TRANSFERRED
            holder.commit()
        monkeypatch.setattr(m.time, 'sleep', release_after_rollback)
        if change == 'unlock':
            result = m.create_import_continuous_pipeline(source_id, data, requester)
            assert result['objects'] == 3
            assert requester.scalar(select(func.count(m.WaveCreationConfiguration.id))) == 1
        else:
            with pytest.raises(HTTPException) as error:
                m.create_import_continuous_pipeline(source_id, data, requester)
            assert error.value.status_code == 409
            requester.rollback()
            assert_empty(requester)
        assert delays == [0.2]


def test_other_source_lock_does_not_block_local_import_registration(inventory):
    current, source, objects = inventory
    if current.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL row locks only')
    other = m.Source(name='other', s3_bucket='other', aws_region='us-east-1', destination_bucket='other')
    current.add(other)
    current.commit()
    other_id, source_id, data = other.id, source.id, payload(source, objects)
    current.commit()
    with Session(current.bind) as holder, Session(current.bind) as requester:
        config.lock_source(holder, other_id)
        requester.execute(text("SET statement_timeout = '3s'"))
        result = m.create_import_continuous_pipeline(source_id, data, requester)
        assert result['objects'] == 3
        assert requester.scalar(select(func.count(m.Task.id))) == 0


@pytest.mark.parametrize('sqlstate', ['40P01', '40001'])
def test_postgres_aborted_transaction_is_rolled_back_before_retry(inventory, monkeypatch, sqlstate):
    current, source, objects = inventory
    if current.bind.dialect.name != 'postgresql':
        pytest.skip('Actual PostgreSQL aborted-transaction contract')
    real = m.materialize_dynamic_pipeline_horizon
    attempts = []
    def materialize(*args, **kwargs):
        attempts.append(1)
        if len(attempts) == 1:
            # Real server-side error/failed transaction, without racing or
            # terminating any backend. Not an actual manufactured deadlock.
            current.execute(text("DO $$ BEGIN RAISE EXCEPTION USING ERRCODE = '" + sqlstate + "'; END $$;"))
        return real(*args, **kwargs)
    def pause(_delay):
        assert not current.in_transaction()
    monkeypatch.setattr(m, 'materialize_dynamic_pipeline_horizon', materialize)
    monkeypatch.setattr(m.time, 'sleep', pause)
    result = m.create_import_continuous_pipeline(source.id, payload(source, objects), current)
    assert len(attempts) == 2 and result['objects'] == 3
    assert current.scalar(select(func.count(m.WaveCreationConfiguration.id))) == 1
    assert current.scalar(select(func.count(m.ImportPipelineItem.id))) == 3
