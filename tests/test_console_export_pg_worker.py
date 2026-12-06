"""Real bounded provider -> committed parts -> signed native output, local PG."""
from dataclasses import replace
import hashlib
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import select, text, update

from app import main, maintenance
from app import console_export_jobs as jobs, console_export_resources as resources
from app import console_export_runtime as runtime, console_export_store as files
from app import console_export_pg_worker as worker, console_export_pg_attempts as attempts
from app import console_export_pg_csv as csv
from test_console_export_pg_csv import csv_database, data, legacy


@pytest.fixture(scope='module')
def worker_database(csv_database):
    engine, schema = csv_database
    jobs.metadata.create_all(engine)
    resources.metadata.create_all(engine)
    with engine.begin() as connection:
        attempts.install(connection)
    return engine, schema


@pytest.fixture
def service(data, worker_database, tmp_path):
    engine, schema = worker_database
    tables = list(jobs.metadata.sorted_tables) + list(resources.metadata.sorted_tables) + [attempts.attempts]
    with engine.begin() as connection:
        connection.execute(text('TRUNCATE ' + ','.join(f'"{schema}"."{table.name}"' for table in tables) + ' CASCADE'))
    store = files.Store(tmp_path / 'native-worker-output')
    store.initialize()
    store.bind_identity('e' * 32)
    config = runtime.Config(store, 'a' * 64, 'd' * 32, 'e' * 32)
    with engine.begin() as connection:
        resources.configure(connection, tenant='native-worker-tests', binding=config.binding, enabled=True,
            policy=replace(resources.Policy(min_free_bytes=1), global_jobs=8, owner_jobs=8))
    def enroll(kind='source-inventory', scope=1, *, byte_limit=8 * files.PART_BYTES):
        with engine.begin() as connection:
            job = resources.request(connection, binding=config.binding, owner=7, kind=kind, scope=scope,
                request_key=uuid4().hex, byte_limit=byte_limit, input_limit=attempts.META_BYTES, retention_seconds=3600)
            attempts.enroll(connection, job['job_id'], config)
        return job['job_id']
    return SimpleNamespace(engine=engine, store=store, config=config, enroll=enroll, data=data)


def state(service, identity):
    with service.engine.connect() as connection:
        return (jobs._get(connection, identity), attempts._get(connection, identity), resources.state(connection))


def output(service, ready):
    return b''.join(jobs.output(service.engine, service.store, ready,
        signing_key=service.config.signing_key, signing_generation=service.config.signing_generation))


def cleanup(service, identity):
    for _ in range(30):
        with service.engine.begin() as connection:
            if attempts.cleanup(connection, identity, service.config):
                return
    pytest.fail('Native worker cleanup did not converge')


@pytest.mark.parametrize('kind', sorted(csv.point.KINDS))
def test_five_actual_providers_execute_and_sign_without_test_publication_helpers(service, kind):
    scope = 0 if kind in {'tasks', 'events'} else 1
    identity = service.enroll(kind, scope)
    ready = worker.execute(service.engine, identity, service.config)
    assert ready['state'] == 'READY' and ready['point']['protocol'] == 2
    assert output(service, ready) == legacy(service.data, kind, scope)
    job, attempt, charged = state(service, identity)
    assert attempt['state'] == 'DONE'
    assert job['size_bytes'] == attempt['eof_bytes'] == len(output(service, ready))
    assert charged['reserved_jobs'] == 1


def test_multi_part_text_splits_inside_rows_and_preserves_exact_bytes_counters_and_intents(service, monkeypatch):
    with service.engine.begin() as connection:
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1).values(
            metadata_json='😀,"\n' * 400000))
    expected = legacy(service.data, 'source-inventory', 1)
    identity = service.enroll()
    written, original = [], service.store.write_part
    def check_intent(job_id, ordinal, body):
        with service.engine.connect() as connection:
            intent = jobs._intent(connection, job_id, ordinal)
            assert intent['state'] == 'PLANNED'
            assert intent['sha256'] == hashlib.sha256(body).hexdigest()
            assert intent['planned_transaction'] != jobs._transaction(connection)
        assert 0 < len(body) <= files.PART_BYTES
        written.append(len(body))
        return original(job_id, ordinal, body)
    monkeypatch.setattr(service.store, 'write_part', check_intent)
    ready = worker.execute(service.engine, identity, service.config, limits=worker.Limits(bytes_per_second=1024**3))
    assert output(service, ready) == expected and len(written) > 2
    assert all(size == files.PART_BYTES for size in written[:-1])
    assert state(service, identity)[1]['eof_rows'] == 2


def test_empty_manifest_is_signed_with_no_zero_byte_part(service):
    with service.engine.begin() as connection:
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.wave_id == 1).values(wave_id=None))
    identity = service.enroll('wave-manifest', 1)
    ready = worker.execute(service.engine, identity, service.config)
    assert ready['state'] == 'READY' and ready['size_bytes'] == ready['next_part'] == 0
    assert output(service, ready) == b''
    assert state(service, identity)[1]['eof_rows'] == 0


def test_maintenance_after_first_part_fences_attempt_and_retry_needs_proven_cleanup(service, monkeypatch):
    with service.engine.begin() as connection:
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1).values(metadata_json='x' * (2 * files.PART_BYTES)))
    identity = service.enroll()
    write = service.store.write_part
    def pause(*args):
        part = write(*args)
        maintenance.enter(service.engine, actor='test', reason='checkpoint')
        return part
    monkeypatch.setattr(service.store, 'write_part', pause)
    with pytest.raises(jobs.Unavailable, match='SNAPSHOT_MAINTENANCE'):
        worker.execute(service.engine, identity, service.config)
    job, attempt, charged = state(service, identity)
    assert job['state'] == 'BUILDING' and job['next_part'] == 1
    assert attempt['state'] == 'RETIRING' and charged['reserved_jobs'] == 1
    with pytest.raises(jobs.Unavailable, match='ATTEMPT_NOT_QUEUED'):
        worker.execute(service.engine, identity, service.config)
    cleanup(service, identity)
    assert state(service, identity)[1]['state'] == 'QUEUED'


def test_crash_after_physical_write_leaves_committed_plan_and_does_not_resume_old_snapshot(service, monkeypatch):
    identity = service.enroll()
    write = service.store.write_part
    def crash(*args):
        write(*args)
        raise RuntimeError('secret credentials and CSV content MUST NOT escape')
    monkeypatch.setattr(service.store, 'write_part', crash)
    with pytest.raises(jobs.Unavailable, match='^EXPORT_NATIVE_EXECUTION_FAILED$'):
        worker.execute(service.engine, identity, service.config)
    job, attempt, charged = state(service, identity)
    assert job['next_part'] == 0 and attempt['state'] == 'RETIRING'
    with service.engine.connect() as connection:
        assert jobs._intent(connection, identity, 0)['state'] == 'PLANNED'
    cleanup(service, identity)
    monkeypatch.setattr(service.store, 'write_part', write)
    ready = worker.execute(service.engine, identity, service.config)
    assert output(service, ready) == legacy(service.data, 'source-inventory', 1)
    assert state(service, identity)[1]['epoch'] == 2
    assert state(service, identity)[2]['output_bytes'] == charged['output_bytes']


def test_byte_quota_exhaustion_is_terminal_and_remains_charged_until_retirement(service):
    identity = service.enroll(byte_limit=1)
    with pytest.raises(jobs.Unavailable, match='BYTE_ADMISSION_EXCEEDED'):
        worker.execute(service.engine, identity, service.config)
    job, attempt, charged = state(service, identity)
    assert job['state'] == 'FAILED' and job['error_code'] == 'EXPORT_BYTE_ADMISSION_EXCEEDED'
    assert attempt['state'] == 'RETIRING'
    cleanup(service, identity)
    assert state(service, identity)[1]['state'] == 'STOPPED'
    assert state(service, identity)[2]['reserved_jobs'] == charged['reserved_jobs'] == 1


def test_same_database_allows_only_one_actual_native_reader_across_distinct_jobs(service, monkeypatch):
    first, second = service.enroll(), service.enroll('source-inventory', 2)
    original, seen = csv._generate, []
    def competing(snapshot, kind, scope):
        seen.append(scope)
        if scope == 1:
            with pytest.raises(jobs.Unavailable, match='NATIVE_READER_BUSY'):
                worker.execute(service.engine, second, service.config)
        yield from original(snapshot, kind, scope)
    monkeypatch.setattr(csv, '_generate', competing)
    ready = worker.execute(service.engine, first, service.config)
    assert seen == [1] and output(service, ready) == legacy(service.data, 'source-inventory', 1)
    assert state(service, second)[1]['state'] == 'RETIRING'
    cleanup(service, second)
    monkeypatch.setattr(csv, '_generate', original)
    assert worker.execute(service.engine, second, service.config)['state'] == 'READY'


def test_output_pacing_is_independent_of_root_and_remains_bounded(service):
    identity = service.enroll()
    current, waits = [0.0], []
    def sleep(delay):
        assert 0 < delay <= .05
        waits.append(delay)
        current[0] += delay
    ready = worker.execute(service.engine, identity, service.config,
        limits=worker.Limits(bytes_per_second=65536), clock=lambda: current[0], sleep=sleep)
    assert waits and current[0] >= ready['size_bytes'] / 65536


def test_low_disk_headroom_does_not_even_begin_an_attempt(service, monkeypatch):
    identity = service.enroll()
    monkeypatch.setattr(service.store, 'available_bytes', lambda: 1)
    with pytest.raises(jobs.Unavailable, match='STORAGE_HEADROOM_LOW'):
        worker.execute(service.engine, identity, service.config)
    assert state(service, identity)[1]['epoch'] == 0
    assert state(service, identity)[0]['revision'] == 1


def test_ordinary_rows_do_not_poll_or_reflect_the_control_schema_per_row(service, monkeypatch):
    with service.engine.begin() as connection:
        connection.execute(main.ObjectRecord.__table__.insert(), [dict(id=100+index,source_id=1,
            object_key=f'normal-{index:05d}', size_bytes=1) for index in range(1024)])
    calls, original = [], attempts.Participant.check
    def observed(self, connection):
        calls.append(1)
        return original(self, connection)
    monkeypatch.setattr(attempts.Participant, 'check', observed)
    identity = service.enroll()
    clock = [0.0]
    def sleep(delay):
        clock[0] += delay
    ready = worker.execute(service.engine, identity, service.config, clock=lambda: clock[0], sleep=sleep)
    assert ready['state'] == 'READY'
    assert 8 < len(calls) < 50
    assert state(service, identity)[1]['eof_rows'] == 1026


def test_cancellation_after_write_never_certifies_ready_or_requeues_cancelled_job(service, monkeypatch):
    identity = service.enroll()
    write = service.store.write_part
    def cancel(*args):
        part = write(*args)
        # commit_part currently holds the job lock, so cancelling inside the
        # write callback would correctly block. Defer it to the next check.
        cancelled[0] = True
        return part
    cancelled = [False]
    monkeypatch.setattr(service.store, 'write_part', cancel)
    def stop():
        if cancelled[0]:
            cancelled[0] = False
            with service.engine.begin() as connection:
                resources.cancel(connection, identity, owner=7)
        return False
    with pytest.raises(jobs.Unavailable, match='NATIVE_ATTEMPT_FENCED'):
        worker.execute(service.engine, identity, service.config, stop=stop)
    assert state(service, identity)[0]['state'] == 'CANCELLED'
    assert state(service, identity)[1]['state'] == 'RETIRING'
    cleanup(service, identity)
    assert state(service, identity)[1]['state'] == 'STOPPED'


def test_missing_scope_fails_job_without_resubmitting_any_business_operation(service):
    identity = service.enroll('source-inventory', 999)
    with pytest.raises(jobs.Unavailable, match='SOURCE_NOT_FOUND'):
        worker.execute(service.engine, identity, service.config)
    job, attempt, _charged = state(service, identity)
    assert job['state'] == 'FAILED' and attempt['state'] == 'RETIRING'
    with service.engine.connect() as connection:
        assert len(connection.execute(select(main.Task.id)).all()) == 2


def test_maintenance_before_open_fences_opening_attempt_without_orphan_operation(service):
    identity = service.enroll()
    maintenance.enter(service.engine, actor='test', reason='before snapshot')
    with pytest.raises(jobs.Unavailable, match='SNAPSHOT_MAINTENANCE'):
        worker.execute(service.engine, identity, service.config)
    assert state(service, identity)[1]['state'] == 'RETIRING'
    with service.engine.connect() as connection:
        assert connection.execute(select(maintenance.operations.c.id)).first() is None


def test_stop_while_pacing_leaves_no_ready_file_and_cannot_fake_eof(service):
    identity = service.enroll()
    current, stopped = [0.0], [False]
    def sleep(delay):
        current[0] += delay
        stopped[0] = True
    with pytest.raises(jobs.Unavailable, match='SNAPSHOT_STOPPED'):
        worker.execute(service.engine, identity, service.config, limits=worker.Limits(bytes_per_second=65536),
            stop=lambda: stopped[0], clock=lambda: current[0], sleep=sleep)
    job, attempt, _charged = state(service, identity)
    assert job['state'] == 'BUILDING' and job['next_part'] == 0
    assert attempt['state'] == 'RETIRING' and attempt['eof_rows'] is None
