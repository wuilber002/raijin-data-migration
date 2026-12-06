"""Real native snapshot fencing, partial cleanup and shared signed artifacts."""
from dataclasses import replace
import hashlib
import json
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import delete, insert, select, text, update

from app import maintenance, console_export_jobs as jobs, console_export_resources as resources
from app import console_export_runtime as runtime, console_export_lifecycle as lifecycle
from app import console_export_pg_snapshot as snapshots, console_export_pg_attempts as attempts
from app import console_export_pg_point as point, console_export_inputs as inputs
from app import console_export_store as files
from test_console_export_pg_snapshot import database, operations
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.fixture
def service(database, tmp_path, request):
    engine, records = database
    jobs.metadata.create_all(engine)
    resources.metadata.create_all(engine)
    lifecycle.metadata.create_all(engine)
    store = files.Store(tmp_path / 'native-pg-exports')
    store.initialize()
    store.bind_identity('e' * 32)
    config = runtime.Config(store, 'a' * 64, 'd' * 32, 'e' * 32)
    with engine.begin() as connection:
        attempts.install(connection)
        resources.configure(connection, tenant='installation', binding=config.binding, enabled=True,
            policy=resources.Policy(min_free_bytes=1))
        kind = getattr(request, 'param', 'source-inventory')
        job = resources.request(connection, binding=config.binding, owner=7, kind=kind,
            scope=0 if kind in {'tasks', 'events'} else 1,
            request_key=uuid4().hex, byte_limit=4 * 1024**2, input_limit=attempts.META_BYTES, retention_seconds=3600)
        attempts.enroll(connection, job['job_id'], config)
    return SimpleNamespace(engine=engine, records=records, config=config, store=store, identity=job['job_id'])


def state(service):
    with service.engine.connect() as connection:
        return (jobs._get(connection, service.identity), attempts._get(connection, service.identity),
            resources.state(connection), resources.reservation(connection, service.identity))


def begin(service):
    with service.engine.begin() as connection:
        return attempts.begin(connection, service.identity, service.config)


def publish(service, participant, body, *, rows=0, rollback=False):
    with service.engine.begin() as connection:
        job = jobs._get(connection, service.identity)
        descriptor = files.Part(job['next_part'], len(body), hashlib.sha256(body).hexdigest())
        checkpoint = {'attempt': participant.attempt_id, 'offset': job['size_bytes'] + len(body), 'rows': rows}
        participant.lease = jobs.plan_part(connection, participant.lease, descriptor, checkpoint)
    planned = participant.lease
    try:
        with service.engine.begin() as connection:
            service.store.create_job(service.identity)
            participant.lease = jobs.commit_part(connection, participant.lease, service.store, body,
                verifier=participant.verifier)
            if rollback:
                raise RuntimeError('lost response after file publication')
    except RuntimeError:
        participant.lease = planned
        raise


def cleanup(service):
    for _ in range(20):
        with service.engine.begin() as connection:
            done = attempts.cleanup(connection, service.identity, service.config)
        if done:
            return
    pytest.fail('Native partial cleanup did not converge')


def output(service, ready):
    return b''.join(jobs.output(service.engine, service.store, ready, signing_key=service.config.signing_key,
        signing_generation=service.config.signing_generation))


@pytest.mark.parametrize('service', sorted(point.KINDS), indirect=True)
def test_native_point_and_artifacts_are_shared_but_root_provenance_is_not_faked(service):
    participant = begin(service)
    with snapshots.Snapshot(service.engine, participant=participant) as snapshot:
        job, attempt, counters, _ = state(service)
        assert job['state'] == 'BUILDING' and attempt['state'] == 'READING'
        assert job['point']['protocol'] == 2 and job['point']['producer'] == point.PRODUCER
        assert job['point']['attempt_id'] == participant.attempt_id == snapshot.provenance.attempt_id
        assert not any('root' in key for key in job['point'])
        assert attempt['operation_id'] == snapshot.operation_id and len(operations(service.engine)) == 1
        publish(service, participant, b'one,two\n', rows=1)
        with service.engine.begin() as connection:
            ready = participant.finish(connection, rows=1, size_bytes=8, config=service.config)
        assert output(service, ready) == b'one,two\n'
        # No data-snapshot commit is needed to publish the signed READY job.
    assert snapshot.acknowledged and operations(service.engine) == []
    final, attempt, charged, _ = state(service)
    assert final['state'] == 'READY' and attempt['state'] == 'DONE'
    assert counters['reserved_jobs'] == charged['reserved_jobs'] == 1
    assert output(service, final) == b'one,two\n'
    from app import console_export_http as api
    view = api._view(final)
    assert view['data_origin'] == 'POSTGRESQL_SNAPSHOT' and view['data_version'] is None
    assert view['download_url'] is None  # Not public/enabled until its provider is installed.
    with service.engine.begin() as connection:
        assert not attempts.interrupt(connection, service.identity, service.config)
        with pytest.raises(jobs.Unavailable, match='CLEANUP_NOT_FENCED'):
            attempts.cleanup(connection, service.identity, service.config)


def test_interruption_keeps_quota_and_cannot_clean_while_old_snapshot_transaction_is_live(service):
    charged = state(service)[2]
    participant = begin(service)
    with snapshots.Snapshot(service.engine, participant=participant) as snapshot:
        publish(service, participant, b'old-partial\n')
        old_lease = participant.lease
        with service.engine.begin() as connection:
            assert attempts.interrupt(connection, service.identity, service.config)
        with service.engine.begin() as connection:
            with pytest.raises(snapshots.Unavailable, match='SNAPSHOT_STILL_ACTIVE'):
                attempts.cleanup(connection, service.identity, service.config)
        assert len(operations(service.engine)) == 1
        with pytest.raises(jobs.Unavailable, match='ATTEMPT_FENCED'):
            snapshot.check()
        with service.engine.begin() as connection:
            with pytest.raises(jobs.Unavailable, match='LEASE_STALE'):
                jobs.plan_part(connection, old_lease, files.Part(1, 1, hashlib.sha256(b'x').hexdigest()), {})
    cleanup(service)
    job, attempt, after, allocation = state(service)
    assert job['state'] == 'PREPARING' and job['point'] is None and job['checkpoint'] == {}
    assert job['size_bytes'] == job['next_part'] == 0 and job['chain_sha256'] == jobs.INITIAL_CHAIN
    assert attempt['state'] == 'QUEUED' and attempt['epoch'] == 1
    assert service.store.job_absent(service.identity, service.config.storage_identity)
    for key in ('reserved_jobs', 'input_bytes', 'output_bytes'):
        assert after[key] == charged[key]
    assert allocation['state'] == 'LIVE'
    newer = begin(service)
    assert newer.attempt_id != participant.attempt_id and newer.epoch == 2
    with snapshots.Snapshot(service.engine, participant=newer):
        publish(service, newer, b'fresh-file\n', rows=1)
        with service.engine.begin() as connection:
            ready = newer.finish(connection, rows=1, size_bytes=11, config=service.config)
    assert output(service, ready) == b'fresh-file\n'


def test_expired_lease_is_not_proof_of_snapshot_end_and_cannot_resume_old_cursor(service, monkeypatch):
    from datetime import timedelta
    participant = begin(service)
    with snapshots.Snapshot(service.engine, participant=participant) as snapshot:
        old_now = jobs.now()
        monkeypatch.setattr(jobs, 'now', lambda: old_now + timedelta(seconds=31))
        with service.engine.begin() as connection:
            attempts.interrupt(connection, service.identity, service.config)
        with service.engine.begin() as connection:
            with pytest.raises(snapshots.Unavailable, match='SNAPSHOT_STILL_ACTIVE'):
                attempts.cleanup(connection, service.identity, service.config)
    cleanup(service)
    assert state(service)[1]['state'] == 'QUEUED'


def test_lost_publication_response_removes_only_partial_and_never_appends_against_new_snapshot(service):
    participant = begin(service)
    with snapshots.Snapshot(service.engine, participant=participant):
        with pytest.raises(RuntimeError, match='lost response'):
            publish(service, participant, b'published-but-rolled-back\n', rollback=True)
    with service.engine.connect() as connection:
        intent = jobs._intent(connection, service.identity, 0)
        assert intent['state'] == 'PLANNED' and jobs._get(connection, service.identity)['size_bytes'] == 0
    cleanup(service)
    newer = begin(service)
    with snapshots.Snapshot(service.engine, participant=newer):
        publish(service, newer, b'new\n', rows=1)
        with service.engine.begin() as connection:
            ready = newer.finish(connection, rows=1, size_bytes=4, config=service.config)
    assert output(service, ready) == b'new\n'


def test_interrupt_intent_must_commit_before_any_physical_cleanup(service):
    participant = begin(service)
    # No data connection opened yet: a crash can happen immediately after claim.
    with service.engine.begin() as connection:
        attempts.interrupt(connection, service.identity, service.config)
        with pytest.raises(jobs.Unavailable, match='CLEANUP_NOT_COMMITTED'):
            attempts.cleanup(connection, service.identity, service.config)
    cleanup(service)
    with pytest.raises(jobs.Unavailable, match='ATTEMPT_FENCED'):
        with snapshots.Snapshot(service.engine, participant=participant):
            pytest.fail('Old delayed worker was admitted after reset')


def test_same_job_cannot_start_second_attempt_even_after_lease_has_expired(service, monkeypatch):
    from datetime import timedelta
    begin(service)
    now = jobs.now()
    monkeypatch.setattr(jobs, 'now', lambda: now + timedelta(seconds=31))
    with service.engine.begin() as connection:
        with pytest.raises(jobs.Unavailable, match='ATTEMPT_NOT_QUEUED'):
            attempts.begin(connection, service.identity, service.config)


def test_cancelled_partial_is_cleaned_but_not_requeued_or_credited(service):
    charged = state(service)[2]
    participant = begin(service)
    with snapshots.Snapshot(service.engine, participant=participant):
        publish(service, participant, b'partial')
        with service.engine.begin() as connection:
            assert resources.cancel(connection, service.identity, owner=7)
    cleanup(service)
    job, attempt, after, allocation = state(service)
    assert job['state'] == 'CANCELLED' and attempt['state'] == 'STOPPED'
    assert after['output_bytes'] == charged['output_bytes'] and allocation['state'] == 'LIVE'


def test_shared_root_cannot_claim_native_preparing_or_building_and_retirement_cannot_credit_early(service):
    for building in (False, True):
        if building:
            participant = begin(service)
            context = snapshots.Snapshot(service.engine, participant=participant)
            context.__enter__()
        with service.engine.begin() as connection:
            allocation = resources.reservation(connection, service.identity)
            with pytest.raises(inputs.Deferred, match='NATIVE_EXECUTOR_REQUIRED'):
                runtime._phase(connection, None, allocation, service.config, SimpleNamespace(pay=lambda *_: None))
        if building:
            context.close()
    with service.engine.begin() as connection:
        resources.cancel(connection, service.identity, owner=7)
        resources.served(connection, service.identity, next_at=jobs.now(), retiring=True)
        control = resources.state(connection)
        allocation = resources.reservation(connection, service.identity)
        job = jobs._get(connection, service.identity)
        with pytest.raises(inputs.Deferred, match='NATIVE_RETIREMENT_PENDING'):
            lifecycle._retire(connection, None, service.identity, service.config, SimpleNamespace())
        with pytest.raises(jobs.Unavailable, match='NATIVE_RETIREMENT_PENDING'):
            lifecycle._release(connection, service.config, control, allocation, job, SimpleNamespace())
    assert state(service)[2]['reserved_jobs'] == 1


def test_future_protocol_and_changed_storage_identity_never_cleanup_or_reset(service):
    participant = begin(service)
    with snapshots.Snapshot(service.engine, participant=participant):
        publish(service, participant, b'keep-me')
    wrong = replace(service.config, storage_identity='f' * 32)
    with service.engine.begin() as connection:
        with pytest.raises(jobs.Unavailable, match='BINDING_MISMATCH'):
            attempts.cleanup(connection, service.identity, wrong)
        connection.execute(update(attempts.attempts).values(protocol=VERSION_FUTURE))
    with service.engine.begin() as connection:
        with pytest.raises(jobs.Unavailable, match='ATTEMPT_INCOMPATIBLE'):
            attempts.cleanup(connection, service.identity, service.config)
    assert not service.store.job_absent(service.identity, service.config.storage_identity)


VERSION_FUTURE = attempts.VERSION + 1


def test_native_point_validation_rejects_mutations_and_cannot_be_used_for_source_report(service):
    participant = begin(service)
    with snapshots.Snapshot(service.engine, participant=participant):
        job, _, _, _ = state(service)
        value = job['point']
        assert point.valid(job, value)
        for name, bad in [('protocol', True), ('protocol', 3), ('kind', []), ('kind', 'source-report'),
                ('read_only', 1), ('scope_id', True), ('backend_pid', 0), ('sampled_at', '2026-01-01'),
                ('snapshot_sha256', '../bad'), ('attempt_id', 'a' * 64)]:
            assert not point.valid(job, dict(value, **{name: bad}))
        assert not point.valid(job, dict(value, root_generation='x'))
        assert not point.valid(dict(job, kind='source-report'), dict(value, kind='source-report'))
        with service.engine.begin() as connection:
            with pytest.raises(jobs.Unavailable, match='POINT_INCOMPATIBLE'):
                jobs._point(job, dict(value, protocol=3))


def test_snapshot_cannot_implicitly_start_new_transaction_after_rollback(service):
    participant = begin(service)
    with snapshots.Snapshot(service.engine, participant=participant) as snapshot:
        snapshot._connection.rollback()
        with pytest.raises(snapshots.Unavailable, match='TRANSACTION_LOST'):
            list(snapshot.batches(select(service.records)))
    assert snapshot.acknowledged


def test_dead_data_backend_cannot_publish_more_and_its_guard_allows_proven_recovery(service):
    from sqlalchemy import func
    participant = begin(service)
    snapshot = snapshots.Snapshot(service.engine, participant=participant)
    with pytest.raises(snapshots.Unavailable, match='BACKEND_UNCONFIRMED'):
        with snapshot:
            publish(service, participant, b'old-partial\n')
            with service.engine.begin() as killer:
                assert killer.scalar(select(func.pg_terminate_backend(snapshot.provenance.backend_pid)))
            with pytest.raises(jobs.Unavailable, match='FROZEN_INPUTS_UNPROVEN'):
                publish(service, participant, b'must-not-publish\n')
    assert not snapshot.acknowledged and len(operations(service.engine)) == 1
    with service.engine.begin() as connection:
        attempts.interrupt(connection, service.identity, service.config)
    cleanup(service)
    assert operations(service.engine) == [] and state(service)[1]['state'] == 'QUEUED'


@pytest.mark.parametrize('stage', ['PARTS', 'DIRECTORY_VALIDATE', 'DIRECTORY_REMOVE', 'RESET'])
def test_cleanup_replays_each_phase_after_rollback_without_crediting_quota(service, stage):
    participant = begin(service)
    with snapshots.Snapshot(service.engine, participant=participant):
        publish(service, participant, b'partial\n')
    for _ in range(10):
        if state(service)[1]['stage'] == stage:
            break
        with service.engine.begin() as connection:
            attempts.cleanup(connection, service.identity, service.config)
    else:
        pytest.fail('Cleanup did not reach requested phase')
    with pytest.raises(RuntimeError, match='rollback cleanup'):
        with service.engine.begin() as connection:
            attempts.cleanup(connection, service.identity, service.config)
            raise RuntimeError('rollback cleanup after physical step')
    assert state(service)[1]['stage'] == stage
    cleanup(service)
    job, attempt, counters, allocation = state(service)
    assert job['state'] == 'PREPARING' and attempt['state'] == 'QUEUED'
    assert counters['reserved_jobs'] == 1 and allocation['state'] == 'LIVE'


def test_old_close_cannot_acknowledge_or_cancel_a_new_attempt_operation(service):
    participant = begin(service)
    old = snapshots.Snapshot(service.engine, participant=participant)
    old.__enter__()
    publish(service, participant, b'partial')
    # Simulate the confirmed read rollback followed by a lost control response.
    old._connection.rollback()
    with service.engine.begin() as connection:
        attempts.interrupt(connection, service.identity, service.config)
    cleanup(service)
    newer = begin(service)
    with snapshots.Snapshot(service.engine, participant=newer) as current:
        assert len(operations(service.engine)) == 1
        old.close()
        assert old.acknowledged and len(operations(service.engine)) == 1
        assert operations(service.engine)[0]['id'] == current.operation_id != old.operation_id
        publish(service, newer, b'new\n', rows=1)
        with service.engine.begin() as connection:
            ready = newer.finish(connection, rows=1, size_bytes=4, config=service.config)
    assert output(service, ready) == b'new\n'


def test_future_schema_with_old_marker_blocks_cleanup_without_repair_or_file_deletion(service):
    participant = begin(service)
    with snapshots.Snapshot(service.engine, participant=participant):
        publish(service, participant, b'keep')
    with service.engine.begin() as connection:
        connection.execute(text('ALTER TABLE console_export_pg_attempts ADD COLUMN future_marker integer'))
    with service.engine.begin() as connection:
        with pytest.raises(jobs.Unavailable, match='ATTEMPT_SCHEMA_UNAVAILABLE'):
            attempts.cleanup(connection, service.identity, service.config)
        with pytest.raises(jobs.Unavailable, match='ATTEMPT_SCHEMA_UNAVAILABLE'):
            attempts.install(connection)
        assert connection.scalar(select(jobs.parts.c.ordinal).where(jobs.parts.c.job_id == service.identity)) == 0
    assert not service.store.job_absent(service.identity, service.config.storage_identity)


def test_unknown_directory_entry_is_preserved_and_prevents_retry_reset(service):
    participant = begin(service)
    with snapshots.Snapshot(service.engine, participant=participant):
        publish(service, participant, b'partial')
    foreign = service.store.root / service.identity / 'do-not-adopt'
    foreign.write_bytes(b'foreign-data')
    with pytest.raises(files.Unavailable, match='DIRECTORY_UNRECOGNIZED'):
        cleanup(service)
    assert foreign.read_bytes() == b'foreign-data'
    job, attempt, charged, allocation = state(service)
    assert job['state'] == 'BUILDING' and attempt['state'] == 'RETIRING'
    assert charged['reserved_jobs'] == 1 and allocation['state'] == 'LIVE'


def test_download_pin_and_live_flock_protect_expired_completed_artifact(service, monkeypatch):
    from datetime import timedelta
    participant = begin(service)
    with snapshots.Snapshot(service.engine, participant=participant):
        publish(service, participant, b'complete\n', rows=1)
        with service.engine.begin() as connection:
            ready = participant.finish(connection, rows=1, size_bytes=9, config=service.config)
    with service.engine.begin() as connection:
        pin, token = lifecycle.plan_download(connection, service.config, service.identity, owner=7)
    old_now = jobs.now()
    monkeypatch.setattr(jobs, 'now', lambda: old_now + timedelta(hours=2))
    with service.store.reader(service.identity, service.config.storage_identity):
        with service.engine.begin() as connection:
            assert resources.expire(connection, service.identity)
            attempts.interrupt(connection, service.identity, service.config)
        with service.engine.begin() as connection:
            with pytest.raises(jobs.Unavailable, match='DOWNLOAD_ACTIVE'):
                attempts.cleanup(connection, service.identity, service.config)
            connection.execute(delete(lifecycle.pins).where(lifecycle.pins.c.pin_id == pin))
        with service.engine.begin() as connection:
            with pytest.raises(jobs.Unavailable, match='DOWNLOAD_ACTIVE'):
                attempts.cleanup(connection, service.identity, service.config)
    cleanup(service)
    assert state(service)[1]['state'] == 'STOPPED'


def test_eof_cannot_ignore_pending_intent_or_wrong_output_size(service):
    participant = begin(service)
    with snapshots.Snapshot(service.engine, participant=participant):
        publish(service, participant, b'line\n', rows=1)
        with service.engine.begin() as connection:
            with pytest.raises(jobs.Unavailable, match='EOF_UNPROVEN'):
                participant.finish(connection, rows=1, size_bytes=6, config=service.config)
            body = b'extra'
            participant.lease = jobs.plan_part(connection, participant.lease,
                files.Part(1, len(body), hashlib.sha256(body).hexdigest()),
                {'attempt': participant.attempt_id, 'offset': 10, 'rows': 2})
        with service.engine.begin() as connection:
            with pytest.raises(jobs.Unavailable, match='EOF_UNPROVEN'):
                participant.finish(connection, rows=1, size_bytes=5, config=service.config)


def test_resource_disable_stops_snapshot_but_preserves_cleanup_capability(service):
    participant = begin(service)
    with snapshots.Snapshot(service.engine, participant=participant) as snapshot:
        with service.engine.begin() as connection:
            connection.execute(update(resources.control).values(enabled=False))
        with pytest.raises(jobs.Unavailable, match='RESOURCES_DISABLED'):
            snapshot.check()
    cleanup(service)
    assert state(service)[1]['state'] == 'QUEUED'
    with service.engine.begin() as connection:
        with pytest.raises(jobs.Unavailable, match='RESOURCES_DISABLED'):
            attempts.begin(connection, service.identity, service.config)


def test_empty_signed_artifact_uses_same_download_pin_and_flock_without_stopiteration_failure(service):
    participant = begin(service)
    with snapshots.Snapshot(service.engine, participant=participant):
        with service.engine.begin() as connection:
            ready = participant.finish(connection, rows=0, size_bytes=0, config=service.config)
    assert ready['state'] == 'READY' and ready['size_bytes'] == ready['next_part'] == 0
    download = lifecycle.Download(service.engine, service.config, service.identity, owner=7)
    assert list(download.chunks()) == [] and download.closed
    with service.engine.connect() as connection:
        assert connection.execute(select(lifecycle.pins.c.pin_id)).first() is None


@pytest.mark.parametrize('changes', [
    {'stage_transaction': 'not-a-transaction'}, {'epoch': 0},
    {'operation_id': 'bad'}, {'maintenance_generation': None, 'operation_id': 'a' * 32, 'process_id': 'b' * 32},
    {'state': 'UNKNOWN'}, {'stage': 'UNRECOGNIZED'}, {'stage': None},
    {'provenance_json': '[' * 1800 + ']' * 1800},
])
def test_corrupt_attempt_metadata_keeps_partial_and_quota(service, changes):
    participant = begin(service)
    with snapshots.Snapshot(service.engine, participant=participant):
        publish(service, participant, b'keep')
    with service.engine.begin() as connection:
        connection.execute(update(attempts.attempts).where(attempts.attempts.c.job_id == service.identity).values(**changes))
    with service.engine.begin() as connection:
        with pytest.raises(jobs.Unavailable, match='ATTEMPT_INCOMPATIBLE'):
            attempts.cleanup(connection, service.identity, service.config)
        assert connection.execute(select(jobs.parts.c.job_id)).first() is not None
        assert resources.state(connection)['reserved_jobs'] == 1
    assert not service.store.job_absent(service.identity, service.config.storage_identity)


def test_expired_job_is_not_requeued_during_partial_reset(service, monkeypatch):
    from datetime import timedelta
    participant = begin(service)
    with snapshots.Snapshot(service.engine, participant=participant):
        publish(service, participant, b'partial')
    now = jobs.now()
    monkeypatch.setattr(jobs, 'now', lambda: now + timedelta(hours=2))
    cleanup(service)
    job, attempt, charged, allocation = state(service)
    assert job['state'] == 'EXPIRED' and attempt['state'] == 'STOPPED'
    assert charged['reserved_jobs'] == 1 and allocation['state'] == 'RETIRING'


def test_empty_artifact_cannot_hide_an_unjournaled_part_in_its_directory(service):
    participant = begin(service)
    with snapshots.Snapshot(service.engine, participant=participant):
        service.store.create_job(service.identity)
        service.store.write_part(service.identity, 0, b'unjournaled')
        with service.engine.begin() as connection:
            with pytest.raises(files.Unavailable, match='DIRECTORY_UNRECOGNIZED'):
                participant.finish(connection, rows=0, size_bytes=0, config=service.config)
    assert state(service)[0]['state'] == 'BUILDING'


def test_recovery_during_registration_gap_fences_delayed_reader_before_originals(service, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    registered, resume = Event(), Event()
    original = snapshots.Snapshot._register
    old = begin(service)
    entered = []
    def paused(snapshot):
        original(snapshot)
        if snapshot._participant is old:
            registered.set()
            assert resume.wait(10), 'Did not release the intentionally delayed reader'
    monkeypatch.setattr(snapshots.Snapshot, '_register', paused)
    def delayed():
        with snapshots.Snapshot(service.engine, participant=old):
            entered.append(True)
    with ThreadPoolExecutor(max_workers=1) as pool:
        future = pool.submit(delayed)
        try:
            assert registered.wait(5)
            with service.engine.begin() as connection:
                attempts.interrupt(connection, service.identity, service.config)
            cleanup(service)
            newer = begin(service)
        finally:
            resume.set()
        with pytest.raises(jobs.Unavailable, match='ATTEMPT_FENCED'):
            future.result(timeout=10)
    assert not entered
    with snapshots.Snapshot(service.engine, participant=newer):
        publish(service, newer, b'new\n', rows=1)
        with service.engine.begin() as connection:
            ready = newer.finish(connection, rows=1, size_bytes=4, config=service.config)
    assert output(service, ready) == b'new\n'


def test_failed_point_binding_rolls_back_metadata_before_partial_restart(service, monkeypatch):
    original = attempts.Participant.opened
    def failed(participant, connection, provenance):
        original(participant, connection, provenance)
        raise RuntimeError('lost opening response before commit')
    monkeypatch.setattr(attempts.Participant, 'opened', failed)
    participant = begin(service)
    with pytest.raises(RuntimeError, match='lost opening response'):
        with snapshots.Snapshot(service.engine, participant=participant):
            pytest.fail('Uncommitted point exposed a snapshot to its provider')
    job, attempt, counters, _allocation = state(service)
    assert job['point'] is None and attempt['state'] == 'RETIRING'
    assert operations(service.engine) == [] and counters['reserved_jobs'] == 1
    cleanup(service)
    assert state(service)[1]['state'] == 'QUEUED'


def test_native_queue_never_reserves_a_quiet_root_capture_turn(service, monkeypatch):
    from app import console_export_inventory_snapshot as inventory
    inventory.metadata.create_all(service.engine)
    monkeypatch.setattr(runtime, 'configured', lambda: service.config)
    monkeypatch.setattr(runtime, '_enabled', lambda connection, *_: resources.state(connection))
    with service.engine.begin() as connection:
        assert not runtime.quiet_turn_pending(connection, None, jobs.now())


def test_even_coherently_corrupted_db_provenance_cannot_replace_live_snapshot_witness(service):
    participant = begin(service)
    with snapshots.Snapshot(service.engine, participant=participant):
        job, _attempt, _counters, _allocation = state(service)
        corrupted = dict(job['point'], snapshot_sha256='f' * 64)
        raw = jobs._point(job, corrupted)
        with service.engine.begin() as connection:
            connection.execute(update(jobs.jobs).where(jobs.jobs.c.job_id == service.identity).values(point_json=raw))
            connection.execute(update(attempts.attempts).where(attempts.attempts.c.job_id == service.identity).values(provenance_json=raw))
        with pytest.raises(jobs.Unavailable, match='FROZEN_INPUTS_UNPROVEN'):
            publish(service, participant, b'must-not-sign')
    cleanup(service)
    assert state(service)[0]['point'] is None


def test_missing_native_journal_is_not_permission_for_root_to_release_quota(service):
    participant = begin(service)
    with snapshots.Snapshot(service.engine, participant=participant):
        with service.engine.begin() as connection:
            resources.cancel(connection, service.identity, owner=7)
    with service.engine.begin() as connection:
        connection.execute(delete(attempts.attempts).where(attempts.attempts.c.job_id == service.identity))
        with pytest.raises(jobs.Unavailable, match='NATIVE_RETIREMENT_PENDING'):
            lifecycle._release(connection, service.config, resources.state(connection),
                resources.reservation(connection, service.identity), jobs._get(connection, service.identity), SimpleNamespace())
        assert resources.state(connection)['reserved_jobs'] == 1
