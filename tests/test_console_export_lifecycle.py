"""Terminal generated-data GC and real slow-reader locks, never canonical GC."""
from dataclasses import replace
from datetime import timedelta
import hashlib
import multiprocessing
import os
import time

import pytest
from sqlalchemy import delete, select, update
from sqlalchemy.exc import DBAPIError

from app import (console_export_lifecycle as lifecycle, console_export_inputs as inputs,
    console_export_jobs as jobs, console_export_runtime as runtime, console_export_resources as resources,
    console_export_store as files)
from test_console_export_resources_runtime import worker, native, pricing_postgres, requested, finished, job, tick
from test_console_export_native_source_report import legacy_csv


@pytest.fixture
def live(worker, monkeypatch):
    lifecycle.metadata.create_all(worker.engine)
    worker.store.bind_identity('d'*32)
    worker.config = replace(worker.config, storage_identity='d'*32)
    with worker.engine.begin() as connection:
        resources.configure(connection, tenant='installation', binding=worker.config.binding, enabled=True, policy=worker.policy)
        assert inputs.retirement_ready(connection)
    monkeypatch.setattr(runtime, 'configured', lambda: worker.config)
    worker.clock = [jobs.now()]
    monkeypatch.setattr(jobs, 'now', lambda: worker.clock[0])
    return worker


def ready(live, *, limit=200):
    value = requested(live)
    return finished(live, value['job_id'], limit=limit)


def retire(live, identity):
    with live.engine.begin() as connection:
        assert lifecycle.request_retirement(connection, live.config, identity, owner=7)


def reclaimed(live, identity, *, limit=200):
    for _ in range(1000):
        with live.engine.connect() as connection:
            allocation = resources.reservation(connection, identity)
            if allocation['state'] == 'RELEASED':
                return allocation
        tick(live, limit=limit)
    pytest.fail('Generated export did not retire')


def test_ready_artifact_input_and_directory_are_removed_before_accounting_release(live):
    value = ready(live)
    assert (live.store.root/value['job_id']).exists()
    retire(live, value['job_id'])
    # Creating the retirement intent cannot delete a file in its transaction.
    tick(live)
    assert (live.store.root/value['job_id']).exists()
    with live.engine.connect() as connection:
        assert resources.state(connection)['reserved_jobs'] == 1
        assert lifecycle._ticket(connection, value['job_id'])['stage'] == 'PARTS'
    reclaimed(live, value['job_id'])
    assert live.store.job_absent(value['job_id'], live.config.storage_identity)
    with live.engine.connect() as connection:
        assert resources.state(connection)['reserved_jobs'] == 0
        assert resources._owner(connection, 'installation', 7)['output_bytes'] == 0
        assert lifecycle._ticket(connection, value['job_id'])['stage'] == 'DONE'
        assert inputs._frame(connection, value['job_id']) is None
        assert connection.execute(select(jobs.parts.c.job_id).where(jobs.parts.c.job_id == value['job_id'])).first() is None
    # Other unmanaged generated namespaces are never swept/adopted.
    assert (live.store.root/live.job['job_id']).exists()


def test_one_entity_cleanup_and_repeated_final_turn_never_double_credit(live):
    value = ready(live, limit=2)
    retire(live, value['job_id'])
    reclaimed(live, value['job_id'], limit=1)
    for _ in range(3):
        assert tick(live, limit=1) == 0
    with live.engine.connect() as connection:
        assert resources.state(connection)['reserved_jobs'] == 0
        assert resources.state(connection)['output_bytes'] == 0
    # A new request can consume the returned slot; old tombstone stays final.
    second = requested(live)
    assert second['job_id'] != value['job_id']


def test_report_retirement_also_checks_known_empty_inventory_extensions(live):
    from app import console_export_object_inputs as bodies,console_export_inventory_integrity as inventory_integrity
    from app import console_export_spool_integrity as spool_integrity
    with live.engine.begin() as connection:
        assert bodies.install(connection) and inventory_integrity.install(connection) and spool_integrity.install(connection)
    value=ready(live);retire(live,value['job_id']);reclaimed(live,value['job_id'],limit=1)
    with live.engine.connect() as connection:assert resources.state(connection)['reserved_jobs']==0


def test_unknown_optional_inventory_extension_does_not_allow_report_quota_credit(live):
    from app import console_export_spool as spool,console_export_spool_integrity as spool_integrity
    # Unknown future metadata, not something a finalizer may install/adopt.
    spool.metadata.create_all(live.engine)
    with live.engine.begin() as connection:connection.execute(spool.control.insert().values(id=1,protocol=999))
    value=ready(live);retire(live,value['job_id'])
    for _ in range(100):
        with live.engine.connect() as connection:
            ticket=lifecycle._ticket(connection,value['job_id'])
            if ticket and ticket['stage']=='FINALIZE':break
        tick(live)
    else:pytest.fail('Finalizer not reached')
    tick(live)
    with live.engine.connect() as connection:
        assert resources.state(connection)['reserved_jobs']==1
        assert resources.reservation(connection,value['job_id'])['state']=='RETIRING'
        assert connection.scalar(select(spool.control.c.protocol))==999 and not spool_integrity.ready(connection)


def test_reader_paused_beyond_pin_ttl_protects_files_and_metadata_until_closed(live):
    value = ready(live, limit=2)
    stream = lifecycle.Download(live.engine, live.config, value['job_id'], 7)
    assert value['next_part'] > 1
    assert stream.row['size_bytes'] == len(legacy_csv(live.payload))
    retire(live, value['job_id'])
    live.clock[0] += timedelta(seconds=65)
    for _ in range(12):
        tick(live)
        live.clock[0] += timedelta(seconds=2)
    with live.engine.connect() as connection:
        assert lifecycle._pin(connection, stream.pin_id) is not None
        assert resources.state(connection)['reserved_jobs'] == 1
        assert connection.execute(select(jobs.parts.c.ordinal).where(jobs.parts.c.job_id == value['job_id'])).first() is not None
    # Admitted reader can continue after job expiry and resume its heartbeat.
    stream.heartbeat_at = time.monotonic()-16
    assert b''.join(stream.chunks()) == legacy_csv(live.payload)
    assert stream.closed
    live.clock[0] += timedelta(seconds=2)
    reclaimed(live, value['job_id'])


def test_download_has_no_transaction_during_yield_and_close_is_idempotent(live):
    value = ready(live, limit=2)
    stream = lifecycle.Download(live.engine, live.config, value['job_id'], 7)
    assert stream.token not in repr(stream) and live.config.signing_key not in repr(stream)
    iterator = stream.chunks()
    first = next(iterator)
    assert first
    # No checked-out SQL connection spans consumer backpressure.
    if hasattr(live.engine.pool, 'checkedout'):
        assert live.engine.pool.checkedout() == 0
    iterator.close(); stream.close()
    with live.engine.connect() as connection:
        assert not lifecycle._any_pin(connection, value['job_id'])
        assert resources.state(connection)['reserved_jobs'] == 1


def test_pin_slot_limit_and_foreign_owner_do_not_read_files(live, monkeypatch):
    value = ready(live)
    original = files.Store.reader
    def forbidden(*_a, **_k):
        pytest.fail('Unauthenticated download touched files')
    monkeypatch.setattr(files.Store, 'reader', forbidden)
    with pytest.raises(jobs.Unavailable, match='DOWNLOAD_UNAVAILABLE'):
        lifecycle.Download(live.engine, live.config, value['job_id'], 8)
    with live.engine.begin() as connection:
        first = lifecycle.plan_download(connection, live.config, value['job_id'], owner=7)
        second = lifecycle.plan_download(connection, live.config, value['job_id'], owner=7)
        with pytest.raises(jobs.Unavailable, match='SLOTS_EXHAUSTED'):
            lifecycle.plan_download(connection, live.config, value['job_id'], owner=7)
    monkeypatch.setattr(files.Store, 'reader', original)
    live.clock[0] += timedelta(seconds=65)
    for _ in range(2):
        tick(live)
    with live.engine.connect() as connection:
        assert lifecycle._pin(connection, first[0]) is None and lifecycle._pin(connection, second[0]) is None
        assert resources.state(connection)['reserved_jobs'] == 1


@pytest.mark.parametrize('boundary', ['PARTS', 'DIRECTORY_REMOVE'])
def test_sql_rollback_after_unlink_or_rmdir_replays_known_intent(live, boundary):
    value = ready(live)
    retire(live, value['job_id'])
    for _ in range(100):
        with live.engine.connect() as connection:
            ticket = lifecycle._ticket(connection, value['job_id'])
        if ticket and ticket['stage'] == boundary:
            break
        tick(live)
    else:
        pytest.fail('Retirement boundary not reached')
    with pytest.raises(RuntimeError, match='explicit unit rollback'):
        tick(live, rollback=True)
    with live.engine.connect() as connection:
        assert lifecycle._ticket(connection, value['job_id'])['stage'] == boundary
        assert resources.state(connection)['reserved_jobs'] == 1
    reclaimed(live, value['job_id'])


def test_unknown_directory_entry_is_preserved_and_no_quota_is_released(live):
    value = ready(live)
    foreign = live.store.root/value['job_id']/'important.txt'
    foreign.write_bytes(b'keep operator content'); os.chmod(foreign, 0o600)
    retire(live, value['job_id'])
    for _ in range(15):
        tick(live)
        live.clock[0] += timedelta(seconds=2)
    assert foreign.read_bytes() == b'keep operator content'
    with live.engine.connect() as connection:
        assert resources.state(connection)['reserved_jobs'] == 1
        assert resources.reservation(connection, value['job_id'])['wait_code'] == 'EXPORT_RETIREMENT_REVIEW'


def test_different_store_at_same_path_cannot_download_clean_or_release(live):
    value = ready(live)
    old = live.store.root.with_name('original-private-store')
    live.store.root.rename(old)
    replacement = files.Store(live.store.root); replacement.initialize(); replacement.bind_identity('e'*32)
    with pytest.raises(files.Unavailable):
        lifecycle.Download(live.engine, live.config, value['job_id'], 7)
    retire(live, value['job_id'])
    for _ in range(4):
        tick(live); live.clock[0] += timedelta(seconds=2)
    assert (old/value['job_id']).exists()
    with live.engine.connect() as connection:
        assert resources.state(connection)['reserved_jobs'] == 1
        assert lifecycle._ticket(connection, value['job_id']) is None


def test_part_and_future_frame_protocols_are_not_deleted(live):
    value = ready(live)
    with live.engine.begin() as connection:
        connection.execute(update(jobs.parts).where(jobs.parts.c.job_id == value['job_id']).values(protocol=999))
    retire(live, value['job_id'])
    for _ in range(5):
        tick(live); live.clock[0] += timedelta(seconds=2)
    with live.engine.begin() as connection:
        assert connection.scalar(select(jobs.parts.c.protocol).where(jobs.parts.c.job_id == value['job_id'])) == 999
        assert resources.state(connection)['reserved_jobs'] == 1
        frame = dict(connection.execute(select(inputs.frames).where(inputs.frames.c.input_id == value['job_id'])).mappings().one())
        assert frame['state'] == 'RETIRING'
        connection.execute(delete(inputs.frames).where(inputs.frames.c.input_id == value['job_id']))
        connection.execute(inputs.frames.insert().values(**dict(frame, protocol=999)))
    with pytest.raises(DBAPIError):
        with live.engine.begin() as connection:
            connection.execute(delete(inputs.frames).where(inputs.frames.c.input_id == value['job_id']))


def test_planned_part_pending_marker_and_partial_file_can_be_collected(live):
    value = requested(live)
    for _ in range(100):
        tick(live)
        with live.engine.connect() as connection:
            part = jobs._intent(connection, value['job_id'], 0)
        if part is not None:
            break
    else:
        pytest.fail('Part intent not reached')
    root = live.store.root/value['job_id']
    root.mkdir(mode=0o700)
    pending_marker = root/(files.JOB_MARKER+'.pending')
    pending_marker.write_bytes(value['job_id'][:7].encode()); os.chmod(pending_marker, 0o600)
    retire(live, value['job_id'])
    reclaimed(live, value['job_id'])
    assert not root.exists()


@pytest.mark.parametrize('phase', ['partial-temp', 'published-without-ack'])
def test_unconfirmed_part_cleanup_preserves_committed_descriptor_until_fsync(live, phase):
    value = requested(live)
    for _ in range(100):
        tick(live)
        with live.engine.connect() as connection:
            part = jobs._intent(connection, value['job_id'], 0)
        if part is not None:
            break
    else:
        pytest.fail('Committed part plan not reached')
    if phase == 'partial-temp':
        live.store.create_job(value['job_id'])
        pending = live.store.root/value['job_id']/('0'*20+'.pending')
        pending.write_bytes(b'source,w'); os.chmod(pending, 0o600)
    else:
        with pytest.raises(RuntimeError, match='explicit unit rollback'):
            tick(live, rollback=True)
        assert (live.store.root/value['job_id']/('0'*20+'.part')).exists()
    with live.engine.connect() as connection:
        assert jobs._intent(connection, value['job_id'], 0)['state'] == 'PLANNED'
    retire(live, value['job_id'])
    reclaimed(live, value['job_id'])
    assert live.store.job_absent(value['job_id'], live.config.storage_identity)


def test_corrupt_output_is_detected_before_headers_and_does_not_leak_pin(live):
    value = ready(live)
    path = live.store.root/value['job_id']/('0'*20+'.part')
    path.unlink(); path.write_bytes(b'corrupt'); os.chmod(path, 0o400)
    with pytest.raises(files.Unavailable, match='INTEGRITY'):
        lifecycle.Download(live.engine, live.config, value['job_id'], 7)
    with live.engine.connect() as connection:
        assert not lifecycle._any_pin(connection, value['job_id'])
        assert resources.state(connection)['reserved_jobs'] == 1


def _hold_reader(root, identity, job_id, signal):
    with files.Store(root).reader(job_id, identity):
        signal.send('held')
        while True:
            time.sleep(1)


def test_killed_reader_process_keeps_pin_until_kernel_releases_shared_lock(live):
    value = ready(live)
    with live.engine.begin() as connection:
        pin_id, token = lifecycle.plan_download(connection, live.config, value['job_id'], owner=7)
    ctx = multiprocessing.get_context('fork')
    parent, child = ctx.Pipe(duplex=False)
    process = ctx.Process(target=_hold_reader, args=(str(live.store.root), live.config.storage_identity, value['job_id'], child))
    process.start(); child.close()
    try:
        assert parent.poll(10) and parent.recv() == 'held'
        with live.engine.begin() as connection:
            lifecycle.activate_download(connection, live.config, pin_id, token)
        live.clock[0] += timedelta(seconds=65)
        tick(live)
        with live.engine.connect() as connection:
            assert lifecycle._pin(connection, pin_id) is not None
        process.terminate(); process.join(10)
        assert process.exitcode is not None
        live.clock[0] += timedelta(seconds=2)
        tick(live)
        with live.engine.connect() as connection:
            assert lifecycle._pin(connection, pin_id) is None
    finally:
        if process.is_alive():
            process.terminate(); process.join(10)
        parent.close()


def _die_after_marker_unlink(root, identity, job_id):
    original = files.os.unlink
    def crash(name, *args, **kwargs):
        result = original(name, *args, **kwargs)
        if name == files.JOB_MARKER:
            os._exit(77)
        return result
    files.os.unlink = crash
    files.Store(root).remove_empty_job(job_id, identity)
    os._exit(78)


def test_directory_intent_survives_real_process_death_after_marker_removal(live):
    value = ready(live)
    retire(live, value['job_id'])
    for _ in range(100):
        tick(live)
        with live.engine.connect() as connection:
            ticket = lifecycle._ticket(connection, value['job_id'])
        if ticket['stage'] == 'DIRECTORY_REMOVE':
            break
    else:
        pytest.fail('Directory-removal intent not reached')
    ctx = multiprocessing.get_context('fork')
    process = ctx.Process(target=_die_after_marker_unlink, args=(str(live.store.root), live.config.storage_identity, value['job_id']))
    process.start(); process.join(10)
    if process.is_alive():
        process.terminate(); process.join(10)
    assert process.exitcode == 77
    assert (live.store.root/value['job_id']).exists()
    assert not (live.store.root/value['job_id']/files.JOB_MARKER).exists()
    reclaimed(live, value['job_id'])
