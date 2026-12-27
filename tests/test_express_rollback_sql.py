"""Read-only operational evidence for a specific incremental batch."""
from contextlib import closing
import csv
import io
import os
from datetime import timedelta
import json
from pathlib import Path
from threading import Event
from unittest.mock import Mock
import runpy
import subprocess
import sys

import pytest
from sqlalchemy import create_engine, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app import express_decisions, express_priority, express_window_reservation as windows, incremental_pipeline, main
from test_incremental_pipeline import inventory, listed_batch, listing, page, scope, session
from test_express_raiju_restart import PART_BYTES, _process_turn, _turn, restart_lane
from test_restored_transfer_priority import queued


def test_rollback_comparison_reports_parked_checkpoint_coverage():
    api = runpy.run_path('scripts/compare-express-rollback.py')
    baseline = dict(generation=1, state='LISTED', cursor_fingerprint=None, unconfirmed_creates=(0, 'empty'), queue={
        'MULTIPART_RESUME': dict(items=1, checkpoints=1),
        'TRANSFERRED': dict(items=1, transfer_stamps=1),
    }, multipart_parts=(2, 'parts'), parked_parts=2, decision_history=(1, 'history'), staged_discovery=(0, 'empty'),
        import_membership=(2, 'members'), sei_preparation=(1, 1, 'receipt'), operator_pauses=1,
        express_lane_fence=dict(reserved=True, in_batch=True, commit_intent=False, part_requests=1))
    api['compare'].__globals__.update(
        load=lambda path: {'evidence_format': '15', 'at': path},
        inspect=lambda row, **_: (row['at'], 123, ('maintenance', 'revision'), baseline),
    )
    assert api['compare'](1, 2)['baseline_coverage'] == dict(
        operator_wave_pause=True,
        discovery_cursor=False, staged_discovery=False, parked_transfer=True, multipart_checkpoint=True,
        normalized_multipart_parts=True, dispatch_history=True, completed_transfer_stamps=True,
        express_reservation=True, express_reservation_in_batch=True, express_commit_intent=False, express_part_requests=True,
        import_membership=True, sei_receipt=True, unconfirmed_multipart_creation=False)
    assert api['compare'](1, 2, require_checkpoint=True)['missing_required_coverage'] == []
    assert api['compare'](1, 2, require_staged_discovery=True)['missing_required_coverage'] == [
        'staged_discovery', 'discovery_cursor']
    baseline.update(cursor_fingerprint='reconciliation-key', staged_discovery=(1, 'items'))
    assert api['compare'](1, 2, require_staged_discovery=True)['missing_required_coverage'] == [
        'discovery_cursor']
    baseline.update(state='LISTING')
    assert api['compare'](1, 2, require_staged_discovery=True)['missing_required_coverage'] == []
    assert api['compare'](1, 2, require_unconfirmed_create=True)['missing_required_coverage'] == [
        'unconfirmed_multipart_creation']
    baseline['unconfirmed_creates'] = (1, 'marker-digest')
    assert api['compare'](1, 2, require_unconfirmed_create=True)['missing_required_coverage'] == []
    api['compare'].__globals__['inspect'] = lambda row, **_: (
        row['at'], 123, ('maintenance', 'revision'),
        baseline if row['at'] == 1 else dict(baseline, unconfirmed_creates=(0, 'empty')))
    changed = api['compare'](1, 2, require_unconfirmed_create=True)
    assert changed['changed_fields'] == ['unconfirmed_creates']
    assert changed['missing_required_coverage'] == ['unconfirmed_multipart_creation']


@pytest.mark.parametrize('format_version', [None, *map(str, range(1, 15))])
def test_rollback_comparison_refuses_unsupported_formats(tmp_path, format_version):
    before, after = tmp_path / 'before.csv', tmp_path / 'after.csv'
    before.write_text('evidence_format\n15\n')
    after.write_text('captured_at\n2026-12-24\n' if format_version is None
                     else f'evidence_format\n{format_version}\n')
    result = subprocess.run([sys.executable, 'scripts/compare-express-rollback.py', str(before), str(after)],
                            capture_output=True, text=True)
    assert result.returncode == 2 and not result.stdout
    assert 'same supported rollback capture format' in result.stderr


@pytest.fixture
def schema_receipt(listing):
    install_schema_receipt(listing[0])


def install_schema_receipt(db):
    if db.bind.dialect.name != 'postgresql':
        pytest.skip('Operator query uses psql and PostgreSQL')
    from app.production_migrations import MIGRATION_DESCRIPTIONS, PRODUCTION_SCHEMA_VERSION, migration_checksum
    windows.metadata.create_all(db.connection())
    version = PRODUCTION_SCHEMA_VERSION
    description = MIGRATION_DESCRIPTIONS[version]
    db.execute(text('CREATE TABLE raijin_schema_revisions (version int PRIMARY KEY, description text, checksum text)'))
    db.execute(text('INSERT INTO raijin_schema_revisions VALUES (:v, :d, :c)'),
               dict(v=version, d=description, c=migration_checksum(version, description)))
    db.commit()


def test_window_inspection_distinguishes_traces_from_checkpoints_without_ids(listing, schema_receipt):
    db, _, _, _ = listing
    listed_batch(listing, 'part-inspection', page('approved/private-key'))
    obj = db.scalars(select(main.ObjectRecord).where(main.ObjectRecord.wave_id.is_not(None))).one()
    obj.multipart_upload_id = 'private-upload'
    obj.multipart_part_size, obj.size_bytes = 4, 16
    item = main.TransferQueueItem(source_id=obj.source_id, wave_id=obj.wave_id, object_id=obj.id,
                                  size_bytes=obj.size_bytes, state='MULTIPART_RESUME')
    db.add(item)
    db.flush()
    script = Path('scripts/inspect-express-window.sql').read_text()
    query = script.split('-- Local shape only.', 1)[1].split('SELECT r.item_id', 1)[1].split(';', 1)[0]
    query = 'SELECT r.item_id' + query
    assert script.index(query) < script.index('\\if :include_support_request_ids') < script.index('-- Explicit support')
    token = 'private-token'

    def inspect(state):
        db.commit()
        with db.bind.connect() as connection:
            connection.exec_driver_sql('SET TRANSACTION READ ONLY')
            row = connection.exec_driver_sql(query).mappings().one()
        assert row['part_trace_state'] == state
        assert row['remote_settlement_verified'] is False and 'private-' not in repr(row)
        return row

    db.execute(windows.reservation.insert().values(id=1, item_id=item.id, token=token, lease_token='private-lease',
        part_count=4, reserved_bytes=16, valid_until=main.utcnow()))
    assert inspect('MISSING_REQUESTS')['sampled_requests'] == 0
    requests = windows.part_requests
    db.execute(requests.insert(), [dict(token=token, part_number=n, size_bytes=4,
        upload_id=obj.multipart_upload_id, client_request_id=f'private-request-{n}') for n in range(1, 5)])
    checksum = 'A' * 43 + '='
    for n in (1, 3, 4):
        db.add(main.MultipartCheckpointPart(object_id=obj.id, part_number=n, size_bytes=4,
            etag='private-etag', checksum_sha256=checksum))
    row = inspect('LOCAL_SHAPE_MATCH')
    assert row['sampled_requests'] == 4 and row['sampled_local_checkpoints'] == 3
    assert row['sampled_parts_without_checkpoint'] == [2]
    part = db.get(main.MultipartCheckpointPart, (obj.id, 1))
    for value in ('private-checksum', 'B' * 43 + '=', checksum + '\n'):
        part.checksum_sha256 = value
        inspect('LOCAL_CONFLICT')
    part.checksum_sha256, part.etag = checksum, ' \t'
    inspect('LOCAL_CONFLICT')
    part.etag = 'private-etag'
    obj.multipart_part_size = 5
    inspect('LOCAL_CONFLICT')
    obj.multipart_part_size = 4
    obj.size_bytes = item.size_bytes = 15
    inspect('LOCAL_CONFLICT')
    last_part = db.get(main.MultipartCheckpointPart, (obj.id, 4))
    last_part.size_bytes = 3
    db.execute(requests.update().where(requests.c.part_number == 4).values(size_bytes=3))
    db.execute(windows.reservation.update().values(reserved_bytes=15))
    inspect('LOCAL_SHAPE_MATCH')
    last_part.size_bytes = 4
    db.execute(requests.update().where(requests.c.part_number == 4).values(size_bytes=4))
    db.execute(windows.reservation.update().values(reserved_bytes=16))
    obj.size_bytes = item.size_bytes = 16
    db.execute(requests.update().where(requests.c.part_number == 2).values(client_request_id='\t'))
    inspect('LOCAL_CONFLICT')
    db.execute(requests.update().where(requests.c.part_number == 2).values(client_request_id='private-request-2'))
    inspect('LOCAL_SHAPE_MATCH')
    db.execute(requests.update().where(requests.c.part_number == 2).values(client_request_id='private-request-1'))
    inspect('LOCAL_CONFLICT')
    db.execute(requests.update().where(requests.c.part_number == 2).values(client_request_id='private-request-2',
        upload_id='private-other'))
    inspect('LOCAL_CONFLICT')
    db.execute(requests.update().values(upload_id=obj.multipart_upload_id))
    db.execute(windows.reservation.update().values(part_count=3))
    inspect('EXTRA_REQUESTS')
    db.execute(requests.insert(), [dict(token=token, part_number=n, size_bytes=4,
        upload_id=obj.multipart_upload_id, client_request_id=f'private-request-{n}') for n in range(5, 15)])
    assert inspect('PART_LIMIT_EXCEEDED')['sampled_requests'] == 5
    db.execute(windows.commit_intent.insert().values(token=token, object_id=obj.id, upload_id=obj.multipart_upload_id,
        upload_marker='a' * 32, endpoint='https://oci.test', namespace='test', bucket='test',
        object_key=obj.object_key, size_bytes=obj.size_bytes, source_etag='private-etag', checksum='private-checksum'))
    inspect('MIXED_COMMIT_AND_PARTS')
    db.execute(requests.delete())
    db.execute(windows.reservation.update().values(part_count=0, reserved_bytes=0))
    inspect('NO_PART_BATCH')


def test_targeted_window_inspection_reports_create_hold_without_reservation(listing, schema_receipt):
    db, _, _, _ = listing
    listed_batch(listing, 'create-inspection', page('approved/private-create-key'))
    obj = db.scalars(select(main.ObjectRecord).where(main.ObjectRecord.wave_id.is_not(None))).one()
    obj.multipart_upload_marker, obj.multipart_updated_at = 'a' * 32, main.utcnow()
    item = main.TransferQueueItem(source_id=obj.source_id, wave_id=obj.wave_id, object_id=obj.id,
                                  size_bytes=obj.size_bytes, state='READY')
    db.add(item)
    db.commit()
    lines = Path('scripts/inspect-express-window.sql').read_text()
    default = lines.split('-- Requested item only.', 1)[1].split('SELECT q.id', 1)[1].split(';', 1)[0]
    default = 'SELECT q.id' + default
    support = lines.split("SELECT q.id AS queue_item_id, 'raijin-create-'", 1)[1].split(';', 1)[0]
    support = "SELECT q.id AS queue_item_id, 'raijin-create-'" + support
    assert lines.index('\\if :include_support_request_ids', lines.index(default)) < lines.index(support)
    with closing(db.bind.raw_connection()) as raw, raw.driver_connection.cursor() as cursor:
        cursor.execute('BEGIN READ ONLY')

        def read(query, item_id):
            cursor.execute(query.replace(":'queue_item_id'", str(item_id)))
            record = cursor.fetchone()
            return dict(zip((column.name for column in cursor.description), record)) if record else None

        result = read(default, item.id)
        assert result['creation_state'] == 'EXPRESS_CREATE_UNCONFIRMED'
        assert result['multipart_evidence'] == 'EXPRESS_CREATE_UNCONFIRMED'
        assert result['marker_recorded_at'] == obj.multipart_updated_at
        assert result['remote_settlement_verified'] is False
        assert 'a' * 32 not in repr(result) and 'private-create-key' not in repr(result)
        assert read(support, item.id) == dict(queue_item_id=item.id, client_request_id='raijin-create-' + 'a'*32)
        assert read(default, item.id + 100) is None and read(support, item.id + 100) is None
        obj.multipart_upload_id = 'confirmed'
        db.commit()
        assert read(default, item.id)['creation_state'] == 'NO_UNCONFIRMED_CREATE_MARKER'
        assert read(support, item.id) is None
        from app.raiju_multipart import DIRECT_SHA_LIMIT
        for upload, marker, width, expected in (
                ('private-upload', 'a'*32, None, 'INVALID_PART_WIDTH'),
                ('private-upload', 'a'*32, DIRECT_SHA_LIMIT - 1, 'INVALID_PART_WIDTH'),
                ('private-upload', 'a'*32, DIRECT_SHA_LIMIT, 'LOCAL_RESUME_FIELDS_PRESENT'),
                ('private-upload', None, DIRECT_SHA_LIMIT, 'MISSING_UPLOAD_MARKER'),
                ('private-upload', ' \t', DIRECT_SHA_LIMIT, 'MISSING_UPLOAD_MARKER'),
                ('\t', 'a'*32, DIRECT_SHA_LIMIT, 'EMPTY_UPLOAD_ID'),
                (None, None, DIRECT_SHA_LIMIT, 'ORPHANED_PART_EVIDENCE'),
                (None, None, None, 'NO_UPLOAD_IDENTITY')):
            obj.multipart_upload_id, obj.multipart_upload_marker, obj.multipart_part_size = upload, marker, width
            db.commit()
            result = read(default, item.id)
            assert result['multipart_evidence'] == expected
            assert not result['remote_settlement_verified']
            assert 'a'*32 not in repr(result) and 'private-' not in repr(result)
        obj.multipart_parts_json = '{"private-receipt":1}'
        db.commit()
        result = read(default, item.id)
        assert result['multipart_evidence'] == 'ORPHANED_PART_EVIDENCE' and 'private-' not in repr(result)
        obj.multipart_parts_json = '{}'
        obj.transfer_progress_bytes = 4096
        db.commit()
        assert read(default, item.id)['multipart_evidence'] == 'ORPHANED_PART_EVIDENCE'
        obj.multipart_parts_json = '{"1":"private-retained-history"}'
        obj.transfer_progress_bytes = obj.size_bytes
        obj.multipart_part_size = DIRECT_SHA_LIMIT
        obj.state = item.state = 'TRANSFERRED'
        obj.delivery_integrity_algorithm, obj.delivery_integrity_status = 'SHA256_MULTIPART', 'OCI_ACCEPTED'
        obj.transferred_at = item.transferred_at = main.utcnow()
        db.commit()
        assert read(default, item.id)['multipart_evidence'] == 'INCOMPLETE_DELIVERY_RECEIPT'
        obj.delivery_integrity_verified_at = obj.transferred_at
        obj.delivery_integrity_checksum = 'B' * 43 + '='
        db.commit()
        assert read(default, item.id)['multipart_evidence'] == 'INCOMPLETE_DELIVERY_RECEIPT'
        obj.delivery_integrity_checksum = 'A' * 43 + '='
        db.commit()
        result = read(default, item.id)
        assert result['multipart_evidence'] == 'LOCAL_DELIVERY_RECORDED'
        assert not result['remote_settlement_verified'] and 'private-' not in repr(result)
        obj.state = 'VERIFIED'
        db.commit()
        assert read(default, item.id)['multipart_evidence'] == 'LOCAL_DELIVERY_RECORDED'
        checkpoint = main.MultipartCheckpointPart(object_id=obj.id, part_number=1, size_bytes=DIRECT_SHA_LIMIT,
                                                  etag='private-etag', checksum_sha256='A' * 43 + '=')
        db.add(checkpoint)
        db.commit()
        assert read(default, item.id)['multipart_evidence'] == 'ORPHANED_PART_EVIDENCE'
        db.delete(checkpoint)
        item.state = 'READY'
        db.commit()
        assert read(default, item.id)['multipart_evidence'] == 'ORPHANED_PART_EVIDENCE'
        obj.state = 'RESTORED'
        obj.transferred_at = item.transferred_at = None
        obj.delivery_integrity_verified_at = obj.delivery_integrity_checksum = None
        obj.delivery_integrity_algorithm = obj.delivery_integrity_status = None
        obj.multipart_part_size = None
        obj.multipart_parts_json = '{}'
        obj.transfer_progress_bytes = 0
        db.add(main.MultipartCheckpointPart(object_id=obj.id, part_number=1, size_bytes=DIRECT_SHA_LIMIT,
                                           etag='private-etag', checksum_sha256='private-checksum'))
        db.commit()
        result = read(default, item.id)
        assert result['multipart_evidence'] == 'ORPHANED_PART_EVIDENCE' and 'private-' not in repr(result)
        obj.multipart_upload_id, obj.multipart_upload_marker = 'private-upload', 'a'*32
        obj.multipart_part_size = DIRECT_SHA_LIMIT
        item.size_bytes = obj.size_bytes = DIRECT_SHA_LIMIT * 10_000 + 1
        db.commit()
        assert read(default, item.id)['multipart_evidence'] == 'PART_LIMIT_EXCEEDED'
        item.size_bytes += 1
        db.commit()
        assert read(default, item.id)['multipart_evidence'] == 'QUEUE_OBJECT_MISMATCH'
        cursor.execute('COMMIT')


def test_rollback_tracks_prequeue_membership_and_sei_checkpoint(listing, schema_receipt, tmp_path, monkeypatch):
    from app import maintenance, real_worker, restore_submission, restore_submission_state as store
    from app.express_authorization import grants
    from app.express_dispatch_control import dispatch_control
    db, source, _, _ = listing
    listed_batch(listing, 'prequeue-rehearsal', page('approved/private-before-queue'))
    job_id = db.scalar(select(incremental_pipeline.batches.c.job_id))
    run = db.scalars(select(main.DynamicPipelineRun)).one()
    wave = db.scalars(select(main.Wave)).one()
    obj = db.scalars(select(main.ObjectRecord).where(main.ObjectRecord.wave_id == wave.id)).one()
    settings = main.runtime_settings(db)
    assert main._prepare_standard_waves(db, run, [wave], 1, main.utcnow()) == {wave.id}
    db.commit()
    task = real_worker.claim_task(db, 300, real_worker.RAIKOU_RESTORE_TASK_KINDS)
    assert task.kind == 'PREPARE_STANDARD'
    save = restore_submission._save
    def stop(*args):
        save(*args)
        monkeypatch.setattr(express_priority, 'PILOT_ENABLED', False)
    monkeypatch.setattr(restore_submission, '_save', stop)
    with pytest.raises(restore_submission.ExpressScopeHeld) as held:
        restore_submission.submit(db, task, settings, real_worker)
    restore_submission.release_submission_held(db, task, real_worker, held.value)
    assert not db.scalar(select(main.TransferQueueItem.id))
    db.commit()
    main.pause_wave(wave.id, db)
    pause = db.scalars(select(main.Event).where(
        main.Event.wave_id == wave.id, main.Event.kind == 'EXPRESS_PAUSED_RESTORE_SCHEDULED')).one()
    original_kind = pause.kind
    pause.message = 'private-pause-text'
    db.commit()
    target = 'a'*40
    execution = maintenance.enter(db.bind, actor='test', reason='prequeue', revision=target)
    script = Path('scripts/inspect-express-rollback.sql').read_text()
    def capture(filename):
        db.commit()
        with closing(db.bind.raw_connection()) as raw, raw.driver_connection.cursor() as cursor:
            cursor.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
            export_rollback(cursor, script, job_id, tmp_path / filename)
        assert 'private-' not in (tmp_path / filename).read_text()
    def acknowledge(revision):
        db.execute(maintenance.participants.delete())
        db.execute(maintenance.participants.insert(), [
            dict(component=component, protocol=maintenance.PROTOCOL_VERSION, generation=execution['generation'],
                 state='HELD', revision=revision, process_id='e'*32, last_seen_at=main.utcnow())
            for component in maintenance.COMPONENTS])
        db.commit()
        assert maintenance.status(db.bind, inspect_work=False)['quiescent']
    acknowledge('b'*40)
    # An explicit revocation must survive the installation. The captures
    # must not leak the revoked scope, even for a different job.
    stamp = main.utcnow() - timedelta(hours=2)
    db.execute(grants.insert().values(id=1, revision=2, source_id=source.id, build='b'*40,
        proposal=None, fingerprint='a'*64, expires_at=stamp + timedelta(hours=1)))
    db.execute(dispatch_control.insert().values(id=1, revision=2, source_id=source.id,
        job_id=job_id+1, build='b'*40, boot='private-boot', generation=0, candidate='c'*64,
        fingerprint='d'*64, issued_at=stamp, expires_at=stamp + timedelta(hours=1),
        revoked_at=stamp + timedelta(minutes=30)))
    capture('before.csv')
    maintenance.mark(db.bind, 'UPDATING', execution_id=execution['execution_id'])
    maintenance.mark(db.bind, 'PAUSED_AFTER_UPDATE', execution_id=execution['execution_id'],
        update_result=dict(maintenance_id=execution['execution_id'], state='SUCCEEDED', current_revision=target))
    acknowledge(target)
    compare = runpy.run_path('scripts/compare-express-rollback.py')['compare']
    def review():
        capture('after.csv')
        return compare(tmp_path / 'before.csv', tmp_path / 'after.csv')
    initial = review()
    assert initial['evidence_matches'] and not initial['resume_authorized']
    assert initial['baseline_coverage']['import_membership']
    assert initial['baseline_coverage']['sei_receipt']
    # A PAUSED label alone is not sufficient to recover the original step.
    assert initial['baseline_coverage']['operator_wave_pause']
    for record, field, changed in (
        (pause, 'kind', 'EXPRESS_PAUSED_TRANSFER_DRAINING'),
        (pause, 'kind', 'EXPRESS_WAVE_RESUMED'),
        (pause, 'kind', 'UNRELATED_EVENT'),
        (source, 'status', 'PAUSED'), (source, 'archived_at', main.utcnow()),
        (source.migration_project, 'status', 'PAUSED'),
        (source.migration_project, 'archived_at', main.utcnow()),
        (source, 'continuous_transfer_drain_requested', True),
        (source.migration_project, 'continuous_transfer_drain_requested', True),
        (settings, 'continuous_transfer_drain_requested', True),
    ):
        previous = getattr(record, field)
        assert previous != changed
        setattr(record, field, changed)
        result = review()
        field_changed = ('wave_membership_fingerprint' if record is pause
                         else 'global_drain_fingerprint' if record is settings
                         else 'owner_holds_fingerprint')
        assert field_changed in result['changed_fields'] and not result['evidence_matches']
        setattr(record, field, previous)
    assert pause.kind == original_kind and wave.status == 'PAUSED'
    main.record_event(db, 'UNRELATED_EVENT', 'private-unrelated', source.id, wave.id)
    assert review()['evidence_matches']
    main.record_event(db, 'EXPRESS_WAVE_RESUMED', 'private-resumed', source.id, wave.id)
    assert review()['changed_fields'] == ['operator_pauses', 'wave_membership_fingerprint']
    latest = db.scalars(select(main.Event).where(main.Event.kind == 'EXPRESS_WAVE_RESUMED')).one()
    latest.kind = original_kind
    assert review()['changed_fields'] == ['wave_membership_fingerprint']
    db.delete(latest)
    assert review()['evidence_matches']
    child = db.get(main.WaveCreationConfiguration, wave.creation_configuration_id)
    for record, field, changed in (
        (run, 'status', 'PAUSED'), (run, 'completed_at', main.utcnow()),
        (run, 'selection_prefix', 'private-drift/'), (run, 'next_sequence', run.next_sequence + 1),
        (child, 'revision', child.revision + 1), (child, 'parameters_json', '{"prefix":"private-scope"}'),
        (wave, 'restore_reapproval_required', True),
    ):
        original = getattr(record, field)
        setattr(record, field, changed)
        assert review()['changed_fields'] == ['wave_membership_fingerprint'], field
        setattr(record, field, original)
    original = child.parameters_json
    child.parameters_json = 'x' * 32769
    with pytest.raises(ValueError, match='truncated'):
        review()
    child.parameters_json = original
    owners = incremental_pipeline.run_owners
    owner = db.execute(select(owners).where(owners.c.run_id == run.id)).mappings().one()
    db.execute(owners.update().where(owners.c.run_id == run.id).values(configuration_id=child.id))
    with pytest.raises(ValueError, match='ownership'):
        review()
    db.execute(owners.delete().where(owners.c.run_id == run.id))
    with pytest.raises(ValueError, match='ownership'):
        review()
    db.execute(owners.insert().values(**owner))
    links = incremental_pipeline.batch_runs
    link_row = db.execute(select(links).where(links.c.run_id == run.id)).mappings().one()
    db.execute(links.delete().where(links.c.run_id == run.id))
    with pytest.raises(ValueError, match='ownership'):
        review()
    db.execute(links.insert().values(**link_row))
    assert review()['evidence_matches']
    db.execute(grants.update().values(proposal='private-proposal'))
    with pytest.raises(ValueError, match='authorization'):
        review()
    db.execute(grants.update().values(proposal=None))
    db.execute(dispatch_control.update().values(revoked_at=None))
    with pytest.raises(ValueError, match='authorization'):
        review()
    db.execute(dispatch_control.update().values(revoked_at=stamp + timedelta(minutes=30), revision=4))
    assert review()['changed_fields'] == ['authorization_fingerprint']
    db.execute(dispatch_control.update().values(revision=2))
    assert review()['evidence_matches']
    original = obj.version_id
    obj.version_id = 'private-replacement'
    assert review()['changed_fields'] == ['import_membership']
    obj.version_id = original
    link = db.scalars(select(main.ImportPipelineItem)).one()
    link.sequence += 1
    assert review()['changed_fields'] == ['import_membership']
    link.sequence -= 1
    task.attempts += 1
    assert review()['changed_fields'] == ['sei_preparation']
    task.attempts -= 1
    route = source.aws_endpoint_snapshot_json
    source.aws_endpoint_snapshot_json = '{"endpoint":"private-changed"}'
    assert review()['changed_fields'] == ['configuration_scope_fingerprint']
    source.aws_endpoint_snapshot_json = route
    assert review()['evidence_matches']
    for kind in ('SUBMIT_BATCH_RESTORE', 'POLL_RESTORE'):
        task.kind = kind
        with pytest.raises(ValueError, match='unexpected restore evidence'):
            review()
    task.kind = 'PREPARE_STANDARD'
    unrelated = main.Wave(source_id=source.id, name='ordinary', max_bytes=10**12,
                          restore_days=3, restore_tier='BULK')
    db.add(unrelated)
    db.flush()
    attempt = main.RestoreAttempt(wave_id=unrelated.id, aws_region=source.aws_region)
    db.add(attempt)
    assert review()['evidence_matches']
    for field, value in [('restore_requested_at', main.utcnow()), ('restore_expires_at', main.utcnow()),
                         ('restore_attempt_id', attempt.id)]:
        setattr(obj, field, value)
        with pytest.raises(ValueError, match='unexpected restore evidence'):
            review()
        setattr(obj, field, None)
    assert review()['evidence_matches']
    db.execute(store.preparations.update().values(progress_json='x'*(store.MAX_JSON + 1)))
    with pytest.raises(ValueError, match='truncated'):
        review()
    db.execute(store.preparations.update().values(progress_json='{"cursor":0}'))
    assert review()['changed_fields'] == ['sei_preparation']
    db.execute(store.preparations.delete())
    assert review()['changed_fields'] == ['sei_preparation']
    db.execute(main.Task.__table__.insert(), [
        dict(kind='PREPARE_STANDARD', wave_id=wave.id) for _ in range(1024)])
    with pytest.raises(ValueError, match='truncated'):
        review()


@pytest.mark.parametrize('change', ['audit_receipts', 'retry_context', 'orphan_parts'])
def test_rollback_detects_local_evidence_loss_without_new_transfers(listing, schema_receipt, change):
    db = listing[0]
    listed_batch(listing, 'rollback-retention', page('approved/one'))
    job_id = db.scalar(select(incremental_pipeline.batches.c.job_id))
    obj = db.scalars(select(main.ObjectRecord).where(main.ObjectRecord.wave_id.is_not(None))).one()
    item = main.TransferQueueItem(source_id=obj.source_id, wave_id=obj.wave_id, object_id=obj.id,
                                  size_bytes=obj.size_bytes, state='MULTIPART_RESUME', attempts=1)
    db.add(item)
    if change == 'audit_receipts':
        # Commit retires the upload ID and working parts, not Deep Audit evidence.
        item.state = obj.state = 'TRANSFERRED'
        item.transferred_at = obj.transferred_at = main.utcnow()
        obj.delivery_integrity_status = 'OCI_ACCEPTED'
        obj.delivery_integrity_algorithm = 'SHA256_MULTIPART'
        obj.checksum_algorithm = 'SHA256_MULTIPART_PARTS'
        obj.multipart_part_size = 16777216
        obj.multipart_parts_json = '{"1":{"etag":"private-audit-receipt"}}'
        changes = [(obj, 'multipart_parts_json', '{}'), (obj, 'multipart_part_size', 33554432),
                   (obj, 'checksum_algorithm', None), (obj, 'source_checksum', 'private-source-digest')]
    elif change == 'retry_context':
        item.priority_details_json = '{"resume_reason":"EXPRESS_CREATE_UNCONFIRMED","copy_retry":{"oci_401_failures":2}}'
        item.decision_reason = 'private-reason'
        changes = [(item, 'priority_details_json', '{}'), (item, 'decision_reason', None)]
    else:
        part = main.MultipartCheckpointPart(object_id=obj.id, part_number=1, size_bytes=4,
                                            etag='private-part', checksum_sha256='private-digest')
        db.add(part)
        changes = [(part, 'etag', 'private-replacement')]
    db.commit()
    script = Path('scripts/inspect-express-rollback.sql').read_text()
    query = 'BEGIN' + script.split('BEGIN', 1)[1].split('\\else', 1)[0]
    with closing(db.bind.raw_connection()) as raw, raw.driver_connection.cursor() as cursor:
        def read(*, allow_truncated=False):
            cursor.execute(query.replace(":'job_id'", str(job_id)))
            while cursor.description is None:
                assert cursor.nextset()
            result = dict(zip((column.name for column in cursor.description), cursor.fetchone()))
            assert cursor.nextset() and cursor.statusmessage == 'COMMIT'
            assert 'private-' not in repr(result)
            if not allow_truncated:
                assert result['multipart_parts']['parked_parts'] == 0
            return result

        baseline = read()
        for target, field, value in changes:
            original = getattr(target, field)
            setattr(target, field, value)
            db.commit()
            current = read()
            assert baseline['queue'] == current['queue']
            assert current['multipart_parts']['parts'] == baseline['multipart_parts']['parts']
            assert any(current[key] != baseline[key] for key in (
                'multipart_uploads_fingerprint', 'queue_membership_fingerprint', 'multipart_parts')), field
            setattr(target, field, original)
            db.commit()
        if change == 'orphan_parts':
            obj.multipart_upload_id = '   '
            db.commit()
            assert read()['multipart_parts']['parts'] == 1
        if change == 'retry_context':
            # Make the aggregate payload exceed the cap without moving a
            # large string between the database and the test client.
            db.execute(text("UPDATE transfer_queue_items SET priority_details_json = repeat('x', 67108864) "
                            "WHERE id = :item"), {'item': item.id})
            db.commit()
            oversized = read(allow_truncated=True)
            assert oversized['truncated'] and oversized['queue_membership_fingerprint'] is None
            assert oversized['multipart_uploads_fingerprint'] is None


def test_rollback_inspection_distinguishes_missing_batches_from_preserved_work(listing, schema_receipt):
    db, _, _, _ = listing
    if db.bind.dialect.name != 'postgresql':
        pytest.skip('Operator query uses psql and PostgreSQL')
    source = Path('scripts/inspect-express-rollback.sql').read_text()
    script = source.split('BEGIN', 1)[1].split('\\else', 1)[0]
    script = 'BEGIN' + script

    with closing(db.bind.raw_connection()) as raw, raw.driver_connection.cursor() as cursor:
        def read(job_id):
            cursor.execute(script.replace(":'job_id'", str(int(job_id))))
            while cursor.description is None:
                assert cursor.nextset()
            row = dict(zip((column.name for column in cursor.description), cursor.fetchone()))
            assert cursor.nextset() and cursor.statusmessage == 'COMMIT'
            return row

        missing = read(98765)
        assert missing['requested_job_id'] == 98765 and missing['job_id'] is None
        assert missing['queue'] is None and missing['aws_restore_evidence'] is None
        listed_batch(listing, 'rollback-inspection', page('approved/one'))
        job_id = db.scalar(select(incremental_pipeline.batches.c.job_id))
        wave = db.scalars(select(main.Wave)).one()
        obj = db.scalars(select(main.ObjectRecord).where(main.ObjectRecord.wave_id == wave.id)).one()
        obj.multipart_upload_id = 'not-in-output'
        item = main.TransferQueueItem(source_id=obj.source_id, wave_id=wave.id, object_id=obj.id,
                                      size_bytes=obj.size_bytes, state='MULTIPART_RESUME', attempts=1)
        db.add(item)
        part = main.MultipartCheckpointPart(object_id=obj.id, part_number=1, size_bytes=4,
                                            etag='private-etag', checksum_sha256='private-checksum')
        db.add(part)
        db.commit()
        row = read(job_id)
        assert not row['truncated'] and row['waves'] == 1 and row['non_p0_waves'] == 0
        assert row['aws_restore_evidence'] is False
        item.restore_expires_at = main.utcnow()
        db.commit()
        assert read(job_id)['aws_restore_evidence'] is True
        item.restore_expires_at = None
        db.commit()
        assert read(job_id)['aws_restore_evidence'] is False
        assert row['active_transfer_leases'] == 0
        assert row['queue']['MULTIPART_RESUME'] == dict(
            items=1, bytes=obj.size_bytes, attempts=1, checkpoints=1, transfer_stamps=0)
        assert 'not-in-output' not in repr(row) and 'approved/one' not in repr(row)
        assert 'private-etag' not in repr(row) and 'private-checksum' not in repr(row)
        assert row['multipart_parts']['parts'] == 1
        assert row['multipart_parts']['parked_parts'] == 1
        assert not row['express_lane_fence']['reserved']
        policies = express_priority.policies
        owned = policies.c.wave_id == wave.id
        prefix = db.scalar(select(policies.c.prefix).where(owned))
        db.execute(policies.update().where(owned).values(prefix='private-replacement/'))
        db.commit()
        rerouted = read(job_id)
        assert rerouted['non_p0_waves'] == 0 and rerouted['queue'] == row['queue']
        assert rerouted['wave_membership_fingerprint'] != row['wave_membership_fingerprint']
        assert 'private-replacement' not in repr(rerouted)
        db.execute(policies.update().where(owned).values(prefix=prefix))
        item.retry_at = main.utcnow() + timedelta(minutes=5)
        db.commit()
        delayed = read(job_id)
        assert delayed['wave_membership_fingerprint'] == row['wave_membership_fingerprint']
        assert delayed['queue'] == row['queue']
        assert delayed['queue_membership_fingerprint'] != row['queue_membership_fingerprint']
        item.retry_at = None
        token = 'a' * 32
        db.execute(windows.reservation.insert().values(id=1, item_id=item.id, token=token, lease_token='private-lease',
            part_count=1, reserved_bytes=4, valid_until=main.utcnow()))
        db.execute(windows.part_requests.insert().values(token=token, part_number=2, size_bytes=4,
            upload_id='not-in-output', client_request_id='private-request-1'))
        db.commit()
        fenced = read(job_id)['express_lane_fence']
        assert fenced['reserved'] and fenced['in_batch'] and fenced['part_requests'] == 1
        assert not fenced['commit_intent'] and 'private-' not in repr(fenced)
        db.execute(windows.part_requests.update().values(client_request_id='private-request-2'))
        db.commit()
        assert read(job_id)['express_lane_fence']['fingerprint'] != fenced['fingerprint']
        db.execute(windows.part_requests.delete())
        db.execute(windows.reservation.update().values(part_count=0, reserved_bytes=0))
        db.execute(windows.commit_intent.insert().values(token=token, object_id=obj.id, upload_id='not-in-output',
            upload_marker='b'*32, endpoint='https://oci.test', namespace='test', bucket='test',
            object_key='approved/one', size_bytes=obj.size_bytes, source_etag='private-etag',
            checksum='private-checksum'))
        db.commit()
        armed = read(job_id)['express_lane_fence']
        assert armed['commit_intent'] and armed['part_requests'] == 0 and armed != fenced
        assert 'approved/one' not in repr(armed) and 'private-checksum' not in repr(armed)
        db.execute(windows.commit_intent.update().values(dispatch_fingerprint='e' * 64))
        db.commit()
        with_identity = read(job_id)['express_lane_fence']
        assert with_identity['fingerprint'] != armed['fingerprint']
        assert 'e' * 64 not in repr(with_identity)
        batch = main.TransferDispatchBatch(source_id=item.source_id, wave_id=item.wave_id)
        db.add(batch)
        db.commit()
        baseline = read(job_id)
        assert baseline['multipart_parts'] == row['multipart_parts']
        # A parked copy may lose its recovery identity without acquiring a live lease.
        for field, value in (
            ('dispatch_batch_id', batch.id), ('lease_owner', 'private-stale-owner'),
            ('lease_token', 'private-stale-token'), ('lease_expires_at', main.utcnow() - timedelta(minutes=1)),
        ):
            previous = getattr(item, field)
            setattr(item, field, value)
            db.commit()
            changed = read(job_id)
            assert changed['express_lane_fence'] == with_identity
            assert changed['active_transfer_leases'] == baseline['active_transfer_leases'] == 0
            assert changed['queue_membership_fingerprint'] != baseline['queue_membership_fingerprint'], field
            assert 'private-stale-' not in repr(changed)
            setattr(item, field, previous)
            db.commit()
        item.transferred_at = main.utcnow()
        db.commit()
        changed_receipt_stamp = read(job_id)
        assert changed_receipt_stamp['queue'] == row['queue']
        assert changed_receipt_stamp['queue_membership_fingerprint'] != row['queue_membership_fingerprint']
        assert changed_receipt_stamp['wave_membership_fingerprint'] == row['wave_membership_fingerprint']
        obj.transferred_at = item.transferred_at
        obj.delivery_integrity_status = 'OCI_ACCEPTED'
        obj.delivery_integrity_algorithm = 'SHA256'
        obj.delivery_integrity_checksum = 'private-original-receipt-checksum'
        obj.delivery_integrity_verified_at = item.transferred_at
        item.state = 'TRANSFERRED'
        db.commit()
        delivered = read(job_id)
        assert delivered['multipart_parts']['parked_parts'] == 0
        obj.delivery_integrity_checksum = 'private-updated-receipt-checksum'
        db.commit()
        replaced = read(job_id)
        assert delivered['queue'] == replaced['queue']
        assert delivered['queue']['TRANSFERRED']['transfer_stamps'] == 1
        assert delivered['queue_membership_fingerprint'] != replaced['queue_membership_fingerprint']
        assert 'private-original-receipt-checksum' not in repr(delivered)
        assert 'private-updated-receipt-checksum' not in repr(replaced)
        item.state, item.transferred_at, obj.transferred_at = 'MULTIPART_RESUME', None, None
        obj.delivery_integrity_status = obj.delivery_integrity_algorithm = None
        obj.delivery_integrity_checksum = obj.delivery_integrity_verified_at = None
        wave.status = 'PAUSED'
        db.commit()
        paused = read(job_id)
        assert paused['waves'] == row['waves'] and paused['non_p0_waves'] == 0
        assert paused['wave_membership_fingerprint'] != row['wave_membership_fingerprint']
        assert row['decision_history']['records'] == 0
        express_decisions.record(db, wave.id, item.id, 'RESTORE_RISK', main.utcnow())
        db.commit()
        history_before = read(job_id)['decision_history']
        assert history_before['records'] == 1
        db.execute(express_decisions.history.update().where(
            express_decisions.history.c.wave_id == wave.id).values(reason='INSUFFICIENT_SLACK'))
        db.commit()
        history_after = read(job_id)['decision_history']
        assert history_after['records'] == 1 and history_after['fingerprint'] != history_before['fingerprint']
        assert 'INSUFFICIENT_SLACK' not in repr(history_after)
        part.checksum_sha256 = 'changed-checksum'
        db.commit()
        changed = read(job_id)
        assert changed['queue'] == row['queue'] and changed['multipart_parts']['parts'] == 1
        assert changed['multipart_parts']['parts_fingerprint'] != row['multipart_parts']['parts_fingerprint']
        assert changed['multipart_uploads_fingerprint'] == row['multipart_uploads_fingerprint']
        obj.multipart_upload_id = 'replacement-upload'
        db.commit()
        replacement = read(job_id)
        assert replacement['multipart_uploads_fingerprint'] != row['multipart_uploads_fingerprint']
        obj.multipart_parts_json = '{"1":{"etag":"legacy-private-etag"}}'
        db.commit()
        legacy = read(job_id)
        assert legacy['multipart_uploads_fingerprint'] != replacement['multipart_uploads_fingerprint']
        assert 'legacy-private-etag' not in repr(legacy)
        for field, value in (
            ('multipart_upload_marker', 'd' * 32),
            ('multipart_part_size', 4),
            ('transfer_progress_bytes', 4),
            ('destination_object_key', 'private-replacement-destination'),
            ('version_id', 'private-replacement-version'),
        ):
            setattr(obj, field, value)
            db.commit()
            updated = read(job_id)
            assert updated['queue'] == legacy['queue']
            assert updated['multipart_parts'] == legacy['multipart_parts']
            assert updated['multipart_uploads_fingerprint'] != legacy['multipart_uploads_fingerprint']
            if isinstance(value, str):
                assert value not in repr(updated)
            legacy = updated
        recorded_id = obj.multipart_upload_id
        obj.multipart_upload_id = None
        db.commit()
        pending_create = read(job_id)
        assert pending_create['unconfirmed_creates']['items'] == 1
        obj.version_id = 'private-new-create-version'
        db.commit()
        retargeted = read(job_id)
        assert retargeted['unconfirmed_creates'] != pending_create['unconfirmed_creates']
        assert retargeted['queue_membership_fingerprint'] != pending_create['queue_membership_fingerprint']
        assert 'private-new-create-version' not in repr(retargeted)
        obj.multipart_upload_marker = 'e' * 32
        db.commit()
        replacement_create = read(job_id)
        assert replacement_create['unconfirmed_creates']['items'] == 1
        assert replacement_create['unconfirmed_creates'] != retargeted['unconfirmed_creates']
        assert 'e' * 32 not in repr(replacement_create)
        obj.multipart_upload_marker = None
        db.commit()
        assert read(job_id)['unconfirmed_creates']['items'] == 0
        obj.multipart_upload_id = recorded_id
        item.lease_token = 'private-lease'
        item.lease_expires_at = main.utcnow() + timedelta(minutes=2)
        db.commit()
        leased = read(job_id)
        assert leased['active_transfer_leases'] == 1 and 'private-lease' not in repr(leased)
        db.add(main.RestoreAttempt(wave_id=wave.id, aws_region='us-east-1'))
        db.commit()
        assert read(job_id)['aws_restore_evidence'] is True
        # Exercise the multipart bound independently of the run bound.
        db.execute(main.MultipartCheckpointPart.__table__.insert(), [
            dict(object_id=obj.id, part_number=n, size_bytes=4, etag='etag', checksum_sha256='checksum')
            for n in range(2, 20002)
        ])
        db.commit()
        limited = read(job_id)
        assert limited['truncated']
        assert limited['wave_membership_fingerprint'] is limited['queue_membership_fingerprint'] is None
        assert limited['decision_history'] is None
        assert limited['queue'] is limited['multipart_parts'] is limited['multipart_uploads_fingerprint'] is None
        db.execute(main.MultipartCheckpointPart.__table__.delete().where(
            main.MultipartCheckpointPart.part_number > 1))
        db.execute(incremental_pipeline.batch_runs.insert(), [
            dict(job_id=job_id, run_id=offset, priority=0) for offset in range(10000, 10513)
        ])
        db.commit()
        limited = read(job_id)
        assert limited['truncated']
        assert limited['queue'] is limited['waves'] is limited['aws_restore_evidence'] is None


def export_rollback(cursor, script, job_id, path):
    query = script.split('WITH batch', 1)[1].rsplit('COMMIT;', 1)[0]
    query = ('WITH batch' + query).strip().removesuffix(';')
    with path.open('wb') as handle:
        with cursor.copy('COPY (' + query.replace(":'job_id'", str(int(job_id)))
                         + ') TO STDOUT WITH (FORMAT CSV, HEADER)') as copied:
            for chunk in copied:
                handle.write(chunk)


def _maintenance_turn(schema, revision, approval, ordinary_key, sender):
    """Start a fresh interpreter for each simulated worker revision and release."""
    from app import (audit_execution, console_read_worker, discovery_execution, maintenance,
                     real_worker as worker, restore_execution, transfer_execution)

    url = make_url(os.environ['RAIJIN_TEST_POSTGRES_URL'])
    assert url.host in ('localhost', '127.0.0.1') and url.database == 'maintenance_test'
    assert schema.startswith('restore_priority_test_') and schema.replace('_', '').isalnum()
    engine = create_engine(url, connect_args={'options': f'-c search_path={schema}'})
    os.environ['RAIJIN_BUILD_REVISION'] = revision
    assert not express_priority.PILOT_ENABLED
    if approval is not None:
        express_priority.APPROVED_BATCH = approval
        express_priority.PILOT_ENABLED = True
    executors = (worker, restore_execution, discovery_execution, audit_execution, transfer_execution)
    for executor in executors:
        executor.SessionLocal = sessionmaker(bind=engine, expire_on_commit=False)
    s3, dest = Mock(), Mock()
    worker.aws_clients = lambda *_: (s3, None, None)
    worker.read_oci_runtime_config = lambda: {}
    worker.oci.auth.signers.InstancePrincipalsSecurityTokenSigner = object
    worker.resolve_object_storage_namespace = lambda *_: ('test', None)
    worker.object_storage_client = lambda *_, **kw: dest
    if ordinary_key is None:
        assert maintenance.is_active(engine)
        worker.run_once('raikou-shin')
        for executor in executors[1:]:
            executor.run_once()
        stop = Event()
        console_read_worker.start(engine, mode='producer', blocking=True, stop=stop,
                                  boundary=lambda _: stop.set())
        assert not s3.mock_calls and not dest.mock_calls
    else:
        assert not maintenance.is_active(engine) and not express_priority.PILOT_ENABLED
        s3.get_object.return_value = dict(Body=io.BytesIO(b'x'), ContentLength=1)
        s3.get_object_tagging.return_value = {'TagSet': []}
        dest.base_client.endpoint = 'https://oci.test'
        for _ in range(2):
            discovery_execution.run_once()
            transfer_execution.run_once()
        s3.list_objects_v2.assert_not_called()
        s3.get_object.assert_called_once()
        assert s3.get_object.call_args.kwargs['Key'] == ordinary_key
        dest.put_object.assert_called_once()
        dest.create_multipart_upload.assert_not_called()
        dest.upload_part.assert_not_called()
        dest.commit_multipart_upload.assert_not_called()
    engine.dispose()
    sender.send(maintenance.PROCESS_ID)
    sender.close()


@pytest.mark.parametrize('interruption', ['stop', 'lost-create', 'lost-part', 'lost-commit', 'operator-pause'])
def test_two_batch_rollback_across_worker_restarts(listing, restart_lane, monkeypatch, tmp_path, interruption):
    from app import aws_permission_jobs, console_read_models, maintenance
    from test_console_read_models import settle

    db, _, submit, step = listing
    schema, modified, now, approval = restart_lane
    # The bootstrap point by itself is RECOVERING, never authority to copy.
    now += timedelta(seconds=1)
    monkeypatch.setattr(main, 'utcnow', lambda: now)
    monkeypatch.setattr(console_read_models, 'now', lambda: now)
    db.add(main.RuntimeLaneMeasurement(observed_at=now, aggregate_mbps=900, active_workers=2))
    db.commit()
    settle(db.bind, max_turns=200)
    install_schema_receipt(db)
    operator_pause = interruption == 'operator-pause'
    if operator_pause:
        interruption = 'stop'
    lost_commit = interruption == 'lost-commit'
    lost_part = interruption == 'lost-part'
    lost_create = interruption == 'lost-create'
    reserved = lost_part or lost_commit
    result = _process_turn(_turn, schema, interruption, modified, now, approval)
    if lost_commit:
        calls, _ = result  # No receipt is available to the recovering worker.
        assert calls == ([1, 2, 3, 4, 5], 1, 1)
    elif lost_create:
        assert result == ([], 1, 0)
    else:
        assert result == ([1, 2, 3, 4], 1, 0)
    db.expire_all()
    parked = db.scalars(select(main.TransferQueueItem)).one()
    assert parked.state == 'MULTIPART_RESUME' and parked.lease_token is None

    def evidence():
        db.expire_all()
        parts = db.execute(select(main.MultipartCheckpointPart.__table__).where(
            main.MultipartCheckpointPart.object_id == parked.object_id).order_by(
            main.MultipartCheckpointPart.part_number)).all()
        confirmed = {'stop': [1, 2, 3, 4], 'lost-create': [], 'lost-part': [1, 3, 4], 'lost-commit': [1, 2, 3, 4, 5]}
        assert [part.part_number for part in parts] == confirmed[interruption]
        grant = db.execute(select(windows.reservation)).one_or_none()
        traces = db.execute(select(windows.part_requests).order_by(windows.part_requests.c.part_number)).all()
        obj = db.get(main.ObjectRecord, parked.object_id)
        intent = db.execute(select(windows.commit_intent)).one_or_none()
        assert (intent is not None) is lost_commit
        if lost_commit:
            assert not traces and grant.item_id == parked.id and grant.token == intent.token
            assert grant.part_count == grant.reserved_bytes == 0
            assert intent.object_id == obj.id and intent.upload_id == obj.multipart_upload_id
            assert intent.dispatch_fingerprint == windows.dispatch_fingerprint(
                parked, obj, db.get(main.Source, parked.source_id))
        elif lost_part:
            assert grant.item_id == parked.id and grant.reserved_bytes == 4 * PART_BYTES
            assert [trace.part_number for trace in traces] == [1, 2, 3, 4]
            assert all(trace.token == grant.token and trace.upload_id == 'restart' for trace in traces)
        else:
            assert not grant and not traces
        assert parked.state == 'MULTIPART_RESUME' and not parked.lease_token and parked.attempts == 0
        assert obj.multipart_upload_id == (None if lost_create else 'restart') and not obj.transferred_at
        if lost_create:
            # The lane recomputes the FIFO ranking after settlement. The
            # retry panel reads the durable cause, not just that ranking.
            from app.transfer_retry_report import reason_for
            assert obj.multipart_upload_marker
            assert reason_for(parked.state, parked.priority_details_json,
                              parked.decision_reason) == 'EXPRESS_CREATE_UNCONFIRMED'
            assert express_decisions.latest(db.connection(), [parked.wave_id],
                holds_only=True)[parked.wave_id]['reason'] == 'EXPRESS_CREATE_UNCONFIRMED'
        assert obj.transfer_progress_bytes == sum(part.size_bytes for part in parts)
        return grant, traces, parts, obj.multipart_upload_marker, intent

    saved = evidence()
    db.commit()
    if operator_pause:
        main.pause_wave(parked.wave_id, db)
        assert evidence() == saved
    listing_id = submit('staged-at-rollback')['job_id']
    job = step(lambda **_: page('approved/staged', token='private-marker'))
    assert job.id == listing_id and job.state == 'READY'
    job.available_at = now - timedelta(minutes=1)
    aws_permission_jobs.install(db.connection())
    db.commit()
    _, wave, ordinary, item = queued(db, 'ordinary-after-rollback')
    db.add(main.Task(wave_id=wave.id, kind='TRANSFER_CONTINUOUS', state='READY'))
    db.commit()

    script = Path('scripts/inspect-express-rollback.sql').read_text()
    target = 'a'*40
    run = maintenance.enter(db.bind, actor='test', reason='Express rollback rehearsal', revision=target)
    jobs = (listing_id, approval.job_id)
    def snapshot(phase, revision, scope):
        process = _process_turn(_maintenance_turn, schema, revision, scope, None)
        status = maintenance.status(db.bind, inspect_work=False)
        assert status['state'] == phase and status['quiescent']
        assert {p['component'] for p in status['workers'] if p['process_id'] == process
                and p['state'] == 'HELD' and p['revision'] == revision} == set(maintenance.COMPONENTS)
        with closing(db.bind.raw_connection()) as raw, raw.driver_connection.cursor() as cursor:
            for identifier in jobs:
                cursor.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY')
                export_rollback(cursor, script, identifier, tmp_path / f'{identifier}-{phase}.csv')
                raw.driver_connection.commit()
        return process

    previous = snapshot('QUIESCENT', 'b'*40, approval)
    maintenance.mark(db.bind, 'UPDATING', execution_id=run['execution_id'])
    maintenance.mark(db.bind, 'PAUSED_AFTER_UPDATE', execution_id=run['execution_id'],
                     update_result=dict(maintenance_id=run['execution_id'], state='SUCCEEDED', current_revision=target))
    current = snapshot('PAUSED_AFTER_UPDATE', target, None)
    assert previous != current
    monkeypatch.syspath_prepend('scripts')
    review = runpy.run_path('scripts/express-pilot-evidence.py')['rollback_evidence']
    pairs = [(tmp_path / f'{identifier}-QUIESCENT.csv', tmp_path / f'{identifier}-PAUSED_AFTER_UPDATE.csv')
             for identifier in jobs]
    report, pairing = review(*pairs, reviewed_revision=target)
    if lost_create:
        # A preserved creation marker is not evidence of checkpointed bytes.
        assert pairing == 'COVERAGE_INCOMPLETE', report
        assert report['staged_discovery']['state'] == 'PRESERVED'
        parked_report = report['parked_multipart']
        assert parked_report['state'] == 'INSUFFICIENT_COVERAGE'
        assert parked_report['missing_coverage'] == ['parked_multipart_parts']
        compare = runpy.run_path('scripts/compare-express-rollback.py')['compare']
        result = compare(*pairs[1], require_unconfirmed_create=True)
        assert result['evidence_matches'] and not result['missing_required_coverage']
        assert not result['resume_authorized']
    else:
        assert pairing == 'SAME_MAINTENANCE_EXECUTION', report
        assert all(result['state'] == 'PRESERVED' for result in report.values())
    for name, result in report.items():
        coverage = result['baseline_coverage']
        assert coverage['operator_wave_pause'] is (operator_pause and name == 'parked_multipart')
        assert coverage['unconfirmed_multipart_creation'] is (lost_create and name == 'parked_multipart')
        assert coverage['express_reservation'] is reserved
        assert coverage['express_part_requests'] is lost_part
        assert coverage['express_commit_intent'] is lost_commit
        assert coverage['express_reservation_in_batch'] is (reserved and name == 'parked_multipart')
    for pair in pairs:
        for capture in pair:
            data = capture.read_text()
            assert all(trace.client_request_id not in data for trace in saved[1])
            if lost_create:
                assert saved[3] not in data
            if lost_commit:
                assert saved[4].token not in data and saved[4].dispatch_fingerprint not in data
    assert not maintenance.resume(db.bind, execution_id=run['execution_id'])['active']
    released = _process_turn(_maintenance_turn, schema, target, None, ordinary.object_key)
    assert released not in (previous, current)
    db.expire_all()
    assert item.state == 'TRANSFERRED' and ordinary.delivery_integrity_status == 'OCI_ACCEPTED'
    if operator_pause:
        assert db.get(main.Wave, parked.wave_id).status == 'PAUSED'
        db.commit()
        assert _process_turn(_turn, schema, 'wave-held', modified, now, approval) == ([], 0, 0)
        assert evidence() == saved
    assert job.state == 'READY' and job.attempts == 1
    assert db.scalar(select(incremental_pipeline.batches.c.cursor).where(
        incremental_pipeline.batches.c.job_id == listing_id)) == 'private-marker'
    assert evidence() == saved
    if reserved or lost_create:
        db.commit()
        # Restoring approval cannot establish the outcome of an issued request.
        stage = 'fenced' if lost_commit else 'part-fenced' if lost_part else 'create-fenced'
        assert _process_turn(_turn, schema, stage, modified, now, approval) == ([], 0, 0)
        assert evidence() == saved
    assert not db.scalar(select(main.RestoreAttempt.id))


def test_rollback_inspection_detects_discovery_checkpoint_replacement(listing, schema_receipt, tmp_path):
    db, source, submit, step = listing
    if db.bind.dialect.name != 'postgresql':
        pytest.skip('Operator query uses psql and PostgreSQL')
    submit()
    job = step(lambda **_: page('approved/private-key', token='original-private-token'))
    script = 'BEGIN' + Path('scripts/inspect-express-rollback.sql').read_text().split(
        'BEGIN', 1)[1].split('\\else', 1)[0]
    with closing(db.bind.raw_connection()) as raw, raw.driver_connection.cursor() as cursor:
        def read():
            cursor.execute(script.replace(":'job_id'", str(job.id)))
            while cursor.description is None:
                assert cursor.nextset()
            return dict(zip((col.name for col in cursor.description), cursor.fetchone()))

        before = read()
        assert before['has_cursor'] and before['waves'] == 0
        assert before['run_ownership_verified'] is True
        assert before['checkpoint_pages_completed'] == before['checkpoint_objects_observed'] == 1
        assert before['checkpoint_bytes_observed'] == 50 * 1024**3
        assert before['discovery_state'] == 'READY' and before['active_discovery_lease'] is False
        assert before['current_configuration_revision'] == before['revision']
        assert before['configuration_scope_fingerprint']
        assert before['staged_discovery']['items'] == 1
        # A pending listing must still belong to the same request and
        # historical scope even if all counters and the cursor are intact.
        for table, changes in (
            (incremental_pipeline.batches, dict(request_id='private-replacement-request')),
            (incremental_pipeline.summaries, dict(choice='NEW_ONLY')),
            (incremental_pipeline.summaries, dict(preview_job_id=job.id)),
        ):
            where = table.c.job_id == job.id
            original = db.execute(select(table).where(where)).mappings().one()
            db.execute(table.update().where(where).values(**changes))
            db.commit()
            changed = read()
            assert changed['cursor_fingerprint'] == before['cursor_fingerprint']
            assert changed['staged_discovery'] == before['staged_discovery']
            assert 'private-replacement-request' not in repr(changed)
            assert {key for key in before if changed[key] != before[key]} - {'captured_at'} == {
                'discovery_scope_fingerprint'}
            db.execute(table.update().where(where).values({key: original[key] for key in changes}))
            db.commit()
        staged = incremental_pipeline.items
        db.execute(staged.update().where(staged.c.job_id == job.id).values(etag='private-replacement'))
        db.commit()
        altered = read()
        assert altered['staged_discovery']['items'] == 1
        assert altered['staged_discovery']['fingerprint'] != before['staged_discovery']['fingerprint']
        assert altered['checkpoint_bytes_observed'] == before['checkpoint_bytes_observed']
        assert 'private-replacement' not in repr(altered)
        db.execute(text("""
            INSERT INTO incremental_discovery_items
                (job_id, object_key, etag, last_modified, size_bytes, storage_class, state)
            SELECT :job, 'approved/synthetic-' || n, 'etag', now(), 1, 'STANDARD', 'LISTED'
            FROM generate_series(1, 10000) AS n
        """), {'job': job.id})
        db.commit()
        excessive = read()
        assert excessive['truncated'] and excessive['staged_discovery'] is None
        db.execute(staged.delete().where(staged.c.job_id == job.id,
                                        staged.c.object_key.startswith('approved/synthetic-')))
        db.commit()
        source.destination_prefix = 'private-destination'
        db.commit()
        changed_scope = read()
        assert changed_scope['current_configuration_revision'] == before['current_configuration_revision']
        assert changed_scope['configuration_scope_fingerprint'] != before['configuration_scope_fingerprint']
        assert 'private-destination' not in repr(changed_scope)
        db.execute(incremental_pipeline.batches.update().where(
            incremental_pipeline.batches.c.job_id == job.id).values(cursor='replacement-private-token'))
        job.state = 'RUNNING'
        job.lease_expires_at = main.utcnow() + timedelta(minutes=1)
        job.worker_id = 'private-worker'
        db.commit()
        after = read()
        assert after['has_cursor'] and after['cursor_fingerprint'] != before['cursor_fingerprint']
        assert after['configuration_scope_fingerprint'] == changed_scope['configuration_scope_fingerprint']
        assert after['checkpoint_pages_completed'] == before['checkpoint_pages_completed']
        assert after['discovery_state'] == 'RUNNING' and after['active_discovery_lease'] is True
        for secret in ('private-token', 'private-worker', 'private-key'):
            assert secret not in repr((before, after))
        from app import maintenance
        db.execute(maintenance.control.update().where(maintenance.control.c.id == 1).values(
            active=True, state='QUIESCENT', execution_id='a'*32, target_revision='c'*40))
        generation = db.scalar(select(maintenance.control.c.generation))
        db.execute(maintenance.runs.insert().values(id='a'*32, generation=generation,
            actor='test', reason='test', target_revision='c'*40, state='QUIESCENT',
            previous_policy_json='{}', created_at=main.utcnow()))
        db.execute(maintenance.participants.insert(), [
            dict(component=component, protocol=maintenance.PROTOCOL_VERSION, generation=generation,
                 state='HELD', revision='d'*40, process_id='e'*32, last_seen_at=main.utcnow())
            for component in maintenance.COMPONENTS
        ])
        job.state, job.worker_id, job.lease_expires_at = 'READY', None, None
        db.commit()

        def export(filename):
            export_rollback(cursor, script, job.id, tmp_path / filename)
            raw.driver_connection.commit()

        def compare(*args):
            return subprocess.run([sys.executable, 'scripts/compare-express-rollback.py',
                str(tmp_path / 'before.csv'), str(tmp_path / 'after.csv'), *args], capture_output=True, text=True)

        def assert_unverified_worker(phase, **changes):
            participants = maintenance.participants
            worker = participants.c.component == 'raiju'
            original = db.execute(select(participants).where(worker)).mappings().one()
            db.execute(participants.update().where(worker).values(**changes))
            db.commit()
            export('unverified.csv')
            with (tmp_path / 'unverified.csv').open(newline='') as handle:
                row = next(csv.DictReader(handle))
            assert row['maintenance_state'] == phase
            assert row['maintenance_workers_held'] == 'f', changes
            db.execute(participants.update().where(worker).values({key: original[key] for key in changes}))
            db.commit()

        # A matching generation and protocol are not evidence of a live hold.
        start = main.utcnow() - timedelta(minutes=2)
        db.execute(maintenance.runs.update().values(created_at=start))
        db.commit()
        stale = main.utcnow() - timedelta(seconds=40)
        assert_unverified_worker('QUIESCENT', last_seen_at=stale)
        assert_unverified_worker('QUIESCENT', last_seen_at=main.utcnow() + timedelta(seconds=60))
        assert_unverified_worker('QUIESCENT', revision='b'*40)
        export('before.csv')
        transition = main.utcnow()
        db.execute(maintenance.control.update().where(maintenance.control.c.id == 1).values(
            state='PAUSED_AFTER_UPDATE', updated_at=transition))
        db.commit()
        export('after.csv')
        assert compare().returncode == 2
        db.execute(maintenance.runs.update().where(maintenance.runs.c.id == 'a'*32).values(
            state='PAUSED_AFTER_UPDATE', update_result_json=json.dumps(
                dict(state='SUCCEEDED', current_revision='d'*40))))
        db.commit()
        export('after.csv')
        assert compare().returncode == 2
        db.execute(maintenance.runs.update().where(maintenance.runs.c.id == 'a'*32).values(
            update_result_json=json.dumps(dict(state='SUCCEEDED', current_revision='c'*40))))
        db.commit()
        export('after.csv')
        assert compare().returncode == 2
        db.execute(maintenance.participants.update().values(revision='c'*40))
        db.commit()
        export('after.csv')
        assert compare().returncode == 2  # Correct revision, but the acknowledgements predate the transition.
        db.execute(maintenance.participants.update().values(last_seen_at=main.utcnow()))
        db.commit()
        # A post-transition acknowledgement can also go stale. Simulate
        # an older transition without sleeping or changing the server clock.
        db.execute(maintenance.control.update().values(updated_at=start + timedelta(seconds=10)))
        db.commit()
        assert_unverified_worker('PAUSED_AFTER_UPDATE', last_seen_at=stale)
        db.execute(maintenance.control.update().values(updated_at=transition))
        db.commit()
        export('after.csv')
        discovery_only = compare()
        assert discovery_only.returncode == 0
        discovery_required = compare('--require-staged-discovery')
        assert discovery_required.returncode == 0
        assert json.loads(discovery_required.stdout)['missing_required_coverage'] == []
        original_prefix = job.checkpoint_prefix
        job.checkpoint_prefix = 'private-shifted-prefix/'
        db.commit()
        export('after.csv')
        drift = compare('--require-staged-discovery')
        assert drift.returncode == 1
        assert json.loads(drift.stdout)['changed_fields'] == ['discovery_scope_fingerprint']
        assert 'private-shifted-prefix' not in (tmp_path / 'after.csv').read_text()
        job.checkpoint_prefix = original_prefix
        db.commit()
        export('after.csv')
        insufficient = compare('--require-checkpoint')
        assert insufficient.returncode == 3
        assert json.loads(insufficient.stdout)['missing_required_coverage'] == ['parked_multipart_parts']
        assert json.loads(discovery_only.stdout)['baseline_coverage'] == dict(
            operator_wave_pause=False,
            discovery_cursor=True, staged_discovery=True, parked_transfer=False, multipart_checkpoint=False,
            normalized_multipart_parts=False, dispatch_history=False, completed_transfer_stamps=False,
            express_reservation=False, express_reservation_in_batch=False, express_commit_intent=False, express_part_requests=False,
            import_membership=False, sei_receipt=False, unconfirmed_multipart_creation=False)
        missing_create = compare('--require-unconfirmed-create')
        assert missing_create.returncode == 3
        assert json.loads(missing_create.stdout)['missing_required_coverage'] == ['unconfirmed_multipart_creation']
        db.execute(staged.update().where(staged.c.job_id == job.id).values(etag='changed-during-update'))
        db.commit()
        export('after.csv')
        changed_items = compare()
        assert changed_items.returncode == 1
        assert json.loads(changed_items.stdout)['changed_fields'] == ['staged_discovery']
        assert compare('--require-staged-discovery').returncode == 1
        db.execute(staged.update().where(staged.c.job_id == job.id).values(etag='private-replacement'))
        db.commit()
        db.execute(windows.reservation.insert().values(id=1, item_id=123456, token='b'*32,
            lease_token='private-external-lease', part_count=1, reserved_bytes=4,
            valid_until=main.utcnow()))
        db.commit()
        export('after.csv')
        changed_fence = compare()
        assert changed_fence.returncode == 1
        assert json.loads(changed_fence.stdout)['changed_fields'] == ['express_lane_fence']
        assert 'private-external-lease' not in changed_fence.stdout
        db.execute(windows.reservation.delete())
        db.commit()
        previous_description = db.scalar(text('SELECT description FROM raijin_schema_revisions'))
        db.execute(text("UPDATE raijin_schema_revisions SET description = 'changed receipt'"))
        db.commit()
        export('after.csv')
        schema_changed = compare()
        assert schema_changed.returncode == 1
        assert 'schema_lineage_fingerprint' in schema_changed.stdout
        db.execute(text('UPDATE raijin_schema_revisions SET description = :description, version = version - 1'),
                   dict(description=previous_description))
        db.commit()
        export('after.csv')
        downgraded = compare()
        assert downgraded.returncode == 2 and not downgraded.stdout
        db.execute(text('UPDATE raijin_schema_revisions SET version = version + 1'))
        db.execute(maintenance.operations.insert().values(id='f'*32, component='raiju',
            process_id='e'*32, generation=generation, started_at=main.utcnow()))
        db.commit()
        export('after.csv')
        assert compare().returncode == 2
        db.execute(maintenance.operations.delete().where(maintenance.operations.c.id == 'f'*32))
        db.commit()
        source.destination_prefix = 'private-second-destination'
        db.commit()
        export('after.csv')
        changed = compare()
        assert changed.returncode == 1
        assert 'configuration_scope_fingerprint' in changed.stdout
        assert '"resume_authorized": false' in changed.stdout
        assert 'private-second-destination' not in changed.stdout
        db.execute(maintenance.control.update().where(maintenance.control.c.id == 1).values(
            execution_id='b'*32))
        db.commit()
        export('after.csv')
        assert compare().returncode == 2
        db.execute(maintenance.control.update().where(maintenance.control.c.id == 1).values(
            execution_id='a'*32, state='UPDATING'))
        db.commit()
        export('after.csv')
        assert compare().returncode == 2
        db.execute(maintenance.control.update().where(maintenance.control.c.id == 1).values(
            state='PAUSED_AFTER_UPDATE'))
        db.commit()
        export('after.csv')
        with (tmp_path / 'after.csv').open(newline='') as handle:
            unsafe, = csv.DictReader(handle)
        unsafe['truncated'] = 't'
        with (tmp_path / 'after.csv').open('w', newline='') as handle:
            writer = csv.DictWriter(handle, fieldnames=list(unsafe))
            writer.writeheader()
            writer.writerow(unsafe)
        assert compare().returncode == 2
