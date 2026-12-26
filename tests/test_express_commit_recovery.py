import base64
import hashlib
import io
import json
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import Mock

import oci
import pytest
from sqlalchemy import select, update
from sqlalchemy.orm import sessionmaker

from app import express_commit_recovery as recovery, express_window_reservation as windows, maintenance
from test_restored_transfer_priority import main, queued, session


@pytest.mark.parametrize('modified', ['2026-12-24T10:00:00', '2026-12-24T07:00:00-03:00'])
def test_schema_169_dispatch_fingerprint_contract(modified):
    item = SimpleNamespace(id=1, project_id=2, source_id=3, wave_id=4, dispatch_batch_id=5)
    obj = SimpleNamespace(id=6, object_key='approved/a', destination_object_key='target/a',
                          version_id=None, etag='e', size_bytes=9,
                          last_modified=datetime.fromisoformat(modified), multipart_part_size=4)
    source = SimpleNamespace(s3_bucket='source', s3_prefix='approved/', destination_bucket='target',
                             destination_prefix='target/', aws_region='us-east-1', aws_connection_id=7,
                             aws_connection_region_id=8, aws_endpoint_snapshot_json='{}')
    assert windows.dispatch_fingerprint(item, obj, source) == (
        '4149d61aebfff6dc1dc401ee6f98c19a8badb39ba29d657a9e0ed9bc4766c518')


@pytest.fixture
def candidate(session):
    source, _, obj, item = queued(session, "assisted-recovery")
    windows.metadata.create_all(session.bind)
    stamp = main.utcnow()
    run = 'a' * 32
    marker = 'b' * 32
    token = 'c' * 32
    obj.etag, obj.version_id = 'source-etag', 'source-version'
    obj.destination_object_key, obj.last_modified = 'fixed-target', stamp
    obj.multipart_upload_id, obj.multipart_upload_marker = 'exact-upload', marker
    obj.size_bytes = item.size_bytes = 3
    obj.multipart_part_size = 2
    item.state = main.TransferQueueState.MULTIPART_RESUME
    session.add(main.RuntimeLaneControlState(id=1))
    evidence = [hashlib.sha256(part).digest() for part in (b'ab', b'c')]
    session.add_all(main.MultipartCheckpointPart(
        object_id=obj.id, part_number=number, size_bytes=size, etag='part-etag',
        checksum_sha256=base64.b64encode(digest).decode('ascii'), updated_at=stamp)
        for number, (size, digest) in enumerate(zip((2, 1), evidence), 1))
    session.execute(update(maintenance.control).values(active=True, state='QUIESCENT',
                    generation=1, execution_id=run))
    session.execute(maintenance.participants.insert(), [
        dict(component=name, protocol=1, revision='test', process_id=name,
             generation=1, state='HELD', last_seen_at=stamp) for name in maintenance.COMPONENTS
    ])
    session.execute(windows.reservation.insert().values(id=1, token=token, item_id=item.id,
        lease_token='old', part_count=0, reserved_bytes=0, valid_until=stamp - timedelta(seconds=1)))
    checksum = base64.b64encode(hashlib.sha256(b''.join(evidence)).digest()).decode('ascii')
    session.execute(windows.commit_intent.insert().values(token=token, object_id=obj.id,
        upload_id='exact-upload', upload_marker=marker, endpoint='https://oci.test', namespace='namespace',
        bucket=source.destination_bucket, object_key=main.object_destination_key(obj), size_bytes=obj.size_bytes,
        source_etag=obj.etag, source_version=obj.version_id, checksum=checksum,
        dispatch_fingerprint=windows.dispatch_fingerprint(item, obj, source)))
    session.commit()
    client = Mock()
    client.base_client.endpoint = 'https://oci.test'
    client.head_object.return_value = SimpleNamespace(status=200, headers={
        'ETag': 'oci-etag', 'Content-Length': str(obj.size_bytes),
        'opc-meta-raijin-express-upload': marker, 'opc-meta-raijin-object-id': str(obj.id),
        'opc-meta-raijin-source-etag': obj.etag, 'opc-multipart-sha256': checksum,
    })
    return sessionmaker(bind=session.bind), item.id, obj.id, run, client


def test_drained_batch_settlement_cannot_release_an_armed_commit(candidate):
    dbs, item_id, _, _, _ = candidate
    with dbs.begin() as db:
        grant = db.execute(select(windows.reservation)).one()
        assert not windows.settle(db, item_id, grant.lease_token, grant.token)
    with dbs() as db:
        assert db.scalar(select(windows.reservation.c.token)) == grant.token
        assert db.scalar(select(windows.commit_intent.c.token)) == grant.token


@pytest.mark.parametrize('suffix', ['', '-2'])
def test_verified_commit_only_settles_on_apply(candidate, suffix):
    dbs, item_id, object_id, run, client = candidate
    headers = client.head_object.return_value.headers
    checksum = headers['opc-multipart-sha256']
    headers['opc-multipart-sha256'] += suffix
    assert recovery.reconcile(dbs, item_id, run, client_factory=lambda: client) == 'OCI_COMMIT_VERIFIED'
    with dbs() as db:
        assert db.scalar(select(windows.reservation.c.id)) == 1
        assert db.get(main.ObjectRecord, object_id).multipart_upload_id == 'exact-upload'
    with pytest.raises(recovery.RecoveryBlocked, match='OPERATOR_FENCE_REQUIRED'):
        recovery.reconcile(dbs, item_id, run, client_factory=lambda: client, apply=True)
    assert recovery.reconcile(dbs, item_id, run, client_factory=lambda: client,
                              apply=True, worker_fenced=True) == 'DELIVERY_RECONCILED'
    with dbs() as db:
        assert db.scalar(select(windows.reservation.c.id)) is None
        assert db.scalar(select(windows.commit_intent.c.token)) is None
        assert db.get(main.TransferQueueItem, item_id).state == 'TRANSFERRED'
        assert db.get(main.ObjectRecord, object_id).delivery_integrity_status == 'OCI_ACCEPTED'
        assert db.get(main.ObjectRecord, object_id).delivery_integrity_checksum == checksum
        assert db.get(main.ObjectRecord, object_id).multipart_upload_marker is None
        assert db.scalar(select(main.MultipartCheckpointPart.object_id)) is None
        assert db.scalar(select(main.Event.kind)) == 'EXPRESS_MULTIPART_COMMIT_RECONCILED'
    with pytest.raises(recovery.RecoveryBlocked, match='NO_EXACT_COMMIT_RESERVATION'):
        recovery.reconcile(dbs, item_id, run, client_factory=lambda: client, apply=True, worker_fenced=True)
    assert [call[0] for call in client.mock_calls] == ['head_object', 'head_object']


@pytest.mark.parametrize('payload', [b'abc', b'abX'])
def test_deep_audit_uses_verified_receipts_after_assisted_delivery(candidate, monkeypatch, payload):
    from app import real_worker as worker

    dbs, item_id, object_id, run, client = candidate
    saved = '{}' if payload == b'abc' else '{"1":{"sha256":"stale"}}'
    with dbs.begin() as db:
        db.get(main.ObjectRecord, object_id).multipart_parts_json = saved
    assert recovery.reconcile(dbs, item_id, run, client_factory=lambda: client) == 'OCI_COMMIT_VERIFIED'
    with dbs() as db:
        assert db.get(main.ObjectRecord, object_id).multipart_parts_json == saved
    assert recovery.reconcile(dbs, item_id, run, client_factory=lambda: client,
                              apply=True, worker_fenced=True) == 'DELIVERY_RECONCILED'
    client.get_object.assert_not_called()
    client.get_object.return_value.data.raw = io.BytesIO(payload)
    monkeypatch.setattr(worker, 'read_oci_runtime_config', lambda: {})
    monkeypatch.setattr(worker.oci.auth.signers, 'InstancePrincipalsSecurityTokenSigner', object)
    monkeypatch.setattr(worker, 'object_storage_client', lambda signer: client)
    monkeypatch.setattr(worker, 'resolve_object_storage_namespace', lambda *a, **kw: ('namespace', None))
    monkeypatch.setattr(worker, 'deep_audit_pause_requested', lambda _: False)
    monkeypatch.setattr(worker, 'worker_pause_requested', lambda: False)
    with dbs() as db:
        obj = db.get(main.ObjectRecord, object_id)
        assert db.scalar(select(main.MultipartCheckpointPart.object_id)) is None
        task = main.Task(wave_id=obj.wave_id, kind='VERIFY_INTEGRITY', state='RUNNING')
        db.add(task)
        db.commit()
        worker.verify_wave(db, task)
        assert obj.state == ('VERIFIED' if payload == b'abc' else 'FAILED')
        assert obj.integrity_error == (None if payload == b'abc' else 'SHA-256 source/destination mismatch')
        client.get_object.assert_called_once()
        assert json.loads(obj.multipart_parts_json) == {
            str(n): dict(etag='part-etag', size=len(part), sha256=worker.sha256_b64(part))
            for n, part in enumerate((b'ab', b'c'), 1)}


def test_checkpoint_etag_change_during_head_keeps_reservation(candidate):
    dbs, item_id, object_id, run, client = candidate

    def replace_tag(*args, **kwargs):
        with dbs.begin() as db:
            db.get(main.MultipartCheckpointPart, (object_id, 2)).etag = 'different-receipt'
        return client.head_object.return_value

    client.head_object.side_effect = replace_tag
    with pytest.raises(recovery.RecoveryBlocked, match='COMMIT_RESERVATION_CHANGED'):
        recovery.reconcile(dbs, item_id, run, client_factory=lambda: client, apply=True, worker_fenced=True)
    with dbs() as db:
        assert db.scalar(select(windows.reservation.c.id)) == 1
        assert db.get(main.TransferQueueItem, item_id).state == 'MULTIPART_RESUME'
        assert db.get(main.MultipartCheckpointPart, (object_id, 2)).etag == 'different-receipt'


@pytest.mark.parametrize('apply', [False, True])
def test_pre_upgrade_intent_cannot_inherit_current_identity(candidate, apply):
    dbs, item_id, object_id, run, client = candidate
    with dbs.begin() as db:
        db.execute(windows.commit_intent.update().values(dispatch_fingerprint=None))
    with pytest.raises(recovery.RecoveryBlocked, match='NO_DISPATCH_IDENTITY'):
        recovery.reconcile(dbs, item_id, run, client_factory=lambda: client, apply=apply, worker_fenced=apply)
    client.head_object.assert_not_called()
    with dbs() as db:
        assert db.get(main.ObjectRecord, object_id).multipart_upload_id == 'exact-upload'
        assert db.scalar(select(windows.reservation.c.token)) == db.execute(select(windows.commit_intent.c.token)).scalar_one()


@pytest.mark.parametrize('change', ['source_key', 'modified', 'source_bucket', 'destination_prefix',
                                     'wave', 'project', 'part_size'])
@pytest.mark.parametrize('when', ['before-head', 'during-head'])
def test_recovery_requires_the_dispatched_identity_even_with_matching_oci_evidence(candidate, change, when):
    dbs, item_id, object_id, run, client = candidate

    def replace_identity(*args, **kwargs):
        with dbs.begin() as db:
            item = db.get(main.TransferQueueItem, item_id)
            obj = db.get(main.ObjectRecord, object_id)
            source = db.get(main.Source, item.source_id)
            if change == 'source_key':
                obj.object_key = 'another-file'
            elif change == 'modified':
                obj.last_modified += timedelta(seconds=1)
            elif change == 'source_bucket':
                source.s3_bucket = 'another-bucket'
            elif change == 'destination_prefix':
                source.destination_prefix = 'another-prefix/'
            elif change == 'wave':
                wave = main.Wave(source=source, name='another-wave', max_bytes=3, restore_days=4,
                                 restore_tier='BULK', status='TRANSFER_DRAINING')
                db.add(wave)
                db.flush()
                item.wave_id = obj.wave_id = wave.id
            elif change == 'project':
                project = main.MigrationProject(name='another-project')
                db.add(project)
                db.flush()
                source.migration_project_id = item.project_id = project.id
            else:
                obj.multipart_part_size += 1
        return client.head_object.return_value

    if when == 'before-head':
        replace_identity()
    else:
        client.head_object.side_effect = replace_identity
    with pytest.raises(recovery.RecoveryBlocked, match='LOCAL_IDENTITY_CHANGED'):
        recovery.reconcile(dbs, item_id, run, client_factory=lambda: client, apply=True, worker_fenced=True)
    assert client.head_object.call_count == int(when == 'during-head')
    with dbs() as db:
        assert db.get(main.TransferQueueItem, item_id).state == 'MULTIPART_RESUME'
        assert not db.get(main.ObjectRecord, object_id).transferred_at
        assert db.scalar(select(windows.reservation.c.token)) == db.execute(select(windows.commit_intent.c.token)).scalar_one()
        assert sorted(db.scalars(select(main.MultipartCheckpointPart.part_number))) == [1, 2]


@pytest.mark.parametrize('conflict', ['reserved-bytes', 'part-request'])
@pytest.mark.parametrize('when', ['before-head', 'during-head', 'before-settlement'])
def test_mixed_part_and_commit_evidence_never_releases(candidate, monkeypatch, conflict, when):
    dbs, item_id, object_id, run, client = candidate

    def contradict(db):
        if conflict == 'reserved-bytes':
            db.execute(update(windows.reservation).values(reserved_bytes=2))
        else:
            token = db.scalar(select(windows.reservation.c.token))
            db.execute(windows.part_requests.insert().values(token=token, part_number=1,
                client_request_id='unresolved', upload_id='exact-upload', size_bytes=2))

    if when == 'before-head':
        with dbs.begin() as db:
            contradict(db)
    elif when == 'during-head':
        def head(*args, **kwargs):
            with dbs.begin() as db:
                contradict(db)
            return client.head_object.return_value
        client.head_object.side_effect = head
    else:
        read = recovery._read

        def change_after_locked_read(db, identity, *, lock):
            result = read(db, identity, lock=lock)
            if lock:
                contradict(db)
            return result
        monkeypatch.setattr(recovery, '_read', change_after_locked_read)

    with pytest.raises(recovery.RecoveryBlocked, match='NO_EXACT_COMMIT_RESERVATION|COMMIT_RESERVATION_CHANGED'):
        recovery.reconcile(dbs, item_id, run, client_factory=lambda: client, apply=True, worker_fenced=True)
    assert client.head_object.call_count == int(when != 'before-head')
    with dbs() as db:
        grant = db.execute(select(windows.reservation)).one()
        assert db.scalar(select(windows.commit_intent.c.token)) == grant.token
        if when != 'before-settlement':  # Local injection rolls back with the attempted delivery.
            if conflict == 'reserved-bytes':
                assert grant.reserved_bytes == 2
            else:
                assert db.scalar(select(windows.part_requests.c.client_request_id)) == 'unresolved'
        assert db.get(main.TransferQueueItem, item_id).state == 'MULTIPART_RESUME'
        assert db.get(main.ObjectRecord, object_id).multipart_upload_id == 'exact-upload'
        assert len(db.scalars(select(main.MultipartCheckpointPart.part_number)).all()) == 2
        assert not db.scalar(select(main.Event.id))


@pytest.mark.parametrize("condition, reason", [
    ('missing', 'OCI_OBJECT_UNCONFIRMED'),
    ('checksum', 'OCI_EVIDENCE_MISMATCH'),
    ('wrong-count', 'OCI_EVIDENCE_MISMATCH'),
    ('noncanonical-count', 'OCI_EVIDENCE_MISMATCH'),
    ('wrong-hash', 'OCI_EVIDENCE_MISMATCH'),
    ('checkpoint-missing', 'LOCAL_PART_EVIDENCE_MISMATCH'),
    ('checkpoint-size', 'LOCAL_PART_EVIDENCE_MISMATCH'),
    ('checkpoint-blank-tag', 'LOCAL_PART_EVIDENCE_MISMATCH'),
    ('checkpoint-noncanonical', 'LOCAL_PART_EVIDENCE_MISMATCH'),
    ('checkpoint-changed', 'LOCAL_PART_EVIDENCE_MISMATCH'),
    ('marker', 'OCI_EVIDENCE_MISMATCH'),
    ('endpoint', 'OCI_ENDPOINT_CHANGED'),
    ('lease', 'QUEUE_ITEM_NOT_PARKED'),
    ('worker', 'WORKER_OR_LANE_CHANGED'),
    ('route', 'LOCAL_IDENTITY_CHANGED'),
    ('delivery', 'LOCAL_IDENTITY_CHANGED'),
])
def test_uncertain_or_changed_state_is_never_released(candidate, condition, reason):
    dbs, item_id, object_id, run, client = candidate
    if condition == 'missing':
        client.head_object.side_effect = oci.exceptions.ServiceError(404, 'ObjectNotFound', {}, 'missing')
    if condition == 'checksum':
        client.head_object.return_value.headers.pop('opc-multipart-sha256')
    if condition in ('wrong-count', 'noncanonical-count'):
        client.head_object.return_value.headers['opc-multipart-sha256'] += (
            '-3' if condition == 'wrong-count' else '-02')
    if condition == 'wrong-hash':
        client.head_object.return_value.headers['opc-multipart-sha256'] = 'A' * 43 + '=-2'
    if condition == 'marker':
        client.head_object.return_value.headers['opc-meta-raijin-express-upload'] = 'another upload'
    if condition == 'endpoint':
        client.base_client.endpoint = 'https://unexpected.test'
    if condition == 'lease':
        with dbs.begin() as db:
            item = db.get(main.TransferQueueItem, item_id)
            item.state, item.lease_token = 'LEASED', 'new-owner'
    invalid_local = condition in ('checkpoint-missing', 'checkpoint-size', 'checkpoint-blank-tag',
                                  'checkpoint-noncanonical')
    if invalid_local:
        with dbs.begin() as db:
            part = db.get(main.MultipartCheckpointPart, (object_id, 2))
            if condition == 'checkpoint-missing':
                db.delete(part)
            elif condition == 'checkpoint-blank-tag':
                part.etag = '\t'
            elif condition == 'checkpoint-noncanonical':
                alphabet = 'ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/'
                encoded = part.checksum_sha256
                part.checksum_sha256 = encoded[:-2] + alphabet[alphabet.index(encoded[-2]) + 1] + '='
                assert base64.b64decode(part.checksum_sha256) == base64.b64decode(encoded)
            else:
                part.size_bytes = 2
    if condition in ('worker', 'route', 'checkpoint-changed', 'delivery'):
        def head(*args, **kwargs):
            with dbs.begin() as db:
                if condition == 'worker':
                    db.execute(update(maintenance.participants).where(
                        maintenance.participants.c.component == 'raiju').values(process_id='replacement'))
                elif condition == 'route':
                    db.get(main.ObjectRecord, object_id).destination_object_key = 'changed-during-probe'
                elif condition == 'delivery':
                    db.get(main.ObjectRecord, object_id).delivery_integrity_status = 'OCI_PREEXISTING'
                else:
                    db.get(main.MultipartCheckpointPart, (object_id, 2)).checksum_sha256 = '%' * 44
            return client.head_object.return_value
        client.head_object.side_effect = head
    with pytest.raises(recovery.RecoveryBlocked, match=reason):
        recovery.reconcile(dbs, item_id, run, client_factory=lambda: client, apply=True, worker_fenced=True)
    if invalid_local:
        client.head_object.assert_not_called()
    with dbs() as db:
        assert db.scalar(select(windows.reservation.c.id)) == 1
        assert db.get(main.ObjectRecord, object_id).multipart_upload_id == 'exact-upload'
        assert db.scalar(select(main.MultipartCheckpointPart.object_id)) == object_id
