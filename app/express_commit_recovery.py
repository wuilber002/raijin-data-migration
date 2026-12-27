"""Operator-assisted reconciliation of one Express commit; never writes to OCI."""
import argparse
import base64
import hashlib
import json
import re
from datetime import timedelta

from sqlalchemy import delete, select

from app import express_window_reservation as windows, maintenance
from app.express_priority import has_delivery_evidence, valid_part_receipt
from app.main import (MultipartCheckpointPart, ObjectRecord, ObjectState, Source, TransferQueueItem,
                      TransferQueueState, Wave, object_destination_key, record_event, utcnow)
from app.restore_slack import timestamp


class RecoveryBlocked(RuntimeError):
    """The exact commit cannot be independently settled."""


def _checkpoint_evidence(db, obj, checksum, *, lock):
    """Keep the exact checked receipts for the second read and later Deep Audit."""
    part_size = obj.multipart_part_size
    if not part_size or part_size < 1 or obj.size_bytes < 1:
        raise RecoveryBlocked('LOCAL_PART_EVIDENCE_MISMATCH')
    count = (obj.size_bytes + part_size - 1) // part_size
    if count > 10_000:  # OCI's multipart limit.
        raise RecoveryBlocked('LOCAL_PART_EVIDENCE_MISMATCH')
    part = MultipartCheckpointPart
    query = (select(part.part_number, part.size_bytes, part.etag, part.checksum_sha256)
             .where(part.object_id == obj.id).order_by(part.part_number).limit(count + 1))
    rows = db.execute(query.with_for_update() if lock else query).all()
    if len(rows) != count:
        raise RecoveryBlocked('LOCAL_PART_EVIDENCE_MISMATCH')
    digest = hashlib.sha256()
    for number, row in enumerate(rows, 1):
        expected_size = min(part_size, obj.size_bytes - (number - 1) * part_size)
        if (row.part_number != number or row.size_bytes != expected_size
                or not valid_part_receipt(row.etag, row.checksum_sha256)):
            raise RecoveryBlocked('LOCAL_PART_EVIDENCE_MISMATCH')
        digest.update(base64.b64decode(row.checksum_sha256, validate=True))
    if base64.b64encode(digest.digest()).decode('ascii') != checksum:
        raise RecoveryBlocked('LOCAL_PART_EVIDENCE_MISMATCH')
    return {str(row.part_number): dict(etag=row.etag, size=row.size_bytes, sha256=row.checksum_sha256)
            for row in rows}


def _fence(db, execution_id, *, lock):
    query = select(maintenance.control).where(maintenance.control.c.id == 1)
    if lock:
        query = query.with_for_update()
    control = db.execute(query).mappings().one_or_none()
    if not control or not control['active'] or control['state'] != 'QUIESCENT' or (
            control['execution_id'] != execution_id):
        raise RecoveryBlocked('MAINTENANCE_NOT_QUIESCENT')
    participants = list(db.execute(select(maintenance.participants)
        .where(maintenance.participants.c.component.in_(maintenance.COMPONENTS))).mappings())
    if {p['component'] for p in participants} != set(maintenance.COMPONENTS) or any(
            p['state'] != 'HELD' or p['protocol'] != maintenance.PROTOCOL_VERSION
            or p['generation'] != control['generation']
            or not timedelta(0) <= utcnow() - timestamp(p['last_seen_at']) <= timedelta(seconds=30)
            for p in participants):
        raise RecoveryBlocked('WORKER_FENCE_UNVERIFIED')
    if db.scalar(select(maintenance.operations.c.id).limit(1)) is not None:
        raise RecoveryBlocked('OPERATION_STILL_ACTIVE')
    workers = tuple(sorted((p['component'], p['process_id']) for p in participants))
    return control['generation'], workers


def _read(db, item_id, *, lock):
    def query(statement):
        return statement.with_for_update() if lock else statement

    grant = db.execute(query(select(windows.reservation)
        .where(windows.reservation.c.id == 1, windows.reservation.c.item_id == item_id,
               windows.commit_only()))).mappings().one_or_none()
    if not grant:
        raise RecoveryBlocked('NO_EXACT_COMMIT_RESERVATION')
    intent = db.execute(query(select(windows.commit_intent).where(
        windows.commit_intent.c.token == grant['token']))).mappings().one_or_none()
    if not intent:
        raise RecoveryBlocked('NO_DURABLE_COMMIT_EVIDENCE')
    if not intent['dispatch_fingerprint']:
        raise RecoveryBlocked('NO_DISPATCH_IDENTITY')
    item = db.scalar(query(select(TransferQueueItem).where(TransferQueueItem.id == item_id)))
    if not item or item.state not in (TransferQueueState.MULTIPART_RESUME, TransferQueueState.RETRY_WAIT) or (
            item.lease_token or item.lease_owner or item.lease_expires_at or item.transferred_at):
        raise RecoveryBlocked('QUEUE_ITEM_NOT_PARKED')
    obj = db.scalar(query(select(ObjectRecord).where(ObjectRecord.id == item.object_id)))
    source = db.scalar(query(select(Source).join(Wave, Wave.source_id == Source.id).where(
        Source.id == item.source_id, Wave.id == item.wave_id, Source.migration_project_id == item.project_id)))
    if (not obj or not source or source.archived_at or obj.source_id != source.id or item.wave_id != obj.wave_id
            or item.size_bytes != obj.size_bytes or not obj.is_current_revision
            or has_delivery_evidence(obj)
            or obj.state not in (ObjectState.RESTORED, ObjectState.TRANSFERRING)
            or obj.id != intent['object_id'] or obj.multipart_upload_id != intent['upload_id']
            or obj.multipart_upload_marker != intent['upload_marker'] or source.destination_bucket != intent['bucket']
            or object_destination_key(obj) != intent['object_key'] or obj.size_bytes != intent['size_bytes']
            or obj.etag != intent['source_etag'] or obj.version_id != intent['source_version']
            or windows.dispatch_fingerprint(item, obj, source) != intent['dispatch_fingerprint']):
        raise RecoveryBlocked('LOCAL_IDENTITY_CHANGED')
    wave = db.get(Wave, item.wave_id)
    if wave.planner_mode == 'P0_IMPORT':
        # Reconciliation proves a past commit, not permission for another write.
        from app import express_import as p
        member = db.scalar(query(select(p.members.c.identity).where(
            p.members.c.run_id == wave.pipeline_run_id, p.members.c.object_id == obj.id)))
        if member != p.identity(source, obj):
            raise RecoveryBlocked('LOCAL_IDENTITY_CHANGED')
    elif obj.storage_class != 'STANDARD':
        raise RecoveryBlocked('LOCAL_IDENTITY_CHANGED')
    evidence = _checkpoint_evidence(db, obj, intent['checksum'], lock=lock)
    return (dict(grant), dict(intent), evidence), item, obj


def _verify(client, intent, part_count):
    import oci

    if intent['endpoint'] != client.base_client.endpoint:
        raise RecoveryBlocked('OCI_ENDPOINT_CHANGED')
    try:
        response = client.head_object(intent['namespace'], intent['bucket'], intent['object_key'],
                                      retry_strategy=oci.retry.NoneRetryStrategy())
    except oci.exceptions.ServiceError as error:
        raise RecoveryBlocked('OCI_OBJECT_UNCONFIRMED' if error.status == 404 else 'OCI_READ_FAILED') from error
    except (oci.exceptions.RequestException, TimeoutError, OSError) as error:
        raise RecoveryBlocked('OCI_READ_FAILED') from error
    headers = {key.lower(): value for key, value in response.headers.items()}
    if (response.status != 200 or not headers.get('etag')
            or headers.get('opc-meta-raijin-express-upload') != intent['upload_marker']
            or headers.get('opc-meta-raijin-object-id') != str(intent['object_id'])
            or headers.get('opc-meta-raijin-source-etag') != intent['source_etag']
            or headers.get('content-length') != str(intent['size_bytes'])
            or headers.get('opc-multipart-sha256') not in (
                intent['checksum'], f"{intent['checksum']}-{part_count}")):
        raise RecoveryBlocked('OCI_EVIDENCE_MISMATCH')


def reconcile(sessions, item_id, execution_id, *, client_factory, apply=False, worker_fenced=False):
    """Verify outside DB locks; publish delivery and release the hold atomically."""
    if apply and worker_fenced is not True:
        raise RecoveryBlocked('OPERATOR_FENCE_REQUIRED')
    with sessions() as db:
        fence = _fence(db, execution_id, lock=False)
        snapshot, _, _ = _read(db, item_id, lock=False)
    grant, intent, evidence = snapshot
    _verify(client_factory(), intent, len(evidence))
    with sessions.begin() as db:
        if _fence(db, execution_id, lock=apply) != fence or (apply and not windows._lock_lane(db)):
            raise RecoveryBlocked('WORKER_OR_LANE_CHANGED')
        current, item, obj = _read(db, item_id, lock=apply)
        if current != snapshot:
            raise RecoveryBlocked('COMMIT_RESERVATION_CHANGED')
        if not apply:
            return 'OCI_COMMIT_VERIFIED'
        now = utcnow()
        obj.state, obj.transferred_at = ObjectState.TRANSFERRED, now
        obj.delivery_integrity_algorithm = 'SHA256_MULTIPART'
        obj.delivery_integrity_checksum = intent['checksum']
        obj.delivery_integrity_status, obj.delivery_integrity_verified_at = 'OCI_ACCEPTED', now
        obj.source_checksum, obj.destination_checksum = None, None
        obj.checksum_algorithm, obj.integrity_verified_at, obj.integrity_error = 'SHA256_MULTIPART_PARTS', None, None
        obj.transfer_progress_bytes, obj.transfer_progress_at, obj.transfer_rate_mbps = obj.size_bytes, now, 0
        obj.multipart_upload_id = obj.multipart_upload_marker = None
        obj.multipart_updated_at = now
        # Publish the same audit record as normal delivery before retiring
        # the checkpoints. Never rely on the pre-commit JSON cache.
        obj.multipart_parts_json = json.dumps(evidence, separators=(',', ':'))
        db.execute(delete(MultipartCheckpointPart).where(MultipartCheckpointPart.object_id == obj.id))
        item.state, item.transferred_at, item.retry_at = TransferQueueState.TRANSFERRED, now, None
        item.decision_reason = 'OCI multipart commit independently verified by operator'
        try:
            windows.retire_commit(db, item.id, grant['lease_token'], grant['token'], intent)
        except windows.WindowUnavailable as error:
            raise RecoveryBlocked('COMMIT_RESERVATION_CHANGED') from error
        record_event(db, 'EXPRESS_MULTIPART_COMMIT_RECONCILED',
                     f'Queue item {item.id}: OCI commit verified without retransmission',
                     source_id=item.source_id, wave_id=item.wave_id)
        return 'DELIVERY_RECONCILED'


def main():
    import oci
    from app.main import SessionLocal
    from app.real_worker import object_storage_client

    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument('--item-id', type=int, required=True)
    cli.add_argument('--maintenance-id', required=True)
    cli.add_argument('--apply', action='store_true', help='Record delivery and release the exact reservation.')
    cli.add_argument('--confirm-worker-fenced', action='store_true',
                     help='Attest that the original worker has stopped or cannot issue more work.')
    args = cli.parse_args()
    if args.item_id <= 0 or not re.fullmatch(r'[0-9a-f]{32}', args.maintenance_id) or (
            args.apply and not args.confirm_worker_fenced):
        cli.error('Invalid item or maintenance ID, or missing worker fence confirmation.')
    try:
        result = reconcile(SessionLocal, args.item_id, args.maintenance_id,
            apply=args.apply, worker_fenced=args.confirm_worker_fenced,
            client_factory=lambda: object_storage_client(
                oci.auth.signers.InstancePrincipalsSecurityTokenSigner(), timeout=(5, 20)))
    except RecoveryBlocked as error:
        print(json.dumps({'result': str(error), 'applied': False}))
        return 1
    print(json.dumps({'result': result, 'item_id': args.item_id, 'applied': args.apply}))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
