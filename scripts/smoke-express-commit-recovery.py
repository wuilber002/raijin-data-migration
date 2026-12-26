#!/usr/bin/env python3
"""Verify real OCI evidence and assisted settlement in a disposable database."""
import base64
import hashlib
import json
import os
import sys
from datetime import timedelta
from uuid import uuid4

# Override before importing any application modules. No live DB option.
os.environ["DATABASE_URL"] = "sqlite+pysqlite:///:memory:"
os.environ["POSTGRES_PASSWORD_FILE"] = "/dev/null"

import oci
from oci.object_storage import models
from sqlalchemy import BigInteger, select
from sqlalchemy.ext.compiler import compiles

from app import express_commit_recovery as recovery, express_window_reservation as windows
from app import main, maintenance

BUCKET, REGION = "bkp-raijin", "sa-vinhedo-1"
MIB = 1024**2


@compiles(BigInteger, "sqlite")
def sqlite_bigint(*_, **_kwargs):
    return "INTEGER"


def check(condition, message):
    if not condition:
        raise RuntimeError(message)


def log(**data):
    print(json.dumps(data), flush=True)


def b64(data):
    return base64.b64encode(data).decode("ascii")


def exercise(client):
    namespace = client.get_namespace().data
    config = client.get_bucket(namespace, BUCKET).data
    retention = client.list_retention_rules(namespace, BUCKET)
    check(config.storage_tier == "Standard" and config.versioning == "Disabled"
          and config.public_access_type == "NoPublicAccess" and not any((
              config.object_lifecycle_policy_etag, config.replication_enabled, config.object_events_enabled,
              config.is_read_only, retention.data.items, retention.headers.get("opc-next-page"))),
          "Bucket settings no longer permit an isolated test; nothing written")
    run = uuid4().hex
    key = f"raijin-tests/p0-multipart/{run}/reconciled-commit.bin"
    check(not client.list_objects(namespace, BUCKET, prefix=key, limit=1).data.objects,
          "Unexpected object at the test key")
    engine = main.engine
    check(engine.url.drivername == "sqlite+pysqlite" and engine.url.database == ":memory:", "Unexpected database")
    main.Base.metadata.create_all(engine)
    windows.metadata.create_all(engine)
    sessions = main.SessionLocal
    log(stage="preflight", database="sqlite-memory", key=key)
    sizes = (11 * MIB, MIB)
    size = sum(sizes)
    etag = f"synthetic-{run}"
    with sessions.begin() as db:
        source = main.Source(name=run, s3_bucket="synthetic", aws_region="us-east-1", destination_bucket=BUCKET)
        wave = main.Wave(source=source, name=run, max_bytes=size, restore_days=1,
                         restore_tier="BULK", status="TRANSFER_DRAINING")
        db.add(wave)
        db.flush()
        obj = main.ObjectRecord(source_id=source.id, wave_id=wave.id, object_key=key,
            size_bytes=size, state="RESTORED", storage_class="STANDARD", etag=etag,
            multipart_upload_marker=run, multipart_part_size=sizes[0])
        db.add(obj)
        db.flush()
        item = main.TransferQueueItem(source_id=source.id, wave_id=wave.id, object_id=obj.id,
            size_bytes=size, state="MULTIPART_RESUME")
        db.add_all([item, main.RuntimeLaneControlState(id=1)])
        db.flush()
        item_id, object_id = item.id, obj.id
    provenance = {"opc-meta-raijin-express-upload": run,
                  "opc-meta-raijin-object-id": str(object_id), "opc-meta-raijin-source-etag": etag}

    upload_id = None
    commit_attempted = acknowledged = False
    try:
        upload_id = client.create_multipart_upload(namespace, BUCKET,
            models.CreateMultipartUploadDetails(object=key, metadata=provenance),
            opc_checksum_algorithm="SHA256").data.upload_id
        log(stage="upload_opened", key=key, upload_id=upload_id)
        digests, parts = [], []
        for idx, part_size in enumerate(sizes, 1):
            data = os.urandom(part_size)
            digest = hashlib.sha256(data).digest()
            result = client.upload_part(namespace, BUCKET, key, upload_id, idx, data,
                content_length=part_size, opc_checksum_algorithm="SHA256", opc_content_sha256=b64(digest))
            part_etag = result.headers["etag"]
            digests.append(digest)
            parts.append(models.CommitMultipartUploadPartDetails(part_num=idx, etag=part_etag))
            with sessions.begin() as db:
                db.add(main.MultipartCheckpointPart(object_id=object_id, part_number=idx,
                    size_bytes=part_size, etag=part_etag, checksum_sha256=b64(digest)))
        checksum = b64(hashlib.sha256(b"".join(digests)).digest())
        # Seed the same durable evidence as an interrupted worker, before the
        # remote commit. The local integration suite covers its creation.
        with sessions.begin() as db:
            obj = db.get(main.ObjectRecord, object_id)
            obj.multipart_upload_id = upload_id
            item = db.get(main.TransferQueueItem, item_id)
            source = db.get(main.Source, item.source_id)
            db.execute(windows.reservation.insert().values(id=1, token=run, item_id=item_id,
                lease_token=run, part_count=0, reserved_bytes=0, valid_until=main.utcnow() - timedelta(seconds=1)))
            db.execute(windows.commit_intent.insert().values(token=run, object_id=object_id,
                upload_id=upload_id, upload_marker=run, endpoint=client.base_client.endpoint,
                namespace=namespace, bucket=BUCKET, object_key=key, size_bytes=size, source_etag=etag,
                checksum=checksum, dispatch_fingerprint=windows.dispatch_fingerprint(item, obj, source)))
        log(stage="commit_once", key=key)
        commit_attempted = True
        client.commit_multipart_upload(namespace, BUCKET, key, upload_id,
            models.CommitMultipartUploadDetails(parts_to_commit=parts), if_none_match="*")
        acknowledged = True
        log(stage="commit_receipt_discarded")

        entry = maintenance.enter(engine, actor="smoke", reason="Isolated Express recovery")
        for component in maintenance.COMPONENTS:
            check(maintenance.admit(engine, component, worker=True) is None, "Test worker not held")
        check(maintenance.status(engine, inspect_work=False)["quiescent"], "Test barrier failed")

        def reconcile(apply=False):
            return recovery.reconcile(sessions, item_id, entry["execution_id"], client_factory=lambda: client,
                                      apply=apply, worker_fenced=apply)

        check(reconcile() == "OCI_COMMIT_VERIFIED", "Read-only verification failed")
        with sessions() as db:
            check(db.scalar(select(windows.reservation.c.id)) == 1
                  and db.get(main.TransferQueueItem, item_id).state == "MULTIPART_RESUME"
                  and db.get(main.ObjectRecord, object_id).transferred_at is None,
                  "Read-only verification changed state")
        log(stage="verify", unchanged=True)
        check(reconcile(apply=True) == "DELIVERY_RECONCILED", "Delivery not recorded")
        try:
            reconcile(apply=True)
        except recovery.RecoveryBlocked as error:
            check(str(error) == "NO_EXACT_COMMIT_RESERVATION", "Unexpected replay outcome")
        else:
            raise RuntimeError("Replay applied twice")
        with sessions() as db:
            events = db.scalars(select(main.Event.id).where(
                main.Event.kind == "EXPRESS_MULTIPART_COMMIT_RECONCILED")).all()
            check(len(events) == 1 and db.scalar(select(windows.reservation.c.id)) is None
                  and db.get(main.TransferQueueItem, item_id).state == "TRANSFERRED"
                  and db.get(main.ObjectRecord, object_id).delivery_integrity_status == "OCI_ACCEPTED",
                  "Missing delivery or duplicate transfer")
        log(stage="applied", receipts=1, uploads=2, commits=1, replay_blocked=True)
    finally:
        if acknowledged:
            head = client.head_object(namespace, BUCKET, key)
            headers = head.headers
            check(head.status == 200 and all(headers.get(k) == v for k, v in provenance.items())
                  and headers.get("content-length") == str(size) and headers.get("etag"),
                  "Test object identity could not be proved; no deletion attempted")
            client.delete_object(namespace, BUCKET, key, if_match=headers["etag"])
            log(stage="cleanup", deleted=True, key=key)
        elif upload_id and not commit_attempted:
            client.abort_multipart_upload(namespace, BUCKET, key, upload_id)
            log(stage="cleanup", upload_aborted=True, key=key)


if __name__ == "__main__":
    if sys.argv[1:] != ["--confirm-isolated-probe"]:
        sys.exit("Pass --confirm-isolated-probe to write one synthetic object.")
    signer = oci.auth.signers.InstancePrincipalsSecurityTokenSigner()
    exercise(oci.object_storage.ObjectStorageClient(
        {"region": REGION}, signer=signer, timeout=(5, 25), retry_strategy=oci.retry.NoneRetryStrategy()))
