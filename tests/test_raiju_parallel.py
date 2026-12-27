"""Exercise the production coordinator with real threads and durable ORM checkpoints."""
import base64
import hashlib
import io
import threading
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from sqlalchemy.orm import sessionmaker

from app import raiju_multipart as mp
from test_restored_transfer_priority import main, queued, session, worker


@pytest.fixture
def tiny_parts(monkeypatch):
    """Exercise the same four-byte boundary in both the worker and part planner."""
    monkeypatch.setattr(worker, "DIRECT_SHA_LIMIT", 4)
    monkeypatch.setattr(mp, "DIRECT_SHA_LIMIT", 4)


def capacity(_):
    return SimpleNamespace(memory_available_bytes=8 << 30, memory_total_bytes=12 << 30,
                           effective_cap=16, factor=1)


@pytest.mark.parametrize("failure", [None, "commit_response_lost", "commit_not_applied", "upload_response_lost",
                                     "receipt_write_lost", "receipt_ack_lost", "intent_changed"])
def test_worker_holds_durable_grant_through_parts_and_final_receipt(session, monkeypatch, failure, tiny_parts):
    from datetime import timedelta
    from app import express_window_reservation as windows
    source, _, obj, item = queued(session, "durable-window")
    payload = b"abcdefghi"
    obj.size_bytes, obj.etag = len(payload), "source"
    item.size_bytes = obj.size_bytes
    source.destination_bucket = "dst"
    now = main.utcnow()
    item.state, item.lease_token, item.lease_expires_at = "LEASED", "lease", now + timedelta(minutes=2)
    session.add(main.RuntimeLaneControlState(id=1))
    session.commit()
    windows.metadata.create_all(session.bind)
    sessions = sessionmaker(bind=session.bind)
    monkeypatch.setattr(worker, "SessionLocal", sessions)
    monkeypatch.setattr(worker, "_raiju_host_capacity", capacity)
    monkeypatch.setattr(worker, "read_oci_runtime_config", lambda: {})
    monkeypatch.setattr(worker, "worker_pause_requested", lambda: False)
    monkeypatch.setattr(worker, "_transfer_timing_settings", SimpleNamespace(enabled=True))
    monkeypatch.setattr(worker.oci.auth.signers, "InstancePrincipalsSecurityTokenSigner", object)
    s3, dest = Mock(), Mock()
    dest.base_client.endpoint = "https://oci.test"
    monkeypatch.setattr(worker, "object_storage_client", lambda *args, **kwargs: dest)
    s3.head_object.return_value = {"ETag": '"source"', "ContentLength": len(payload)}
    dest.create_multipart_upload.return_value.data.upload_id = "existing"
    at_risk = threading.Event()
    tokens, remote, committed, timings = [], {}, [], []
    from app import transfer_timing
    monkeypatch.setattr(transfer_timing, "emit_multipart_commit_timing",
                        lambda *args, **spans: timings.append((args, spans)))

    def observe(_):
        from express_test_window import set_slack
        stamp = main.utcnow()
        return (set_slack(dict(schema=3, mode="OBSERVE", reason="OBSERVED", observed_at=stamp,
                     valid_until=stamp + timedelta(seconds=30), healthy_samples=2,
                     conservative_mbps=8), 8),
                0, "AT_RISK" if at_risk.is_set() else None)

    class ObservedWindow(windows.DurableWindow):
        def _settle(self, grant):
            with sessions() as db:
                record = db.execute(windows.reservation.select()).one()
                assert record.token == grant.token
                current = db.get(main.ObjectRecord, obj.id)
                assert record.part_count and current.transfer_progress_bytes > 0
                tokens.append(record.part_count)
            super()._settle(grant)

    gate = ObservedWindow(sessions, item.id, "lease", observe=observe,
                          clock=main.utcnow, checkpoint_guard_seconds=5)

    def read(**args):
        lo, hi = map(int, args["Range"][6:].split("-"))
        return dict(s3.head_object.return_value, ContentRange=f"bytes {lo}-{hi}/{len(payload)}",
                    ContentLength=hi - lo + 1, Body=io.BytesIO(payload[lo:hi + 1]))

    def upload(_ns, _bucket, _key, _upload, number, body, **options):
        assert isinstance(options['retry_strategy'], worker.oci.retry.NoneRetryStrategy)
        assert options['opc_client_request_id'].startswith('raijin-')
        if session.bind.dialect.name == 'postgresql':
            with sessions() as db:
                request = db.execute(main.select(windows.part_requests).where(
                    windows.part_requests.c.part_number == number)).one()
                assert request.client_request_id == options['opc_client_request_id']
                assert request.size_bytes == len(body)
        if not remote:
            at_risk.set()
        remote[number] = body
        if failure == "upload_response_lost" and number == 1:
            raise TimeoutError("upload response lost")
        return SimpleNamespace(headers={"etag": str(number)})

    s3.get_object.side_effect = read
    dest.upload_part.side_effect = upload
    dest.list_multipart_upload_parts.side_effect = lambda *args, **kwargs: SimpleNamespace(
        headers={}, data=[{"partNumber": n, "size": len(body), "etag": str(n)} for n, body in remote.items()])

    def copy():
        return worker.transfer_object(s3, "ns", "src", "dst", obj.id, 0, False, 4, express_window=gate)

    if failure == "upload_response_lost":
        with pytest.raises(TimeoutError, match="upload response lost"):
            copy()
        with sessions() as db:
            assert set(db.scalars(main.select(main.MultipartCheckpointPart.part_number))) == {2, 3}
            assert db.execute(windows.reservation.select()).one().part_count == 3
        before = (len(s3.mock_calls), len(dest.mock_calls))
        with pytest.raises(worker.ExpressMultipartWindowClosed, match="WINDOW_ALREADY_RESERVED"):
            copy()
        assert (len(s3.mock_calls), len(dest.mock_calls)) == before
        dest.commit_multipart_upload.assert_not_called()
        return

    with pytest.raises(worker.ExpressMultipartWindowClosed, match="AT_RISK"):
        copy()
    assert tokens == [3] and sorted(remote) == [1, 2, 3]
    with sessions() as db:
        assert db.scalar(main.select(windows.part_requests.c.token)) is None
    dest.commit_multipart_upload.assert_not_called()
    assert not timings
    at_risk.clear()
    # Advance only the worker timing clock. Local guard work must never
    # inflate the SDK call or the response-to-receipt tail.
    clock = [100.0]
    monkeypatch.setattr(worker, 'time', SimpleNamespace(monotonic=lambda: clock[0]))
    original_check = gate.before_commit_call
    def check(*args):
        original_check(*args)
        clock[0] += 2
    monkeypatch.setattr(gate, 'before_commit_call', check)
    def accepted(*args, **kwargs):
        clock[0] += 3
    dest.commit_multipart_upload.side_effect = accepted
    if failure == "receipt_ack_lost":
        from sqlalchemy import event

        def mark_delivery(db):
            if any(isinstance(row, main.ObjectRecord) and row.state == "TRANSFERRED" for row in db.dirty):
                db.info["delivery"] = True

        def lose_ack(db):
            if db.info.pop("delivery", False):
                raise TimeoutError("delivery acknowledgment lost")

        event.listen(sessions, "before_commit", mark_delivery)
        event.listen(sessions, "after_commit", lose_ack)
        with pytest.raises(worker.ExpressReceiptUnconfirmed) as raised:
            copy()
        assert [args[-1] for args, _ in timings] == ['unconfirmed']
        assert timings[0][1]['provider_seconds'] == 3
        assert isinstance(raised.value.__cause__, TimeoutError)
        with sessions.begin() as db:
            current = db.get(main.ObjectRecord, obj.id)
            assert raised.value.matches(current)
            with db.no_autoflush:
                current.delivery_integrity_checksum = "different"
                assert not raised.value.matches(current)
                db.refresh(current)
                current.transferred_at += timedelta(seconds=1)
                assert not raised.value.matches(current)
                db.refresh(current)
            assert current.state == "TRANSFERRED" and current.delivery_integrity_status == "OCI_ACCEPTED"
            assert not current.multipart_upload_id and not current.multipart_upload_marker
            assert db.execute(windows.reservation.select()).first() is None
            assert db.execute(windows.commit_intent.select()).first() is None
            assert db.scalar(main.select(main.MultipartCheckpointPart.object_id)) is None
            monkeypatch.setattr(worker, "utcnow", lambda: now + timedelta(minutes=10))
            assert worker.reconcile_completed_continuous_item_leases(db, db.get(main.Source, source.id)) == 1
            assert db.get(main.TransferQueueItem, item.id).state == "TRANSFERRED"
        dest.commit_multipart_upload.assert_called_once()
        assert dest.upload_part.call_count == 3
        return
    if failure == "intent_changed":
        def replace_intent(*args, **kwargs):
            with sessions.begin() as db:
                db.execute(windows.commit_intent.update().values(upload_id="other"))

        dest.commit_multipart_upload.side_effect = replace_intent
        with pytest.raises(worker.ExpressMultipartWindowClosed, match="COMMIT_IDENTITY_CHANGED"):
            copy()
        assert [args[-1] for args, _ in timings] == ['unconfirmed']
        assert timings[0][1]['provider_seconds'] == 0
        with sessions() as db:
            assert db.get(main.ObjectRecord, obj.id).multipart_upload_id == "existing"
            assert db.execute(windows.reservation.select()).one().part_count == 0
            assert db.execute(windows.commit_intent.select()).one().upload_id == "other"
            assert set(db.scalars(main.select(main.MultipartCheckpointPart.part_number))) == {1, 2, 3}
        dest.commit_multipart_upload.assert_called_once()
        return
    if failure in {"commit_response_lost", "commit_not_applied", "receipt_write_lost"}:
        from sqlalchemy import select
        from app import express_commit_recovery as recovery, maintenance

        def commit(namespace, bucket, key, upload_id, details, **kwargs):
            committed.append(upload_id)
            if failure != "commit_not_applied":
                # Independent destination model: compute the receipt from the
                # bytes actually accepted, never from the database intent.
                parts = details.parts_to_commit
                bodies = [remote[part.part_num] for part in parts]
                assert [part.etag for part in parts] == [str(part.part_num) for part in parts]
                assert b"".join(bodies) == payload
                digest = hashlib.sha256(b"".join(hashlib.sha256(body).digest() for body in bodies))
                metadata = dest.create_multipart_upload.call_args.args[2].metadata
                dest.head_object.return_value = SimpleNamespace(status=200, headers={
                    **metadata, "ETag": "committed", "Content-Length": str(len(payload)),
                    "opc-multipart-sha256": base64.b64encode(digest.digest()).decode() + f"-{len(parts)}",
                })
                remote.clear()
            else:
                dest.head_object.side_effect = worker.oci.exceptions.ServiceError(404, "ObjectNotFound", {}, "missing")
            if failure != "receipt_write_lost":
                raise TimeoutError("commit response lost")
            return SimpleNamespace()
        dest.commit_multipart_upload.side_effect = commit
        if failure == "receipt_write_lost":
            from sqlalchemy import event

            def fail_delivery_commit(db):
                if any(isinstance(row, main.ObjectRecord) and row.state == "TRANSFERRED" for row in db.dirty):
                    raise TimeoutError("receipt write lost")

            event.listen(sessions, "before_commit", fail_delivery_commit)
        expected = worker.ExpressReceiptUnconfirmed if failure == "receipt_write_lost" else TimeoutError
        with pytest.raises(expected) as error:
            copy()
        if failure == "receipt_write_lost":
            assert isinstance(error.value.__cause__, TimeoutError)
        assert committed == ["existing"]
        with sessions() as db:
            assert db.get(main.ObjectRecord, obj.id).state != "TRANSFERRED"
            assert db.get(main.ObjectRecord, obj.id).multipart_upload_id == "existing"
            assert db.execute(windows.reservation.select()).one().part_count == 0
            intent = db.execute(windows.commit_intent.select()).one()
            assert intent.upload_id == "existing" and intent.endpoint == dest.base_client.endpoint
            metadata = dest.create_multipart_upload.call_args.args[2].metadata
            assert metadata["opc-meta-raijin-express-upload"] == intent.upload_marker
        before = (len(s3.mock_calls), len(dest.mock_calls))
        with pytest.raises(worker.ExpressMultipartWindowClosed, match="WINDOW_ALREADY_RESERVED"):
            copy()
        with pytest.raises(worker.ExpressMultipartWindowClosed, match="WINDOW_ALREADY_RESERVED"):
            worker.transfer_object(s3, "ns", "src", "dst", obj.id, 0, False, 4)
        assert (len(s3.mock_calls), len(dest.mock_calls)) == before
        assert [args[-1] for args, _ in timings] == ["unconfirmed"]
        args, spans = timings[0]
        if failure == "receipt_write_lost":
            assert 0 <= spans["provider_seconds"] <= args[1]
        else:
            assert spans["provider_seconds"] is None and spans["before_call_seconds"] == 2

        # Park the expired lease via the worker's normal recovery path, then
        # enter a new maintenance generation using the real barrier.
        with sessions.begin() as db:
            queued_item = db.get(main.TransferQueueItem, item.id)
            queued_item.lease_expires_at = main.utcnow() - timedelta(seconds=1)
            db.flush()
            source = db.get(main.Source, queued_item.source_id)
            assert worker.recover_expired_continuous_item_leases(db, source) == 1
            assert queued_item.state == "MULTIPART_RESUME"
        maintenance_run = maintenance.enter(session.bind, actor="test", reason="Isolated commit recovery")
        for component in maintenance.COMPONENTS:
            assert maintenance.admit(session.bind, component, worker=True) is None
        assert maintenance.status(session.bind, inspect_work=False)["quiescent"]
        run = maintenance_run["execution_id"]

        def recover(*, apply=False):
            return recovery.reconcile(sessions, item.id, run, client_factory=lambda: dest,
                                      apply=apply, worker_fenced=apply)

        def local_evidence():
            with sessions() as db:
                current = db.get(main.ObjectRecord, obj.id)
                return (current.state, current.multipart_upload_id, current.delivery_integrity_status,
                        db.get(main.TransferQueueItem, item.id).state,
                        db.execute(select(windows.reservation)).all(),
                        db.execute(select(windows.commit_intent)).all(),
                        db.execute(select(main.MultipartCheckpointPart.part_number)).all())

        evidence = local_evidence()
        if failure == "commit_not_applied":
            with pytest.raises(recovery.RecoveryBlocked, match="OCI_OBJECT_UNCONFIRMED"):
                recover(apply=True)
            assert local_evidence() == evidence
            assert sorted(remote) == [1, 2, 3]
        else:
            assert recover() == "OCI_COMMIT_VERIFIED"
            assert local_evidence() == evidence
            headers = dest.head_object.return_value.headers
            correct = headers["opc-multipart-sha256"]
            headers["opc-multipart-sha256"] = correct.rsplit("-", 1)[0] + "-2"
            with pytest.raises(recovery.RecoveryBlocked, match="OCI_EVIDENCE_MISMATCH"):
                recover(apply=True)
            assert local_evidence() == evidence
            headers["opc-multipart-sha256"] = correct
            assert recover(apply=True) == "DELIVERY_RECONCILED"
            assert local_evidence() == ("TRANSFERRED", None, "OCI_ACCEPTED", "TRANSFERRED", [], [], [])
            with pytest.raises(recovery.RecoveryBlocked, match="NO_EXACT_COMMIT_RESERVATION"):
                recover(apply=True)
            with sessions() as db:
                assert len(db.scalars(select(main.Event.id).where(
                    main.Event.kind == "EXPRESS_MULTIPART_COMMIT_RECONCILED")).all()) == 1

        assert len(s3.mock_calls) == before[0]
        dest.create_multipart_upload.assert_called_once()
        dest.commit_multipart_upload.assert_called_once()
        assert dest.upload_part.call_count == 3
        dest.get_object.assert_not_called()
        dest.abort_multipart_upload.assert_not_called()
        dest.delete_object.assert_not_called()
        return
    assert copy() is not None
    assert tokens == [3]  # The commit grant was retired with the receipt.
    assert dest.upload_part.call_count == 3
    dest.commit_multipart_upload.assert_called_once()
    assert [args[-1] for args, _ in timings] == ["recorded"]
    args, spans = timings[0]
    assert spans["provider_seconds"] == 3
    assert spans["before_call_seconds"] == 2 and args[1] == 5
    assert spans["express"] is True
    with sessions() as db:
        assert db.execute(windows.reservation.select()).first() is None
        assert db.execute(windows.commit_intent.select()).first() is None


@pytest.mark.parametrize("remote_change", ["none", "uncheckpointed", "missing", "source_changed", "hold_commit", "drain_batch"])
def test_express_window_pause_and_resume_with_real_copy_path(session, monkeypatch, remote_change, tiny_parts):
    _, _, obj, item = queued(session, "express-window")
    payload = b"abcdefghijklmnopq"
    obj.size_bytes, obj.etag = len(payload), "source"
    item.state, item.attempts, item.lease_token = "LEASED", 2, "old"
    session.commit()
    monkeypatch.setattr(worker, "SessionLocal", sessionmaker(bind=session.bind))
    monkeypatch.setattr(worker, "_raiju_host_capacity", capacity)
    monkeypatch.setattr(worker, "read_oci_runtime_config", lambda: {})
    monkeypatch.setattr(worker, "worker_pause_requested", lambda: False)
    monkeypatch.setattr(worker.oci.auth.signers, "InstancePrincipalsSecurityTokenSigner", object)
    dest, s3 = Mock(), Mock()
    monkeypatch.setattr(worker, "object_storage_client", lambda *a, **kw: dest)
    dest.create_multipart_upload.side_effect = [
        SimpleNamespace(data=SimpleNamespace(upload_id=upload_id)) for upload_id in ("first", "second")
    ]
    s3.head_object.return_value = {"ETag": '"source"', "ContentLength": len(payload)}
    remote, sent, at_risk = {}, [], threading.Event()
    dest.list_multipart_upload_parts.side_effect = lambda *a, **kw: SimpleNamespace(
        headers={}, data=[{"partNumber": number, "size": size, "etag": tag}
                          for number, (size, tag) in remote.items()]
    )

    def get(**args):
        assert args["IfMatch"] == '"source"'
        lo, hi = map(int, args["Range"][6:].split("-"))
        return dict(s3.head_object.return_value, ContentRange=f"bytes {lo}-{hi}/{len(payload)}",
                    ContentLength=hi - lo + 1, Body=io.BytesIO(payload[lo:hi + 1]))

    def upload(_ns, _bucket, _key, upload_id, number, body, **options):
        assert options["opc_content_sha256"] == base64.b64encode(hashlib.sha256(body).digest()).decode()
        sent.append((upload_id, number))
        remote[number] = (len(body), str(len(sent)))
        if upload_id == "first" and not at_risk.is_set():
            at_risk.set()  # While a submitted part is still in flight.
        return SimpleNamespace(headers={"etag": remote[number][1]})

    def copy(window):
        return worker.transfer_object(s3, "ns", "src", "dst", obj.id, 0, False, 4, express_window=window)

    s3.get_object.side_effect = get
    dest.upload_part.side_effect = upload
    with pytest.raises(worker.ExpressMultipartWindowClosed):
        copy(lambda sizes: (len(sizes) or 0) if remote_change == "hold_commit"
             else 0 if at_risk.is_set() else min(2 if remote_change == "drain_batch" else 1, len(sizes)))
    session.refresh(obj)
    confirmed = {"hold_commit": 5, "drain_batch": 2}.get(remote_change, 1)
    assert len(sent) == confirmed
    assert obj.transfer_progress_bytes == min(len(payload), confirmed * 4)
    assert session.query(main.MultipartCheckpointPart).count() == confirmed
    dest.commit_multipart_upload.assert_not_called()
    assert not mp._slots and not mp._reserved
    worker.release_express_window_at_checkpoint(item, obj)
    session.commit()
    assert item.state == "MULTIPART_RESUME" and item.lease_token is None and item.attempts == 1
    if remote_change == "source_changed":
        s3.head_object.return_value["ETag"] = '"changed"'
        with pytest.raises(RuntimeError, match="changed since discovery"):
            copy(lambda sizes: len(sizes) or 1)
        assert sent == [("first", 1)]
        dest.commit_multipart_upload.assert_not_called()
        assert session.query(main.MultipartCheckpointPart).count() == 1
        return
    if remote_change == "uncheckpointed":
        remote[2] = (4, "accepted-before-crash")
    if remote_change == "missing":
        remote.clear()
        dest.list_multipart_upload_parts.side_effect = worker.oci.exceptions.ServiceError(
            404, "MultipartUploadNotFound", {}, "missing"
        )
    receipt = copy(lambda sizes: len(sizes) or 1)
    assert receipt is not None
    assert receipt.reused_bytes == (0 if remote_change == "missing" else min(len(payload), confirmed * 4))
    dest.commit_multipart_upload.assert_called_once()
    assert sorted(number for upload_id, number in sent if upload_id == "second") == (
        list(range(1, 6)) if remote_change == "missing" else []
    )
    assert sent.count(("first", 1)) == 1
    if remote_change == "drain_batch":
        assert sent.count(("first", 2)) == 1
    if remote_change == "uncheckpointed":
        assert ("first", 2) in sent
    if remote_change == "hold_commit":
        assert len(sent) == 5
    session.refresh(obj)
    assert obj.state == "TRANSFERRED" and obj.multipart_upload_id is None


@pytest.mark.parametrize("drift", ["position", "missing-range", "size", "etag", "modified", "tier", "version",
                                    "head-version", "head-archive", "head-restore", "range-restore"])
def test_incremental_rejects_mismatched_range_before_upload(session, monkeypatch, tiny_parts, drift):
    """A valid HEAD cannot attest the offset or source identity of each subsequent GET."""
    from datetime import timedelta

    source, wave, obj, _ = queued(session, "range-review")
    config = main.WaveCreationConfiguration(source_id=source.id, mode="incremental-batch")
    session.add(config)
    session.flush()
    wave.creation_configuration_id = config.id
    obj.size_bytes, obj.etag, obj.last_modified = 9, "source", main.utcnow()
    if drift == "head-version":
        obj.version_id = "listed"
    session.commit()
    monkeypatch.setattr(worker, "SessionLocal", sessionmaker(bind=session.bind))
    monkeypatch.setattr(worker, "_raiju_host_capacity", capacity)
    monkeypatch.setattr(worker, "worker_pause_requested", lambda: False)
    monkeypatch.setattr(worker, "read_oci_runtime_config", lambda: {})
    monkeypatch.setattr(worker.oci.auth.signers, "InstancePrincipalsSecurityTokenSigner", object)
    s3, dest = Mock(), Mock()
    monkeypatch.setattr(worker, "object_storage_client", lambda *a, **kw: dest)
    dest.create_multipart_upload.return_value.data.upload_id = "range-test"
    dest.upload_part.return_value = SimpleNamespace(headers={"etag": "accepted"})
    stamp = obj.last_modified
    head = dict(ETag='"source"', LastModified=stamp, ContentLength=9, VersionId="original")
    if drift == "head-archive":
        head["ArchiveStatus"] = "DEEP_ARCHIVE_ACCESS"
    elif drift == "head-restore":
        head.update(StorageClass="STANDARD", Restore='ongoing-request="true"')
    s3.head_object.return_value = head
    streams = []

    def get(**args):
        assert args["IfMatch"] == head["ETag"] and args["Range"] == "bytes=0-3"
        body = io.BytesIO(b"efgh")
        streams.append(body)
        return dict(head, Body=body, ContentLength=4, ContentRange="bytes 0-3/9") | {
            "position": {"ContentRange": "bytes 4-7/9"},
            "missing-range": {"ContentRange": None},
            "size": {"ContentLength": 3},
            "etag": {"ETag": '"other"'},
            "modified": {"LastModified": stamp + timedelta(seconds=1)},
            "tier": {"StorageClass": "DEEP_ARCHIVE"},
            "range-restore": {"Restore": 'ongoing-request="false", expiry-date="Fri, 25 Dec 2026 00:00:00 GMT"'},
            "version": {"VersionId": "replacement"},
        }[drift]

    s3.get_object.side_effect = get
    with pytest.raises(worker.IncrementalSourceMismatch, match="review required") as failure:
        worker.transfer_object(s3, "ns", source.s3_bucket, source.destination_bucket,
                               obj.id, 0, False, 4, express_window=lambda sizes: 1 if sizes else 0)
    assert worker.classify_task_error(failure.value) == ("failed", "IncrementalSourceMismatch")
    if drift.startswith("head-"):
        if drift == "head-version":
            assert s3.head_object.call_args.kwargs["VersionId"] == "listed"
        s3.get_object.assert_not_called()
        dest.create_multipart_upload.assert_not_called()
        return
    assert len(streams) == 1 and streams[0].closed
    dest.upload_part.assert_not_called()
    dest.commit_multipart_upload.assert_not_called()
    session.refresh(obj)
    assert obj.multipart_upload_id == "range-test" and not obj.transfer_progress_bytes
    assert not session.query(main.MultipartCheckpointPart).count()


@pytest.mark.parametrize("mode", ["fresh", "retry", "resume", "stop", "changed", "incremental"])
def test_parallel_copy(session, monkeypatch, mode, tiny_parts):
    from app import transfer_timing
    telemetry = []
    monkeypatch.setattr(worker, "_transfer_timing_settings", SimpleNamespace(enabled=True))
    monkeypatch.setattr(transfer_timing, "_emit_console", lambda row, **_: telemetry.append(row))
    source, wave, obj, _ = queued(session, "parallel")
    if mode == "incremental":
        config = main.WaveCreationConfiguration(source_id=source.id, mode='incremental-batch')
        session.add(config)
        session.flush()
        wave.creation_configuration_id = config.id
        obj.etag, obj.last_modified = 'source', main.utcnow()
    data = b"abcdefghijklmnopq"
    obj.size_bytes = len(data)
    session.commit()
    monkeypatch.setattr(worker, "SessionLocal", sessionmaker(bind=session.bind))
    monkeypatch.setattr(worker, "_raiju_host_capacity", capacity)
    monkeypatch.setattr(worker, "read_oci_runtime_config", lambda: {})
    monkeypatch.setattr(worker.oci.auth.signers, "InstancePrincipalsSecurityTokenSigner", object)
    dest = Mock()
    monkeypatch.setattr(worker, "object_storage_client", lambda *a, **kw: dest)
    dest.create_multipart_upload.return_value.data.upload_id = "test"
    s3 = Mock()
    s3.head_object.return_value = {"ETag": '"source"', "ContentLength": len(data)}
    if mode == 'incremental':
        s3.head_object.return_value['LastModified'] = obj.last_modified
    ready, stop = threading.Event(), threading.Event()
    monkeypatch.setattr(worker, "worker_pause_requested", stop.is_set)
    remote, calls = {}, []

    def get(**args):
        assert args["IfMatch"] == '"source"'
        lo, hi = map(int, args["Range"][6:].split("-"))
        if mode == "incremental":
            return dict(s3.head_object.return_value, ContentRange=f"bytes {lo}-{hi}/{len(data)}",
                        ContentLength=hi - lo + 1, Body=io.BytesIO(data[lo:hi+1]))
        return {"Body": io.BytesIO(data[lo:hi+1])}

    def upload(ns, bucket, key, uid, number, payload, **options):
        assert uid == "test"
        assert options["opc_content_sha256"] == base64.b64encode(hashlib.sha256(payload).digest()).decode()
        calls.append(number)
        if number == 1:
            assert ready.wait(5)
            if mode == "retry" and calls.count(1) == 1:
                raise TimeoutError()
            if mode in ("resume", "changed", "incremental") and calls.count(1) <= 2:
                raise TimeoutError()
        remote[number] = payload
        if number == 2:
            ready.set()
        return SimpleNamespace(headers={"etag": str(number)})

    def copy():
        return worker.transfer_object(s3, "ns", "source", "dest", obj.id, 0, False, 4)

    s3.get_object.side_effect = get
    dest.upload_part.side_effect = upload
    if mode == "stop":
        original = worker.raiju_multipart.run
        def interrupt(numbers, size, cap, check, copy, save, digest, report, **options):
            return original(numbers, size, cap, check, copy, save, digest, lambda *_: stop.set(), **options)
        monkeypatch.setattr(mp, "run", interrupt)
        with pytest.raises(worker.GracefulWorkerShutdown):
            copy()
        dest.commit_multipart_upload.assert_not_called()
        session.refresh(obj)
        assert obj.transfer_progress_bytes == 16
        assert not mp._slots and not mp._reserved
        return
    if mode in ("resume", "changed", "incremental"):
        with pytest.raises(TimeoutError):
            copy()
        partial, = [row['multipart'] for row in telemetry if 'multipart' in row]
        assert partial['outcome'] == 'incomplete' and partial['express'] is False
        dest.commit_multipart_upload.assert_not_called()
        session.refresh(obj)
        assert obj.transfer_progress_bytes == 12
        assert {row.part_number for row in session.query(main.MultipartCheckpointPart)} == {2, 3, 4}
        if mode == 'incremental':
            assert s3.head_object.call_args.kwargs['IfMatch'] == '"source"'
            s3.head_object.return_value['ETag'] = '"replacement"'
            with pytest.raises(RuntimeError, match='review required'):
                copy()
            dest.commit_multipart_upload.assert_not_called()
            dest.list_multipart_upload_parts.assert_not_called()
            assert {row.part_number for row in session.query(main.MultipartCheckpointPart)} == {2, 3, 4}
            s3.head_object.return_value['ETag'] = '"source"'
        dest.list_multipart_upload_parts.return_value = SimpleNamespace(
            headers={}, data=[{"partNumber": n, "size": 4, "etag": "other" if mode == "changed" else str(n)}
                              for n in (2, 3, 4)])
    receipt = copy()
    assert receipt.reused_bytes == (12 if mode in ("resume", "incremental") else 0)
    assert receipt.size == len(data)
    session.refresh(obj)
    assert obj.state == main.ObjectState.TRANSFERRED
    assert obj.source_checksum == (None if mode in ("resume", "incremental") else hashlib.sha256(data).hexdigest())
    completed = [row['multipart'] for row in telemetry if row.get('multipart', {}).get('outcome') == 'success']
    assert completed and all(batch['express'] is False for batch in completed)
    assert calls.count(2) == (2 if mode == "changed" else 1)
    assert b"".join(remote[n] for n in sorted(remote)) == data
    assert not session.query(main.MultipartCheckpointPart).count()
    commit = dest.commit_multipart_upload.call_args.args[-1]
    assert [part.part_num for part in commit.parts_to_commit] == [1, 2, 3, 4, 5]
    assert not mp._slots and not mp._reserved


def test_shared_slot_memory_and_pressure_limits():
    cap = capacity(None)
    with mp.window(6, 64 << 20, cap) as first:
        with mp.window(6, 64 << 20, cap) as second:
            assert (first, second) == (6, 2)
    cap.factor = .5
    with mp.window(8, 64 << 20, cap) as count:
        assert count == 1
    cap.memory_available_bytes = 0
    with mp.window(8, 64 << 20, cap) as count:
        assert count == 1
        with mp.window(8, 64 << 20, cap) as other:
            assert other == 0


def test_multipart_rate_counts_only_new_checkpoints_in_trailing_window():
    rate = mp.RecentRate()
    assert rate.record(0, 0) == 0  # resumed bytes are not new traffic
    assert rate.record(150_000_000, 10) == 80
    assert rate.record(150_000_000, 10.001) == 160
    assert rate.record(150_000_000, 25) == 160
    assert rate.record(0, 40) == 0


def test_parallelism_isolated_dips_and_external_caps():
    policy = mp.Parallelism()
    assert policy.width == 4
    policy.observe(4, 450, 0)
    for t, speed in enumerate([912, 1014, 936, 928, 755, 474, 860, 500, 490]):
        policy.observe(8, speed, t)
        assert policy.width == 8
    policy.observe(1, 110, 10)
    policy.observe(8, 480, 11)
    assert policy.width == 8


def test_parallelism_sustained_drop_cooldown_and_recovery():
    policy = mp.Parallelism()
    policy.observe(4, 400, 0)
    for t, speed in enumerate([900] * 5 + [630, 630], 1):
        policy.observe(8, speed, t)
        assert policy.width == 8
    policy.observe(8, 630, 8)
    assert policy.width == 4
    for t, speed in enumerate([400] * 5 + [250] * 3, 9):
        policy.observe(4, speed, t)
        assert policy.width == 4
    policy.observe(4, 240, 68)
    assert policy.width == 2
    for t in range(69, 129):
        policy.observe(2, 200, t)
    assert policy.width == 4
    for t in range(129, 137):
        policy.observe(4, 400, t)
    assert policy.width == 8


def test_one_pacing_budget(monkeypatch):
    clock = [0.]
    monkeypatch.setattr(mp.time, "monotonic", lambda: clock[0])
    budget = mp.ReadBudget(lambda: 100, lambda: None, lambda t: clock.__setitem__(0, clock[0]+t))
    budget.charge(100)
    budget.charge(200)
    assert clock[0] == pytest.approx(3)


def test_waiting_file_gets_next_window_even_on_failure():
    cap = capacity(None)
    with mp.turn() as first, mp.turn() as second:
        with mp.window(8, 1024, cap, second) as count:
            assert count == 0
        with mp.window(8, 1024, cap, first) as count:
            assert count == 8
        with mp.window(8, 1024, cap, second) as count:
            assert count == 8
    successful, incomplete = Mock(), Mock()
    with pytest.raises(RuntimeError) as failure:
        mp.run([1, 2], 1024, capacity, lambda: None, lambda n: (b"x", {}, {"checksum": 0}),
               Mock(side_effect=RuntimeError("DB error")), None, successful, report_incomplete=incomplete)
    successful.assert_not_called()
    incomplete.assert_called_once()
    assert incomplete.call_args.args[:2] == (2, 0)
    site = worker._multipart_failure_site(failure.value)
    assert site.startswith("raiju_multipart.py:") and site.split(":")[1].isdigit()
    assert worker._multipart_failure_site(IndexError("private-key")) is None
    assert not mp._waiting and not mp._slots and not mp._reserved
