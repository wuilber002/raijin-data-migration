"""Hard-stop Raiju between a simulated OCI acceptance and the local receipt."""

import base64
import hashlib
import io
import os
from datetime import timedelta
from multiprocessing import get_context
from threading import Event
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from sqlalchemy import create_engine, select, text
from sqlalchemy.engine import make_url
from sqlalchemy.orm import sessionmaker

from app import express_admission, express_priority, express_window_reservation as windows
from app import main, real_worker as worker
from test_express_dispatch_window import add_restore_pressure, dispatch, lease_ordinary_file, publish_test_budget, session
from test_express_priority import snapshot
from test_restored_transfer_priority import queued


DATA = b'abcdefghi'
UPLOAD = 'test-express-restart'


def _sha(body):
    return base64.b64encode(hashlib.sha256(body).digest()).decode('ascii')


def _providers():
    s3, dest = Mock(), Mock()
    s3.head_object.return_value = {'ETag': '"source"', 'ContentLength': len(DATA)}
    s3.get_object_tagging.return_value = {'TagSet': []}
    dest.base_client.endpoint = 'https://oci.test'

    def read(**kwargs):
        assert kwargs['IfMatch'] == '"source"'
        lo, hi = map(int, kwargs['Range'][6:].split('-'))
        return dict(s3.head_object.return_value, ContentRange=f'bytes {lo}-{hi}/{len(DATA)}',
                    ContentLength=hi - lo + 1, Body=io.BytesIO(DATA[lo:hi+1]))

    s3.get_object.side_effect = read
    return s3, dest


def _parts(remote):
    return SimpleNamespace(headers={}, data=[dict(partNumber=n, size=len(body), etag=tag)
        for n, (body, tag) in sorted(remote.items())])


@pytest.mark.parametrize('outcome', ['checkpointed', 'restore-pressure', 'competing-copy', 'sql-timeout', 'wrong-range',
                                    'lost-response', 'failed-checkpoint', 'empty-etag'])
def test_window_closes_between_sibling_parts(dispatch, monkeypatch, outcome):
    """Only the first upload crosses the SDK boundary before the window closes."""
    sessions, source, item, _, point = dispatch
    if sessions.kw['bind'].dialect.name != 'postgresql':
        pytest.skip('Part threads need independent PostgreSQL sessions')
    stamp = point['computed_at']
    monkeypatch.setattr(worker, 'utcnow', lambda: stamp)
    monkeypatch.setattr(main, 'utcnow', lambda: stamp)
    monkeypatch.setattr(worker, 'DIRECT_SHA_LIMIT', 4)
    monkeypatch.setattr(worker, '_raiju_host_capacity',
        lambda *_: worker.RaijuHostCapacity(8, 1, 'test', 8 << 30, 12 << 30))
    with sessions.begin() as db:
        obj = db.get(main.ObjectRecord, item.object_id)
        modified = obj.last_modified
        current = db.get(main.TransferQueueItem, item.id)
        current.size_bytes = obj.size_bytes = len(DATA)
        current.attempts = 1
        gate = worker.express_dispatch_options(db, current, source)['express_window']
        obj.multipart_upload_id, obj.multipart_upload_marker, obj.multipart_part_size = UPLOAD, 'a' * 32, 4
    s3, dest = _providers()
    s3.head_object.return_value['LastModified'] = modified
    monkeypatch.setattr(worker, 'read_oci_runtime_config', lambda: {})
    monkeypatch.setattr(worker.oci.auth.signers, 'InstancePrincipalsSecurityTokenSigner', object)
    monkeypatch.setattr(worker, 'object_storage_client', lambda *_, **__: dest)
    remote = {}
    dest.list_multipart_upload_parts.side_effect = lambda *_a, **_kw: _parts(remote)
    first_sent = Event()
    from app import transfer_timing
    timings = []
    monkeypatch.setattr(worker, '_transfer_timing_settings', SimpleNamespace(enabled=True))
    monkeypatch.setattr(transfer_timing, '_emit_console', lambda record, **_: timings.append(record))
    read = s3.get_object.side_effect
    sent = []
    peer_id = None
    pressure = {'restore-pressure': 'RESTORE_RISK', 'competing-copy': 'INSUFFICIENT_SLACK'}
    if outcome == 'sql-timeout':
        # Part 2 times out after part 1 entered the SDK. Part 3 finishes
        # reading after the database has recovered, still on the old grant.
        vetoed = Event()
        original_risk = express_priority.risk_pending
        original_start = gate.before_part_call

        def risk(db, *args):
            if first_sent.is_set() and not vetoed.is_set():
                db.execute(text('SELECT pg_sleep(1)'))
                pytest.fail('Expected bounded preflight to time out')
            return original_risk(db, *args)

        def start(issuance, upload, number, request_id):
            try:
                original_start(issuance, upload, number, request_id)
            except windows.WindowUnavailable as error:
                if number == 2 and str(error) == 'CONTROLLER_UNAVAILABLE':
                    vetoed.set()
                raise

        monkeypatch.setattr(express_priority, 'risk_pending', risk)
        monkeypatch.setattr(gate, 'before_part_call', start)

    def delayed_read(**kwargs):
        nonlocal stamp
        if kwargs['Range'] != 'bytes=0-3':
            assert first_sent.wait(10)
            if outcome == 'wrong-range':
                return dict(read(**kwargs), ContentRange=f'bytes 0-3/{len(DATA)}')
            if outcome == 'sql-timeout':
                if kwargs['Range'] == 'bytes=8-8':
                    assert vetoed.wait(10)
            elif outcome not in pressure:
                stamp = point['payload']['valid_until'] - timedelta(seconds=gate.guard + 1)
        return read(**kwargs)

    def upload(_ns, _bucket, _key, upload_id, n, data, **kwargs):
        nonlocal peer_id
        assert upload_id == UPLOAD and kwargs['opc_content_sha256'] == _sha(data)
        sent.append(n)
        remote[n] = (data, f'etag-{n}')
        if n == 1:
            if outcome == 'restore-pressure':
                peer_id = add_restore_pressure(sessions, stamp, 'retry-risk')
            elif outcome == 'competing-copy':
                peer_id, _ = lease_ordinary_file(sessions, stamp, 70_000_000_000)
            first_sent.set()
            if outcome == 'lost-response':
                raise TimeoutError('Lost response')
            if outcome == 'empty-etag':
                return SimpleNamespace(headers={'etag': ' '})
        return SimpleNamespace(headers={'etag': remote[n][1]})

    def copy():
        return worker.transfer_object(s3, 'test', source.s3_bucket, source.destination_bucket,
                                      item.object_id, 0, False, 4, express_window=gate)

    if outcome == 'failed-checkpoint':
        monkeypatch.setattr(worker, 'transfer_progress_hint', Mock(side_effect=RuntimeError('Checkpoint failed')))
    s3.get_object.side_effect = delayed_read
    dest.upload_part.side_effect = upload
    confirmed = outcome in ('checkpointed', 'sql-timeout', 'wrong-range') or outcome in pressure
    error = worker.ExpressMultipartWindowClosed if confirmed else (TimeoutError, RuntimeError)
    reason = pressure.get(outcome,
        'STALE_BUDGET|Lost response|Checkpoint failed|EXPRESS_OUTCOME_UNCONFIRMED')
    if outcome == 'sql-timeout':
        reason = 'CONTROLLER_UNAVAILABLE'
    if outcome == 'wrong-range':
        error, reason = RuntimeError, 'review required'
    with pytest.raises(error, match=reason):
        copy()
    assert sent == [1]
    incomplete, = [row['multipart'] for row in timings if 'multipart' in row]
    assert incomplete['express'] is True and incomplete['outcome'] == 'incomplete'
    assert incomplete['bytes'] == (4 if confirmed else 0)
    dest.commit_multipart_upload.assert_not_called()
    with sessions() as db:
        assert list(db.scalars(select(main.MultipartCheckpointPart.part_number))) == ([1] if confirmed else [])
        assert (db.scalar(select(windows.reservation.c.id)) is None) == confirmed
        assert (db.scalar(select(windows.part_requests.c.token)) is None) == confirmed
        if outcome == 'wrong-range':
            obj = db.get(main.ObjectRecord, item.object_id)
            assert obj.multipart_upload_id == UPLOAD and obj.transfer_progress_bytes == 4
            assert not obj.transferred_at and not obj.delivery_integrity_status
            return  # A source mismatch requires review, not automatic replay.
    if not confirmed:
        calls = len(s3.mock_calls), len(dest.mock_calls)
        with pytest.raises(worker.ExpressMultipartWindowClosed, match='WINDOW_ALREADY_RESERVED'):
            copy()
        assert calls == (len(s3.mock_calls), len(dest.mock_calls))
        return
    point.update(snapshot(stamp))
    with sessions.begin() as db:
        publish_test_budget(db, point)
        current = db.get(main.TransferQueueItem, item.id)
        worker.release_express_window_at_checkpoint(current, db.get(main.ObjectRecord, item.object_id))
        assert current.state == 'MULTIPART_RESUME' and current.attempts == 0
    if outcome in pressure:
        with sessions.begin() as db:
            task = db.scalar(select(main.Task).where(main.Task.wave_id == item.wave_id))
            active = db.get(main.Source, source.id)
            assert not worker.claim_continuous_transfer_batch(db, active, main.runtime_settings(db), task, max_items=1)
            peer = db.get(main.TransferQueueItem, peer_id)
            if outcome == 'restore-pressure':
                peer.restore_expires_at = stamp + timedelta(hours=48)
            else:
                peer.state = 'TRANSFERRED'
    with sessions.begin() as db:
        task = db.scalar(select(main.Task).where(main.Task.wave_id == item.wave_id))
        active = db.get(main.Source, source.id)
        claimed = worker.claim_continuous_transfer_batch(db, active, main.runtime_settings(db), task, max_items=1)
        assert [row.id for row in claimed] == [item.id]
        gate = worker.express_dispatch_options(db, claimed[0], active)['express_window']
    s3.get_object.side_effect = read
    # A restarted observer must not count the reconciled part or full receipt.
    from app import raiju_throughput
    fresh = raiju_throughput.Sampler()
    monkeypatch.setattr(raiju_throughput, "sampler", fresh)
    assert copy().object_id == item.object_id
    assert sum(size for _, _, size in fresh.events) == len(DATA) - 4
    assert sorted(sent) == [1, 2, 3]
    assert b''.join(remote[n][0] for n in sorted(remote)) == DATA
    dest.create_multipart_upload.assert_not_called()
    dest.commit_multipart_upload.assert_called_once()
    with sessions() as db:
        assert db.scalar(select(windows.reservation.c.id)) is None
        assert db.scalar(select(windows.part_requests.c.token)) is None
        assert db.scalar(select(main.RestoreAttempt.id)) is None
        assert db.get(main.ObjectRecord, item.object_id).state == 'TRANSFERRED'


def _crash_after_part(schema, ids, stamp, sender, *, during_create=False):
    """Child uses only an isolated test schema and local provider fakes."""
    url = make_url(os.environ['RAIJIN_TEST_POSTGRES_URL'])
    assert url.host in ('127.0.0.1', 'localhost') and url.database == 'maintenance_test'
    assert schema.startswith('restore_priority_test_') and schema.replace('_', '').isalnum()
    engine = create_engine(url, connect_args={'options': f'-c search_path={schema}'})
    worker.SessionLocal = sessionmaker(bind=engine)
    worker.utcnow = main.utcnow = lambda: stamp
    express_priority.PILOT_ENABLED = True
    from express_test_grant import grant_in_child
    grant_in_child()
    express_priority.published = lambda *_, **__: snapshot(stamp)
    express_admission.awaiting_capture = lambda *_: False
    worker.worker_pause_requested = lambda: False
    worker.DIRECT_SHA_LIMIT = 4
    worker.read_oci_runtime_config = lambda: {}
    worker.oci.auth.signers.InstancePrincipalsSecurityTokenSigner = object
    s3, dest = _providers()
    worker.object_storage_client = lambda *_, **__: dest
    worker._raiju_host_capacity = lambda *_: worker.RaijuHostCapacity(8, 1, 'test', 8 << 30, 12 << 30)
    dest.list_multipart_upload_parts.return_value = _parts({1: (DATA[:4], 'saved-part')})
    # Only one part can be issued in the crashing turn, so the fake destination
    # has a complete, independent record of every accepted request.
    original = worker.raiju_multipart.Parallelism

    def one_part():
        policy = original()
        policy.width = 1
        return policy

    worker.raiju_multipart.Parallelism = one_part

    def accept_and_crash(_ns, _bucket, _key, upload, number, body, **kwargs):
        assert upload == UPLOAD and number == 2 and body == DATA[4:8]
        assert kwargs['opc_content_sha256'] == _sha(body)
        assert isinstance(kwargs['retry_strategy'], worker.oci.retry.NoneRetryStrategy)
        sender.send((number, body, 'accepted-without-receipt', kwargs['opc_client_request_id']))
        sender.close()
        os._exit(79)  # No response, cleanup callback, checkpoint or lease settlement.

    dest.upload_part.side_effect = accept_and_crash
    if during_create:
        def create_and_crash(_ns, _bucket, details, **kwargs):
            marker = details.metadata['opc-meta-raijin-express-upload']
            assert kwargs['opc_client_request_id'] == 'raijin-create-' + marker
            assert isinstance(kwargs['retry_strategy'], worker.oci.retry.NoneRetryStrategy)
            sender.send((marker, kwargs['opc_client_request_id']))
            sender.close()
            os._exit(80)

        dest.create_multipart_upload.side_effect = create_and_crash
    item_id, object_id, source_id = ids
    with worker.SessionLocal() as db:
        source = db.get(main.Source, source_id)
        item = db.get(main.TransferQueueItem, item_id)
        options = worker.express_dispatch_options(db, item, source)
        source_bucket, destination_bucket = source.s3_bucket, source.destination_bucket
    worker.transfer_object(s3, 'test', source_bucket, destination_bucket, object_id, 0, False, 4, **options)
    pytest.fail('Child did not hit the crash boundary')


def test_create_response_lost_on_process_death_remains_parked(dispatch, monkeypatch):
    from app import express_decisions

    sessions, source, item, _, point = dispatch
    if sessions.kw['bind'].dialect.name != 'postgresql':
        pytest.skip('Hard restart requires shared PostgreSQL')
    ids = item.id, item.object_id, source.id
    stamp = point['computed_at']
    with sessions.begin() as db:
        schema = db.scalar(text('SELECT current_schema()'))
        db.get(main.ObjectRecord, item.object_id).size_bytes = len(DATA)
        db.get(main.TransferQueueItem, item.id).size_bytes = len(DATA)

    ctx = get_context('spawn')
    receiver, sender = ctx.Pipe(duplex=False)
    child = ctx.Process(target=_crash_after_part, args=(schema, ids, stamp, sender),
                        kwargs={'during_create': True})
    child.start()
    sender.close()
    try:
        child.join(45)
        assert child.exitcode == 80 and receiver.poll()
        marker, request_id = receiver.recv()
        assert request_id == 'raijin-create-' + marker
    finally:
        receiver.close()
        if child.is_alive():
            child.terminate()
            child.join(10)
        child.close()

    now = stamp + timedelta(minutes=10)
    monkeypatch.setattr(worker, 'utcnow', lambda: now)
    with sessions.begin() as db:
        obj = db.get(main.ObjectRecord, item.object_id)
        current = db.get(main.TransferQueueItem, item.id)
        assert obj.multipart_upload_marker == marker and obj.multipart_upload_id is None
        assert db.scalar(select(windows.reservation.c.id)) is None
        assert db.scalar(select(main.MultipartCheckpointPart.part_number).where(
            main.MultipartCheckpointPart.object_id == obj.id)) is None
        current.lease_expires_at = now - timedelta(seconds=1)
        db.flush()
        worker.recover_expired_continuous_item_leases(db, db.get(main.Source, source.id))
        assert current.lease_token is None
        assert current.decision_reason == 'EXPRESS_CREATE_UNCONFIRMED'
        assert express_decisions.latest(db.connection(), [item.wave_id])[item.wave_id]['reason'] == (
            'EXPRESS_CREATE_UNCONFIRMED')
        assert express_priority.candidate(db, {source.id}, now, claim=True) is None
    monkeypatch.setattr(express_priority, 'PILOT_ENABLED', False)
    s3 = Mock()
    client = Mock(side_effect=AssertionError('Recovery must not construct an OCI client'))
    monkeypatch.setattr(worker, 'object_storage_client', client)
    with pytest.raises(worker.ExpressMultipartWindowClosed, match='EXPRESS_CREATE_UNCONFIRMED'):
        worker.transfer_object(s3, 'test', source.s3_bucket, source.destination_bucket, item.object_id, 0, False)
    assert not s3.mock_calls and not client.mock_calls


def test_raiju_process_death_after_part_acceptance_keeps_reservation_until_evidence(dispatch, monkeypatch):
    sessions, source, item, _, point = dispatch
    if sessions.kw['bind'].dialect.name != 'postgresql':
        pytest.skip('Hard restart requires shared PostgreSQL')
    source_id, item_id, object_id, wave_id = source.id, item.id, item.object_id, item.wave_id
    stamp = point['computed_at']
    with sessions.begin() as db:
        schema = db.scalar(text('SELECT current_schema()'))
        item = db.get(main.TransferQueueItem, item_id)
        obj = db.get(main.ObjectRecord, object_id)
        item.size_bytes = obj.size_bytes = len(DATA)
        item.attempts, item.lease_expires_at = 1, stamp + timedelta(seconds=45)
        old_lease = item.lease_token
        obj.multipart_upload_id, obj.multipart_upload_marker, obj.multipart_part_size = UPLOAD, 'a' * 32, 4
        obj.transfer_progress_bytes = 4
        db.add(main.MultipartCheckpointPart(object_id=object_id, part_number=1, size_bytes=4,
            etag='saved-part', checksum_sha256=_sha(DATA[:4]), updated_at=stamp))

    ctx = get_context('spawn')
    receiver, sender = ctx.Pipe(duplex=False)
    child = ctx.Process(target=_crash_after_part, args=(schema, (item_id, object_id, source_id), stamp, sender))
    child.start()
    sender.close()
    try:
        child.join(60)
        assert child.exitcode == 79
        assert receiver.poll()
        number, body, tag, request_id = receiver.recv()
    finally:
        receiver.close()
        if child.is_alive():
            child.terminate()
            child.join(10)
        child.close()
    remote = {1: (DATA[:4], 'saved-part'), number: (body, tag)}

    clock = stamp + timedelta(minutes=2)
    monkeypatch.setattr(main, 'utcnow', lambda: clock)
    monkeypatch.setattr(worker, 'utcnow', lambda: clock)
    monkeypatch.setattr(worker, 'DIRECT_SHA_LIMIT', 4)
    s3, dest = _providers()
    monkeypatch.setattr(worker, 'read_oci_runtime_config', lambda: {})
    monkeypatch.setattr(worker.oci.auth.signers, 'InstancePrincipalsSecurityTokenSigner', object)
    monkeypatch.setattr(worker, 'object_storage_client', lambda *_, **__: dest)
    monkeypatch.setattr(worker, '_raiju_host_capacity',
        lambda *_: worker.RaijuHostCapacity(8, 1, 'test', 8 << 30, 12 << 30))
    monkeypatch.setattr(worker, '_transfer_timing_settings', SimpleNamespace(enabled=False))
    with sessions.begin() as db:
        grant = db.execute(select(windows.reservation)).one()
        assert grant.item_id == item_id and grant.lease_token == old_lease and grant.part_count == 1
        assert grant.reserved_bytes == 4
        trace = db.execute(select(windows.part_requests)).one()
        assert (trace.token, trace.part_number, trace.size_bytes, trace.client_request_id) == (
            grant.token, number, len(body), request_id)
        assert trace.upload_id == UPLOAD
        assert db.scalar(select(windows.commit_intent.c.token)) is None
        assert list(db.scalars(select(main.MultipartCheckpointPart.part_number))) == [1]
        assert db.get(main.ObjectRecord, object_id).transfer_progress_bytes == 4
        source = db.get(main.Source, source_id)
        source_bucket, destination_bucket = source.s3_bucket, source.destination_bucket
        assert worker.recover_expired_continuous_item_leases(db, source) >= 1
        parked = db.get(main.TransferQueueItem, item_id)
        assert parked.state == 'MULTIPART_RESUME' and parked.lease_token is None and parked.attempts == 1
        task = db.scalar(select(main.Task).where(main.Task.wave_id == wave_id))
        assert not worker.claim_continuous_transfer_batch(db, source, main.runtime_settings(db), task, max_items=1)
        not_settled = windows.RecoveryEvidence(item_id, old_lease, grant.token, True, False)
        assert not windows.recover_orphan(db, item_id, old_lease, grant.token, evidence=not_settled)
    with sessions() as db:
        normal_source, _, _, normal = queued(db, 'normal-after-part-crash')
        assert worker.express_dispatch_options(db, normal, normal_source) == {}

    # The timeout and listing are NOT authority to reuse the window. Disabled
    # and enabled code paths both leave it parked and do not touch providers.
    point.update(snapshot(clock))
    with sessions.begin() as db:
        publish_test_budget(db, point)
    new_gate = windows.for_dispatch(sessions, item_id, 'replacement', source_bucket=source_bucket,
        destination_bucket=destination_bucket, clock=lambda: clock, pause_requested=lambda: False)

    def copy(gate):
        return worker.transfer_object(s3, 'test', source_bucket, destination_bucket, object_id, 0, False, 4,
                                      express_window=gate)

    with pytest.raises(worker.ExpressMultipartWindowClosed, match='WINDOW_ALREADY_RESERVED'):
        copy(new_gate)
    monkeypatch.setattr(express_priority, 'PILOT_ENABLED', False)
    with pytest.raises(worker.ExpressMultipartWindowClosed, match='WINDOW_ALREADY_RESERVED'):
        copy(None)
    assert not s3.mock_calls and not dest.mock_calls

    # Only this test can independently prove that its fake has accepted and
    # finished the request and that the child is dead. No production verifier
    # is implied, and listing alone still does not prove remote settlement.
    with sessions.begin() as db:
        proved = windows.RecoveryEvidence(item_id, old_lease, grant.token, True, True)
        assert not windows.recover_orphan(db, item_id, old_lease, grant.token, evidence=proved)
        proved = windows.RecoveryEvidence(item_id, old_lease, grant.token, True, True,
            requests=(windows.PartRequest(number, request_id, UPLOAD, len(body)),))
        assert windows.recover_orphan(db, item_id, old_lease, grant.token, evidence=proved)
        assert db.scalar(select(windows.part_requests.c.token)) is None
    monkeypatch.setattr(express_priority, 'PILOT_ENABLED', True)
    with sessions.begin() as db:
        source = db.get(main.Source, source_id)
        task = db.scalar(select(main.Task).where(main.Task.wave_id == wave_id))
        claimed = worker.claim_continuous_transfer_batch(db, source, main.runtime_settings(db), task, max_items=1)
        assert [row.id for row in claimed] == [item_id]
        options = worker.express_dispatch_options(db, claimed[0], source)
    gate = options['express_window']

    dest.list_multipart_upload_parts.side_effect = worker.oci.exceptions.ServiceError(404, 'NotFound', {}, 'missing')
    with pytest.raises(worker.ExpressMultipartWindowClosed, match='EXPRESS_UPLOAD_UNCONFIRMED'):
        copy(gate)
    dest.create_multipart_upload.assert_not_called()
    s3.head_object.return_value['ETag'] = '"replacement"'
    with pytest.raises(RuntimeError, match='changed since discovery'):
        copy(gate)
    assert dest.list_multipart_upload_parts.call_count == 1
    s3.head_object.return_value['ETag'] = '"source"'
    dest.list_multipart_upload_parts.side_effect = lambda *_a, **_kw: _parts(remote)
    sent = []

    def upload(_ns, _bucket, _key, upload_id, n, data, **kwargs):
        assert upload_id == UPLOAD and kwargs['opc_content_sha256'] == _sha(data)
        sent.append(n)
        remote[n] = (data, f'rewritten-{n}')
        return SimpleNamespace(headers={'etag': remote[n][1]})

    def commit(_ns, _bucket, _key, upload_id, details, **_kw):
        assert upload_id == UPLOAD
        parts = details.parts_to_commit
        assert b''.join(remote[p.part_num][0] for p in parts) == DATA
        assert [p.etag for p in parts] == [remote[p.part_num][1] for p in parts]

    dest.upload_part.side_effect = upload
    dest.commit_multipart_upload.side_effect = commit
    assert copy(gate).object_id == object_id
    assert sorted(sent) == [2, 3]  # Part 2 had remote bytes, but no local SHA receipt.
    before = (len(s3.mock_calls), len(dest.mock_calls))
    with pytest.raises(worker.ExpressMultipartWindowClosed, match='SCOPE_CHANGED'):
        copy(gate)
    assert (len(s3.mock_calls), len(dest.mock_calls)) == before
    dest.commit_multipart_upload.assert_called_once()
    dest.create_multipart_upload.assert_not_called()
    with sessions() as db:
        obj = db.get(main.ObjectRecord, object_id)
        assert obj.state == 'TRANSFERRED' and obj.delivery_integrity_status == 'OCI_ACCEPTED'
        assert db.scalar(select(main.MultipartCheckpointPart.part_number)) is None
        assert db.scalar(select(windows.reservation.c.id)) is None
        assert db.scalar(select(windows.part_requests.c.token)) is None
        assert db.scalar(select(windows.commit_intent.c.token)) is None
        assert db.scalar(select(main.RestoreAttempt.id)) is None
    with sessions.begin() as db:
        clock += timedelta(seconds=worker.CONTINUOUS_SETTLEMENT_GRACE_SECONDS + 1)
        source = db.get(main.Source, source_id)
        assert worker.reconcile_completed_continuous_item_leases(db, source) >= 1
        assert db.get(main.TransferQueueItem, item_id).state == 'TRANSFERRED'
