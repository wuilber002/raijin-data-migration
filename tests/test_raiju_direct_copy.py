"""Direct copy path with real ORM transactions and simulated storage."""
import base64
from concurrent.futures import ThreadPoolExecutor
import hashlib
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import io
import json
from threading import Barrier, Thread
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from sqlalchemy import event
from sqlalchemy.orm import sessionmaker

from test_restored_transfer_priority import main, queued, session, worker


def test_sdk_reuses_connection_and_sends_matching_checksums(session, monkeypatch):
    """Use the actual OCI SDK on loopback; no credentials or cloud traffic."""
    received = []

    class Handler(BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'

        def do_PUT(self):
            data = self.rfile.read(int(self.headers['Content-Length']))
            received.append((self.client_address, data, self.headers.get('opc-content-sha256')))
            self.send_response(200)
            self.send_header('Content-Length', '0')
            self.end_headers()

        def log_message(self, *_):
            pass

    class LocalSigner(worker.oci.signer.AbstractBaseSigner):
        region = 'us-ashburn-1'

        def __call__(self, request, **kwargs):
            return request

    source, _, first, _ = queued(session, 'direct-sdk')
    _, _, second, _ = queued(session, 'direct-sdk-empty', source=source)
    payload = b'raiju' * 4096
    first.size_bytes, second.size_bytes = len(payload), 0
    session.commit()
    monkeypatch.setattr(worker, 'SessionLocal', sessionmaker(bind=session.bind))
    monkeypatch.setattr(worker, 'worker_pause_requested', lambda: False)
    monkeypatch.setattr(worker.oci.auth.signers, 'InstancePrincipalsSecurityTokenSigner', LocalSigner)
    monkeypatch.setenv('NO_PROXY', '127.0.0.1')
    monkeypatch.setenv('no_proxy', '127.0.0.1')
    s3 = Mock()
    s3.get_object.side_effect = [{'Body': io.BytesIO(data)} for data in (payload, b'')]
    with ThreadingHTTPServer(('127.0.0.1', 0), Handler) as server:
        endpoint = f'http://127.0.0.1:{server.server_port}'
        monkeypatch.setattr(worker, 'read_oci_runtime_config', lambda: {'object_storage_endpoint_url': endpoint})
        thread = Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            with worker.DirectCopyClients() as pool:
                for obj in (first, second):
                    worker.transfer_object(s3, 'ns', 'source', 'dest', obj.id, 0, False, direct_clients=pool)
                    session.refresh(obj)
                    assert obj.delivery_integrity_status == 'OCI_ACCEPTED'
        finally:
            server.shutdown()
            thread.join()
    assert len(received) == 2 and received[0][0] == received[1][0]
    assert [entry[1] for entry in received] == [payload, b'']
    for _, data, digest in received:
        assert digest == base64.b64encode(hashlib.sha256(data).digest()).decode()


@pytest.fixture
def clients(monkeypatch):
    created = []
    runtime = {}

    def build(_signer, *, runtime):
        client = Mock()
        created.append(client)
        return client

    monkeypatch.setattr(worker, 'read_oci_runtime_config', lambda: runtime)
    monkeypatch.setattr(worker.oci.auth.signers, 'InstancePrincipalsSecurityTokenSigner', object)
    monkeypatch.setattr(worker, 'object_storage_client', build)
    return created, runtime


def test_clients_isolated_and_closed(clients):
    created, _ = clients
    barrier = Barrier(2)
    with worker.DirectCopyClients() as pool, ThreadPoolExecutor(2) as executor:
        def exercise():
            first = pool.acquire()
            barrier.wait(timeout=5)
            assert first is pool.acquire()
            return first

        a, b = [executor.submit(exercise) for _ in range(2)]
        assert a.result() is not b.result()
    assert len(created) == 2
    for client in created:
        client.base_client.session.close.assert_called_once()


def test_route_and_age_rotate_client(clients, monkeypatch):
    created, runtime = clients
    clock = [0]
    monkeypatch.setattr(worker, 'time', SimpleNamespace(monotonic=lambda: clock[0]))
    with worker.DirectCopyClients() as pool:
        first = pool.acquire()
        clock[0] = 299
        assert first is pool.acquire()
        clock[0] = 300
        assert first is not pool.acquire()
        for key in ('object_storage_endpoint_url', 'object_storage_ca_bundle_path'):
            previous = pool.acquire()
            runtime[key] = 'changed'
            assert previous is not pool.acquire()
    assert len(created) == 4
    for client in created:
        client.base_client.session.close.assert_called_once()


def test_direct_copy_atomic_evidence_and_retry(session, clients, monkeypatch):
    from app import raiju_throughput
    fresh = raiju_throughput.Sampler()
    monkeypatch.setattr(raiju_throughput, "sampler", fresh)
    created, _ = clients
    src, _, first, _ = queued(session, 'direct')
    _, _, second, _ = queued(session, 'empty', source=src)
    payload = b'abcdefgh'
    first.size_bytes, second.size_bytes = len(payload), 0
    first.version_id = 'v1'
    session.commit()
    factory = sessionmaker(bind=session.bind)
    monkeypatch.setattr(worker, 'SessionLocal', factory)
    monkeypatch.setattr(worker, 'worker_pause_requested', lambda: False)
    monkeypatch.setattr(worker, 'transfer_progress_hint', Mock())
    monkeypatch.setattr(worker, 'COPY_CHUNK_SIZE', 3)
    s3 = Mock()
    s3.get_object.side_effect = lambda **kw: {'Body': io.BytesIO(payload if kw['Key']=='direct' else b'')}
    s3.get_object_tagging.return_value = {'TagSet': [{'Key':'k','Value':'v'}]}
    commits = []
    event.listen(factory, 'after_commit', lambda _: commits.append(True))
    with worker.DirectCopyClients() as pool:
        def copy(obj):
            receipt = worker.transfer_object(s3, 'ns', 'source', 'dest', obj.id, 0, True, direct_clients=pool)
            session.refresh(obj)
            assert receipt == worker.Delivery(obj.id, obj.size_bytes, main.utc_timestamp(obj.transferred_at))

        copy(first)
        assert sum(size for _, _, size in fresh.events) == len(payload)
        assert len(commits) == 2
        assert first.state == main.ObjectState.TRANSFERRED
        assert first.transfer_progress_bytes == len(payload)
        assert first.source_checksum == hashlib.sha256(payload).hexdigest()
        assert first.delivery_integrity_status == 'OCI_ACCEPTED'
        expected = base64.b64encode(hashlib.sha256(payload).digest()).decode()
        assert first.delivery_integrity_checksum == expected
        assert created[0].put_object.call_args.kwargs['opc_content_sha256'] == expected
        assert json.loads(first.tags_json) == {'k':'v'}
        s3.get_object_tagging.assert_called_once_with(Bucket='source', Key='direct', VersionId='v1')
        created[0].put_object.side_effect = TimeoutError('simulated timeout')
        with pytest.raises(TimeoutError):
            copy(second)
        session.refresh(second)
        assert not second.delivery_integrity_status and not second.transferred_at
        assert created[0].put_object.call_count == 2
        created[0].base_client.session.close.assert_called_once()
        copy(second)
        assert len(created) == 2
        assert second.source_checksum == hashlib.sha256(b'').hexdigest()
        assert second.delivery_integrity_status == 'OCI_ACCEPTED'


def test_failed_final_commit_does_not_publish_partial_progress(session, clients, monkeypatch):
    created, _ = clients
    _, _, obj, _ = queued(session, 'interrupted-commit')
    factory = sessionmaker(bind=session.bind)
    monkeypatch.setattr(worker, 'SessionLocal', factory)
    monkeypatch.setattr(worker, 'worker_pause_requested', lambda: False)
    s3 = Mock()
    s3.get_object.side_effect = lambda **kw: {'Body': io.BytesIO(b'x')}

    def fail_delivery(current):
        if any(isinstance(row, main.ObjectRecord) and row.state == main.ObjectState.TRANSFERRED
               for row in current.dirty):
            raise RuntimeError('synthetic final commit failure')

    event.listen(factory, 'before_commit', fail_delivery)
    with worker.DirectCopyClients() as pool:
        def copy():
            worker.transfer_object(s3, 'ns', 'source', 'dest', obj.id, 0, False, direct_clients=pool)

        with pytest.raises(RuntimeError, match='synthetic final commit failure'):
            copy()
        created[0].put_object.assert_called_once()
        session.refresh(obj)
        assert obj.state == main.ObjectState.TRANSFERRING
        assert not obj.transfer_progress_bytes and not obj.transferred_at
        assert not obj.delivery_integrity_status and not obj.delivery_integrity_checksum
        event.remove(factory, 'before_commit', fail_delivery)
        copy()
        session.refresh(obj)
        assert obj.state == main.ObjectState.TRANSFERRED and obj.transfer_progress_bytes == 1
        assert obj.delivery_integrity_status == 'OCI_ACCEPTED'


def test_multipart_stays_outside_direct_pool(session, monkeypatch):
    _, _, obj, _ = queued(session, 'multipart')
    obj.size_bytes = worker.DIRECT_SHA_LIMIT + 1
    session.commit()
    monkeypatch.setattr(worker, 'SessionLocal', sessionmaker(bind=session.bind))
    monkeypatch.setattr(worker, 'worker_pause_requested', lambda: False)
    monkeypatch.setattr(worker.oci.auth.signers, 'InstancePrincipalsSecurityTokenSigner', object)
    independent = Mock()
    independent.create_multipart_upload.side_effect = TimeoutError('multipart startup')
    monkeypatch.setattr(worker, 'object_storage_client', lambda signer: independent)
    pool, s3 = Mock(), Mock()
    s3.head_object.return_value = {}
    with pytest.raises(TimeoutError, match='multipart startup'):
        worker.transfer_object(s3, 'ns', 'source', 'dest', obj.id, 0, False, direct_clients=pool)
    pool.acquire.assert_not_called()
    independent.create_multipart_upload.assert_called_once()
    session.refresh(obj)
    assert not obj.transferred_at and not obj.delivery_integrity_status
