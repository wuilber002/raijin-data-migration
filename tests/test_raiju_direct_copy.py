"""Direct copy path with real ORM transactions and simulated storage."""
import base64
from concurrent.futures import ThreadPoolExecutor
import hashlib
import io
import json
from threading import Barrier
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from sqlalchemy import event
from sqlalchemy.orm import sessionmaker

from test_restored_transfer_priority import main, queued, session, worker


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
            worker.transfer_object(s3, 'ns', 'source', 'dest', obj.id, 0, True, direct_clients=pool)
            session.refresh(obj)

        copy(first)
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
    s3.get_object.return_value = {'Body': io.BytesIO()}
    with pytest.raises(TimeoutError, match='multipart startup'):
        worker.transfer_object(s3, 'ns', 'source', 'dest', obj.id, 0, False, direct_clients=pool)
    pool.acquire.assert_not_called()
    independent.create_multipart_upload.assert_called_once()
    session.refresh(obj)
    assert not obj.transferred_at and not obj.delivery_integrity_status
