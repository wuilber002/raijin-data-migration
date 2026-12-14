"""Pressure holds preserve durable discovery cursors; no real SDK calls."""
from datetime import timedelta
from types import SimpleNamespace

import pytest
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app import main, real_worker as worker, host_resources
from test_restored_transfer_priority import session


@pytest.fixture
def checkpoint(session):
    from app import maintenance
    with session.bind.begin() as connection:
        maintenance.locked_control(connection)
    source = main.Source(name='resource-checkpoint', s3_bucket='dummy', aws_region='us-east-1',
        destination_bucket='dummy', status='DISCOVERING', discovery_started_at=main.utcnow(),
        discovery_continuation_token='committed-page-10', discovery_prefix_index=1,
        discovery_pages_completed=10, discovery_objects_inserted=10000)
    session.add(source); session.flush()
    job = main.DiscoveryJob(source_id=source.id, state='RUNNING', worker_id=worker.WORKER_ID,
        mode='REMOTE_LIST', attempts=1, lease_expires_at=main.utcnow() + timedelta(minutes=5),
        checkpoint_pages_completed=10, checkpoint_objects_observed=10000, checkpoint_bytes_observed=7220000)
    session.add(job); session.commit()
    return source, job


def memory(available):
    return host_resources.Snapshot(30 * host_resources.GIB, available * host_resources.GIB,
                                  4 * host_resources.GIB, 3 * host_resources.GIB)


def test_pressure_rolls_back_uncommitted_objects_and_resumes_same_cursor_with_hysteresis(session, checkpoint, monkeypatch):
    source, job = checkpoint
    monkeypatch.setattr(worker.DISCOVERY_RESOURCE_PROBE, 'sample', lambda: memory(1))
    source.discovery_continuation_token = 'must-not-commit-page-11'
    job.checkpoint_pages_completed = 11
    session.add(main.ObjectRecord(source_id=source.id, object_key='must-not-commit', size_bytes=1))
    before = main.utcnow()
    with pytest.raises(worker.DiscoveryResourcePause):
        worker.ensure_discovery_job_active(session, job)
    session.refresh(source); session.refresh(job)
    assert source.discovery_continuation_token == 'committed-page-10' and source.discovery_prefix_index == 1
    assert source.discovery_pages_completed == job.checkpoint_pages_completed == 10
    assert job.checkpoint_objects_observed == source.discovery_objects_inserted == 10000
    assert job.checkpoint_bytes_observed == 7220000
    assert session.scalar(select(func.count()).select_from(main.ObjectRecord)) == 0
    assert job.state == 'READY' and job.worker_id is None and job.lease_expires_at is None and job.attempts == 0
    assert job.error == 'RESOURCE_PRESSURE_MEMORY' and source.status == 'DISCOVERY_QUEUED'
    assert main._completion_timestamp(job.available_at) >= before + timedelta(seconds=29)
    #4GiB would admit an initial scan, but is not enough to resume after a hold.
    job.state = 'RUNNING'; job.attempts = 1; session.commit()
    monkeypatch.setattr(worker.DISCOVERY_RESOURCE_PROBE, 'sample', lambda: memory(4))
    with pytest.raises(worker.DiscoveryResourcePause):
        worker.ensure_discovery_job_active(session, job)
    assert session.scalar(select(func.count()).select_from(main.Event).where(
        main.Event.kind == 'DISCOVERY_RESOURCE_CHECKPOINT')) == 1
    job.state = 'RUNNING'; job.worker_id = worker.WORKER_ID; session.commit()
    monkeypatch.setattr(worker.DISCOVERY_RESOURCE_PROBE, 'sample', lambda: memory(12))
    worker.ensure_discovery_job_active(session, job)
    session.commit()
    assert job.error is None and job.state == 'RUNNING'
    assert source.discovery_continuation_token == 'committed-page-10'
    assert session.scalar(select(main.Event.id).where(main.Event.kind == 'DISCOVERY_RESOURCE_RESUMED'))


def test_unavailable_probe_defers_without_marking_discovery_failed(session, checkpoint, monkeypatch):
    source, job = checkpoint

    def unavailable():
        raise host_resources.Unavailable('not available')

    monkeypatch.setattr(worker.DISCOVERY_RESOURCE_PROBE, 'sample', unavailable)
    with pytest.raises(worker.DiscoveryResourcePause):
        worker.ensure_discovery_job_active(session, job)
    session.refresh(job)
    assert job.error == 'RESOURCE_TELEMETRY_UNAVAILABLE' and job.state == 'READY'
    assert source.discovery_continuation_token == 'committed-page-10'
    assert source.discovery_error is None


def test_cancellation_committed_during_pressure_probe_is_not_resurrected(session, checkpoint, monkeypatch):
    source, job = checkpoint
    identity = job.id

    def cancel_then_hold(_job):
        with Session(session.bind) as operator:
            operator.get(main.DiscoveryJob, identity).state = 'CANCELLED'
            operator.commit()
        return 'RESOURCE_PRESSURE_MEMORY'

    monkeypatch.setattr(worker, 'discovery_resource_reason', cancel_then_hold)
    with pytest.raises(worker.DiscoveryJobCancelled):
        worker.ensure_discovery_job_active(session, job)
    session.refresh(job)
    assert job.state == 'CANCELLED'
    assert source.discovery_continuation_token == 'committed-page-10'
    assert session.scalar(select(main.Event.id).where(main.Event.kind == 'DISCOVERY_RESOURCE_CHECKPOINT')) is None


def test_remote_synthetic_stream_never_merges_more_than_one_page(monkeypatch):
    from test_discovery_progress import worker as same_worker
    assert same_worker is worker
    batches = []

    class Database:
        def bulk_insert_mappings(self, _model, rows):
            assert len(rows) <= 1000
            batches.append(len(rows))

        def commit(self):
            pass

    class S3:
        def list_objects_v2(self, **request):
            page = int(request.get('ContinuationToken', '0'))
            assert request['MaxKeys'] == 1000
            return dict(Contents=[dict(Key=f'files/{page}-{n}', Size=722) for n in range(1000)],
                        **({'NextContinuationToken': str(page + 1)} if page < 63 else {}))

    source = SimpleNamespace(id=1, s3_bucket='dummy', aws_region='us-east-1', aws_connection=None,
        discovery_continuation_token=None, discovery_prefix_index=0, discovery_pages_completed=0,
        discovery_objects_inserted=0, discovery_started_at=None, discovery_generation=0)
    job = SimpleNamespace(is_rediscovery=False, checkpoint_pages_completed=0, checkpoint_objects_observed=0,
        checkpoint_bytes_observed=0, objects_new=0, objects_updated=0, objects_changed=0)
    monkeypatch.setattr(worker, 'aws_clients', lambda *_args, **_kwargs: (S3(), None, None))
    monkeypatch.setattr(worker, 'reported_bucket_region', lambda *_args: 'us-east-1')
    monkeypatch.setattr(worker, 'source_prefix_values', lambda _source: ['files/'])
    monkeypatch.setattr(worker, 'resolve_destination_object_key', lambda _source, key: key)
    monkeypatch.setattr(worker, 'ensure_discovery_job_active', lambda *_args, **_kwargs: None)
    monkeypatch.setattr(worker, 'ensure_discovery_region', lambda *_args, **_kwargs: None)
    monkeypatch.setattr(worker, 'prepare_discovery_statistics', lambda *_args: None)
    monkeypatch.setattr(worker, 'account_discovery_inserts', lambda *_args: None)
    monkeypatch.setattr(worker, 'finish_discovery_statistics', lambda *_args: None)
    monkeypatch.setattr(worker, 'event', lambda *_args, **_kwargs: None)
    monkeypatch.setattr(worker, 'discovery_progress_hint', lambda *_args: 0)
    monkeypatch.setattr(worker.time, 'sleep', lambda _seconds: None)
    worker.remote_discover(Database(), source, SimpleNamespace(task_lease_seconds=300), job)
    assert batches == [1000] * 64
    assert job.checkpoint_objects_observed == 64000 and job.checkpoint_bytes_observed == 64000 * 722
    assert job.state == 'SUCCEEDED'
