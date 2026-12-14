"""Exact resumable numeric accounting; only fake S3 and isolated databases."""
import json
import io
from types import SimpleNamespace
import tracemalloc

import pytest
from fastapi import HTTPException
from sqlalchemy import event, func, select, text
from sqlalchemy.orm import Session

from app import discovery_statistics as statistics, host_resources, main, maintenance
from app import real_worker as worker
from test_restored_transfer_priority import session


@pytest.fixture
def scan(session, monkeypatch):
    with session.bind.begin() as connection:
        maintenance.locked_control(connection)
    monkeypatch.setattr(worker.DISCOVERY_RESOURCE_PROBE, 'sample', lambda:
        host_resources.Snapshot(30 * host_resources.GIB, 12 * host_resources.GIB, 0, 0))
    account = main.AwsConnection(label='stats', secret_ocid='stats-secret', aws_account_id='123456789012',
                                 default_region='us-east-1', control_bucket='control')
    profile = main.AwsConnectionRegion(aws_connection=account, aws_region='us-east-1',
        control_bucket='control', active=True, s3_addressing_style='auto')
    source = main.Source(name='stats', s3_bucket='dummy', destination_bucket='dummy',
        aws_region='us-east-1', aws_bucket_region='us-east-1', aws_connection=account,
        aws_connection_region=profile, status='DISCOVERING')
    main.freeze_source_endpoint_configuration(source, account)
    session.add(source); session.flush()
    job = main.DiscoveryJob(source_id=source.id, state='RUNNING', is_rediscovery=True)
    session.add(job); session.commit()
    return source, job


def receipt(session, source):
    return session.execute(select(statistics.receipts).where(
        statistics.receipts.c.source_id == source.id)).mappings().one()


def reference(session, source):
    return session.execute(select(func.count(), func.coalesce(func.sum(main.ObjectRecord.size_bytes), 0))
        .where(main.ObjectRecord.source_id == source.id, main.ObjectRecord.is_current_revision.is_(True))).one()


def test_baseline_is_bounded_including_historical_rows_and_resumes_without_recount(session, scan):
    source, job = scan
    # Same key across the page boundary exercises the (key,id) seek tie-break.
    session.bulk_insert_mappings(main.ObjectRecord, [dict(source_id=source.id,
        object_key='same-key', size_bytes=n, storage_class='DEEP_ARCHIVE',
        is_current_revision=n % 3 == 0) for n in range(1203)])
    source.discovery_size_bytes = 999999999  # Never trust legacy non-NULL cache.
    statistics.prepare(session, source, job); session.commit()
    assert statistics.baseline_page(session, source, job, main.ObjectRecord.__table__) is False
    session.commit()
    first = receipt(session, source)
    assert json.loads(first['classes_json'])['DEEP_ARCHIVE'][0] == 167
    # A crash between reading the next page and committing rolls it back.
    statistics.baseline_page(session, source, job, main.ObjectRecord.__table__)
    session.rollback()
    assert receipt(session, source)['cursor_id'] == first['cursor_id']
    statistics.prepare(session, source, job)
    assert statistics.baseline_page(session, source, job, main.ObjectRecord.__table__) is False
    session.commit()
    assert statistics.baseline_page(session, source, job, main.ObjectRecord.__table__) is True
    statistics.finish(session, source, job); session.commit()
    assert (source.discovery_inventory_objects, source.discovery_size_bytes) == reference(session, source)
    assert receipt(session, source)['certified'] is True
    # Subsequent scans reuse the certified vector without enumerating objects.
    statistics.prepare(session, source, SimpleNamespace(id=job.id + 1))
    statements = []
    def record(_c, _cursor, sql, _args, _ctx, _many):
        statements.append(sql)
    event.listen(session.bind, 'before_cursor_execute', record)
    try:
        assert statistics.baseline_page(session, source, SimpleNamespace(id=job.id + 1), main.ObjectRecord.__table__)
    finally:
        event.remove(session.bind, 'before_cursor_execute', record)
    assert not any('FROM objects' in sql for sql in statements)


def test_merge_deltas_match_current_database_not_new_s3_size_of_assigned_object(session, scan):
    source, job = scan
    session.add_all([
        main.ObjectRecord(source_id=source.id, object_key='assigned', size_bytes=100,
            storage_class='DEEP_ARCHIVE', state=main.ObjectState.TRANSFERRED),
        main.ObjectRecord(source_id=source.id, object_key='editable', size_bytes=20,
            storage_class='STANDARD'),
    ]); session.commit()
    worker.prepare_discovery_statistics(session, source, job)
    added, updated, changed = main.merge_discovery_rows(session, source, [
        dict(source_id=source.id, object_key='assigned', size_bytes=999, storage_class='STANDARD'),
        dict(source_id=source.id, object_key='editable', size_bytes=30, storage_class='DEEP_ARCHIVE'),
        dict(source_id=source.id, object_key='new', size_bytes=7, storage_class='STANDARD')], job)
    assert (added, updated, changed) == (1, 1, 2)
    statistics.finish(session, source, job); session.commit()
    assert (source.discovery_inventory_objects, source.discovery_size_bytes) == (3, 137)
    assert reference(session, source) == (3, 137)
    assert json.loads(source.discovery_storage_classes_json) == [
        dict(storage_class='DEEP_ARCHIVE', objects=2, bytes=130),
        dict(storage_class='STANDARD', objects=1, bytes=7)]


def test_remote_resource_interruption_resumes_same_s3_cursor_and_statistics(session, scan, monkeypatch):
    source, job = scan
    requested = []
    healthy = worker.DISCOVERY_RESOURCE_PROBE.sample
    class S3:
        def list_objects_v2(self, **request):
            token = request.get('ContinuationToken')
            requested.append(token)
            if token is None:
                return dict(Contents=[dict(Key='one', Size=10, StorageClass='DEEP_ARCHIVE')], NextContinuationToken='page-two')
            if len(requested) == 2:
                monkeypatch.setattr(worker.DISCOVERY_RESOURCE_PROBE, 'sample', lambda:
                    host_resources.Snapshot(30 * host_resources.GIB, host_resources.GIB, 0, 0))
            return dict(Contents=[dict(Key='two', Size=20, StorageClass='DEEP_ARCHIVE')])
    monkeypatch.setattr(worker, 'aws_clients', lambda *_a, **_kw: (S3(), None, None))
    monkeypatch.setattr(worker, 'reported_bucket_region', lambda *_a: 'us-east-1')
    monkeypatch.setattr(worker, 'event', lambda *_a, **_kw: None)
    monkeypatch.setattr(worker, 'discovery_progress_hint', lambda *_a: 0)
    monkeypatch.setattr(worker, 'refresh_source_inventory_size_cache', lambda *_a:
        pytest.fail('No completion aggregate is allowed'))
    with pytest.raises(worker.DiscoveryResourcePause):
        worker.remote_discover(session, source, SimpleNamespace(task_lease_seconds=300), job)
    session.refresh(source); session.refresh(job)
    assert source.discovery_continuation_token == 'page-two'
    assert json.loads(receipt(session, source)['classes_json']) == {'DEEP_ARCHIVE': [1, 10]}
    assert job.state == 'READY' and reference(session, source) == (1, 10)
    job.state = 'RUNNING'; session.commit()
    monkeypatch.setattr(worker.DISCOVERY_RESOURCE_PROBE, 'sample', healthy)
    worker.remote_discover(session, source, SimpleNamespace(task_lease_seconds=300), job)
    assert requested == [None, 'page-two', 'page-two']
    assert job.state == 'SUCCEEDED'
    assert (source.discovery_inventory_objects, source.discovery_size_bytes) == (2, 30)
    assert source.discovery_continuation_token is None


def test_remote_region_hold_resumes_at_committed_page_without_relisting(session, scan, monkeypatch):
    source, job = scan
    requested = []
    profile_id = source.aws_connection_region_id
    class S3:
        def list_objects_v2(self, **request):
            token = request.get('ContinuationToken')
            requested.append(token)
            if token is None:
                with Session(session.bind) as other:
                    other.get(main.AwsConnectionRegion, profile_id).active = False
                    other.commit()
                return dict(Contents=[dict(Key='one', Size=10)], NextContinuationToken='page-two')
            return dict(Contents=[dict(Key='two', Size=20)])
    monkeypatch.setattr(worker, 'aws_clients', lambda *_a, **_kw: (S3(), None, None))
    monkeypatch.setattr(worker, 'reported_bucket_region', lambda *_a: 'us-east-1')
    monkeypatch.setattr(worker, 'event', lambda *_a, **_kw: None)
    monkeypatch.setattr(worker, 'discovery_progress_hint', lambda *_a: 0)
    with pytest.raises(worker.DiscoveryMaintenancePause):
        worker.remote_discover(session, source, SimpleNamespace(task_lease_seconds=300), job)
    session.refresh(source); session.refresh(job)
    assert source.discovery_continuation_token == 'page-two'
    assert job.state == 'READY' and job.error == 'REGION_ALIGNMENT_REQUIRED'
    assert reference(session, source) == (1, 10) and requested == [None]
    with Session(session.bind) as other:
        other.get(main.AwsConnectionRegion, profile_id).active = True
        other.commit()
    job.state = 'RUNNING'; session.commit()
    worker.remote_discover(session, source, SimpleNamespace(task_lease_seconds=300), job)
    assert requested == [None, 'page-two'] and job.state == 'SUCCEEDED' and job.error is None
    assert reference(session, source) == (2, 30)


@pytest.mark.parametrize('change', ['worker', 'attempt', 'lease'])
def test_region_hold_never_releases_discovery_owned_by_another_worker(session, scan, change):
    source, job = scan
    job.worker_id = 'first-worker'; job.attempts = 2; session.commit()
    job_id = job.id
    with Session(session.bind) as other:
        current = other.get(main.DiscoveryJob, job_id)
        if change == 'attempt':
            current.attempts += 1
        elif change == 'worker':
            current.worker_id = 'replacement-worker'
        else:
            current.lease_expires_at = main.utcnow()
        other.commit()
    with pytest.raises(worker.DiscoveryJobCancelled):
        worker.release_discovery_for_maintenance(session, job, region_reason='REGION_ALIGNMENT_REQUIRED')
    session.expire_all()
    current = session.get(main.DiscoveryJob, job_id)
    assert current.state == 'RUNNING'
    assert current.worker_id == ('replacement-worker' if change == 'worker' else 'first-worker')
    assert current.attempts == (3 if change == 'attempt' else 2)
    if change == 'lease': assert current.lease_expires_at is not None


def test_inventory_region_hold_resumes_at_committed_shard(session, scan, monkeypatch):
    source, job = scan
    profile_id = source.aws_connection_region_id
    job.mode = 'S3_INVENTORY_MANIFEST'
    job.inventory_manifest_uri = 's3://control/manifest.json'
    session.commit()
    requested = []
    manifest = json.dumps({'sourceBucket':'dummy', 'fileSchema':'Bucket, Key, Size',
        'files':[{'key':'one.csv'}, {'key':'two.csv'}]}).encode()
    class S3:
        def get_object(self, **request):
            key = request['Key']; requested.append(key)
            if key == 'manifest.json':
                return {'Body': io.BytesIO(manifest)}
            if key == 'one.csv':
                with Session(session.bind) as other:
                    other.get(main.AwsConnectionRegion, profile_id).active = False
                    other.commit()
                return {'Body': io.BytesIO(b'dummy,one,10\n')}
            return {'Body': io.BytesIO(b'dummy,two,20\n')}
    monkeypatch.setattr(worker, 'aws_clients', lambda *_a, **_kw: (S3(), None, None))
    monkeypatch.setattr(worker, 'event', lambda *_a, **_kw: None)
    monkeypatch.setattr(worker, 'discovery_progress_hint', lambda *_a: 0)
    with pytest.raises(worker.DiscoveryMaintenancePause):
        worker.import_s3_inventory_manifest(session, source, SimpleNamespace(task_lease_seconds=300), job)
    session.refresh(source); session.refresh(job)
    assert job.inventory_file_index == 1 and job.state == 'READY'
    assert job.error == 'REGION_ALIGNMENT_REQUIRED' and reference(session, source) == (1, 10)
    assert requested == ['manifest.json', 'one.csv']
    with Session(session.bind) as other:
        other.get(main.AwsConnectionRegion, profile_id).active = True
        other.commit()
    job.state = 'RUNNING'; session.commit()
    worker.import_s3_inventory_manifest(session, source, SimpleNamespace(task_lease_seconds=300), job)
    assert requested == ['manifest.json', 'one.csv', 'manifest.json', 'two.csv']
    assert job.state == 'SUCCEEDED' and job.error is None and reference(session, source) == (2, 30)


def test_independent_writers_rejected_during_hold_then_invalidate_certificate(session, scan):
    source, job = scan
    worker.prepare_discovery_statistics(session, source, job)
    job.state = 'READY'; session.commit()
    with pytest.raises(HTTPException) as error:
        main.import_inventory(source.id, main.InventoryImport(items=[dict(object_key='manual', size_bytes=1)]), session)
    assert error.value.status_code == 409
    session.rollback()
    job.state = 'CANCELLED'; session.commit()
    main.import_inventory(source.id, main.InventoryImport(items=[dict(object_key='manual', size_bytes=1)]), session)
    assert session.execute(select(statistics.receipts)).first() is None


def test_statement_deadlines_and_shutdown_preserve_cursor(session, scan, monkeypatch):
    source, job = scan
    source.discovery_continuation_token = 'durable'
    session.commit()
    worker.ensure_discovery_job_active(session, job)
    if session.bind.dialect.name == 'postgresql':
        assert session.scalar(text('SHOW statement_timeout')) == '5s'
        assert session.scalar(text('SHOW lock_timeout')) == '500ms'
        assert session.scalar(text('SHOW idle_in_transaction_session_timeout')) == '1min'
    monkeypatch.setattr(worker, 'worker_shutdown_requested', lambda: True)
    with pytest.raises(worker.DiscoveryMaintenancePause):
        worker.discovery_wait(session, job, 30)
    session.refresh(source); session.refresh(job)
    assert source.discovery_continuation_token == 'durable' and job.state == 'READY'


def test_baseline_sql_uses_composite_seek_not_offset_or_aggregate(session, scan):
    source, job = scan
    statistics.prepare(session, source, job)
    session.execute(statistics.receipts.update().where(statistics.receipts.c.source_id == source.id)
                    .values(cursor_key='middle', cursor_id=500))
    statements = []
    def record(_c, _cursor, sql, _args, _ctx, _many):
        if 'FROM objects' in sql:
            statements.append(sql)
    event.listen(session.bind, 'before_cursor_execute', record)
    try:
        statistics.baseline_page(session, source, job, main.ObjectRecord.__table__)
    finally:
        event.remove(session.bind, 'before_cursor_execute', record)
    assert len(statements) == 1
    sql = statements[0].lower()
    assert '(objects.object_key, objects.id) >' in sql and 'limit' in sql
    assert 'group by' not in sql and 'sum(' not in sql and 'count(' not in sql
    if session.bind.dialect.name == 'postgresql':
        assert 'offset' not in sql


def test_large_baseline_memory_and_cancellation_at_a_durable_page(session, scan, monkeypatch):
    source, job = scan
    for page in range(20):
        session.bulk_insert_mappings(main.ObjectRecord, [dict(source_id=source.id,
            object_key=f'{page * 1000 + n:08d}', size_bytes=722, storage_class='DEEP_ARCHIVE',
            is_current_revision=(n % 2 == 0)) for n in range(1000)])
        session.commit()
    original = statistics.baseline_page
    page_count = 0
    def pause_on_third_page(*args):
        nonlocal page_count
        page_count += 1
        if page_count == 3:
            # The third page has not been read. The first two are durable.
            monkeypatch.setattr(worker, 'worker_shutdown_requested', lambda: True)
            worker.ensure_discovery_job_active(session, job)
        return original(*args)
    monkeypatch.setattr(statistics, 'baseline_page', pause_on_third_page)
    with pytest.raises(worker.DiscoveryMaintenancePause):
        worker.prepare_discovery_statistics(session, source, job)
    assert json.loads(receipt(session, source)['classes_json']) == {'DEEP_ARCHIVE': [500, 361000]}
    session.refresh(job)
    assert job.state == 'READY'
    job.state = 'RUNNING'; session.commit()
    monkeypatch.setattr(worker, 'worker_shutdown_requested', lambda: False)
    monkeypatch.setattr(statistics, 'baseline_page', original)
    tracemalloc.start()
    try:
        worker.prepare_discovery_statistics(session, source, job)
        _current, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    statistics.finish(session, source, job); session.commit()
    assert (source.discovery_inventory_objects, source.discovery_size_bytes) == (10000, 7220000)
    assert peak < 12 * 1024**2, f'Baseline retained {peak} bytes instead of one physical page'
    if session.bind.dialect.name == 'postgresql':
        session.execute(text('ANALYZE objects'))
        plan = session.scalar(text('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '
            'SELECT id,object_key,is_current_revision,storage_class,size_bytes FROM objects '
            'WHERE source_id=:source AND (object_key,id)>(:key,:identity) '
            'ORDER BY object_key,id LIMIT 500'), dict(source=source.id, key='00019000', identity=0))[0]['Plan']
        leaf = plan['Plans'][0]
        assert leaf['Node Type'] in {'Index Scan', 'Index Only Scan'}
        assert leaf['Actual Rows'] <= 500 and leaf.get('Rows Removed by Filter', 0) == 0


def test_database_timeout_defers_without_losing_committed_receipt(session, scan):
    source, job = scan
    worker.prepare_discovery_statistics(session, source, job)
    before = dict(receipt(session, source))
    @worker.discovery_database_work
    def timed_out(database, _source, _settings, _job):
        if database.bind.dialect.name == 'postgresql':
            database.execute(text("SET LOCAL statement_timeout='50ms'"))
            database.execute(text('SELECT pg_sleep(.2)'))
        else:
            from sqlalchemy.exc import OperationalError
            original = RuntimeError('synthetic statement timeout')
            original.sqlstate = '57014'
            raise OperationalError('test timeout', {}, original)
    with pytest.raises(worker.DiscoveryResourcePause):
        timed_out(session, source, None, job)
    session.refresh(job)
    assert job.state == 'READY' and job.error == 'RESOURCE_PRESSURE_DATABASE'
    assert dict(receipt(session, source)) == before


def test_missing_seek_index_refuses_baseline_instead_of_scanning_or_building(session, scan):
    source, job = scan
    session.execute(text('DROP INDEX ix_objects_source_key_id')); session.commit()
    with pytest.raises(RuntimeError, match='existing .*index'):
        worker.prepare_discovery_statistics(session, source, job)
    assert session.execute(select(statistics.receipts)).first() is None


def test_chunk_wall_deadline_rolls_back_and_preserves_durable_statistics(session, scan):
    source, job = scan
    worker.prepare_discovery_statistics(session, source, job)
    worker.ensure_discovery_job_active(session, job, lock=True)
    session.add(main.ObjectRecord(source_id=source.id, object_key='uncommitted', size_bytes=99))
    session.info['discovery_transaction_clock'] = (session.get_transaction(), worker.time.monotonic() - 16)
    with pytest.raises(worker.DiscoveryResourcePause):
        worker.discovery_chunk_guard(session, job)
    session.refresh(job)
    assert job.state == 'READY' and job.error == 'RESOURCE_PRESSURE_TRANSACTION'
    assert reference(session, source) == (0, 0)
    assert json.loads(receipt(session, source)['classes_json']) == {}


def test_slow_sdk_call_does_not_consume_database_write_chunk_budget(session, scan, monkeypatch):
    source, job = scan
    offset = [0]
    original_clock = worker.time.monotonic
    monkeypatch.setattr(worker.time, 'monotonic', lambda: original_clock() + offset[0])
    class S3:
        def list_objects_v2(self, **_request):
            offset[0] += 20
            return dict(Contents=[dict(Key='slow-network', Size=7, StorageClass='STANDARD')])
    monkeypatch.setattr(worker, 'aws_clients', lambda *_a, **_kw: (S3(), None, None))
    monkeypatch.setattr(worker, 'reported_bucket_region', lambda *_a: 'us-east-1')
    monkeypatch.setattr(worker, 'event', lambda *_a, **_kw: None)
    monkeypatch.setattr(worker, 'discovery_progress_hint', lambda *_a: 0)
    worker.remote_discover(session, source, SimpleNamespace(task_lease_seconds=300), job)
    assert job.state == 'SUCCEEDED'
    assert (source.discovery_inventory_objects, source.discovery_size_bytes) == (1, 7)
