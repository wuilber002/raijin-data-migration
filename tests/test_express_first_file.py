"""First-file checks run against local metadata with both approvals off."""
from io import BytesIO
import json
from types import SimpleNamespace

import pytest
from sqlalchemy import event, select
from sqlalchemy.orm import sessionmaker

from app import express_first_file as check, express_priority, incremental_pipeline, main, real_worker
from test_incremental_pipeline import inventory, session


@pytest.fixture
def proposed(inventory, monkeypatch):
    db, source, _ = inventory
    source.migration_project = main.MigrationProject(name='review')
    db.commit()
    monkeypatch.setattr(real_worker, 'aws_clients', lambda *_: pytest.fail('No provider calls'))
    return db, source, dict(project_id=source.migration_project_id, source_id=source.id,
        bucket=source.s3_bucket, prefix_uri='s3://config-bucket/private%20folder/',
        key='private folder/first', storage_class='STANDARD', etag='"private-etag"',
        size_bytes=50_000_000_000, last_modified='2026-12-22T13:00:00Z',
        destination_bucket='target', destination_prefix='')


def test_first_file_scope_and_source_checks(proposed, monkeypatch):
    db, source, record = proposed

    def inspect(**override):
        candidate = check.parse_candidate(json.dumps(record | override).encode())
        return check.inspect_candidate(db, candidate)['reason']
    assert inspect() == 'NEW'
    assert inspect(project_id=999) == inspect(bucket='other') == 'SOURCE_MISMATCH'
    assert inspect(destination_prefix='elsewhere') == 'ROUTE_OR_SOURCE_UNAVAILABLE'
    assert inspect(key='another/file') == inspect(size_bytes=64) == 'OUTSIDE_FIRST_FILE_SCOPE'
    assert inspect(prefix_uri='s3://config-bucket/') == 'ROUTE_OR_SOURCE_UNAVAILABLE'
    source.migration_project.status = 'PAUSED'
    assert inspect() == 'ROUTE_OR_SOURCE_UNAVAILABLE'
    source.migration_project.status = 'CONFIGURED'
    source.continuous_transfer_drain_requested = True
    assert inspect() == 'TRANSFER_DRAIN'
    source.continuous_transfer_drain_requested = False
    source.status = 'DISCOVERY_QUEUED'
    assert inspect() == 'DISCOVERY_BUSY'
    source.status = 'PAUSED'
    assert inspect() == 'SOURCE_PAUSED'
    source.status = 'CONFIGURED'
    run = main.DynamicPipelineRun(source_id=source.id)
    db.add(run)
    assert inspect() == 'PIPELINE_BUSY'
    run.status = 'COMPLETED'
    wave = main.Wave(source_id=source.id, name='other', max_bytes=10**12, restore_days=3, restore_tier='BULK')
    db.add(wave)
    assert inspect() == 'WAVE_BUSY'
    wave.status = 'COMPLETED'
    assert inspect() == 'NEW'
    db.add(main.WaveCreationConfiguration(source_id=source.id, mode=incremental_pipeline.MODE,
        parameters_json=json.dumps({'approved_prefix': 'private folder/sub/'})))
    assert inspect() == 'EXISTING_INCREMENTAL_SCOPE'
    monkeypatch.setattr(express_priority, 'PREPARATION_OPERATOR_APPROVED', True)
    assert inspect() == 'NOT_OBSERVER_BUILD'


def test_prior_work_and_identity(proposed):
    db, source, record = proposed
    candidate = check.parse_candidate(json.dumps(record).encode())

    def inspect(expected=None):
        return check.inspect_candidate(db, candidate, expected)

    result = inspect()
    fingerprint = result['candidate_fingerprint']
    assert not result['pilot_authorized'] and not result['preparation_authorized']
    assert inspect(fingerprint) == result
    candidate.size_bytes += 1
    assert inspect(fingerprint)['reason'] == 'CANDIDATE_CHANGED'
    candidate.size_bytes -= 1
    current = main.ObjectRecord(source_id=source.id, object_key=candidate.key,
        destination_object_key=candidate.key, storage_class='STANDARD', etag=candidate.etag,
        size_bytes=candidate.size_bytes, last_modified=candidate.last_modified)
    db.add(current)
    assert inspect(fingerprint)['reason'] == 'AVAILABLE'
    current.multipart_upload_marker = 'a'*32
    assert inspect()['reason'] == 'REVIEW_STATE'
    current.multipart_upload_marker = None
    current.delivery_integrity_status = 'OCI_ACCEPTED'
    current.delivery_integrity_verified_at = main.utcnow()
    assert inspect()['reason'] == 'DELIVERED'
    current.etag = 'replacement'
    refused = inspect()
    assert refused['reason'] == 'REVIEW_REVISION' and 'candidate_fingerprint' not in refused
    assert not refused['local_checks_passed']
    assert not db.scalar(select(main.DiscoveryJob.id))
    assert not db.scalar(select(main.Wave.id))


def test_first_file_refuses_residual_copy_evidence(proposed):
    db, source, record = proposed
    candidate = check.parse_candidate(json.dumps(record).encode())
    obj = main.ObjectRecord(source_id=source.id, object_key=candidate.key,
        destination_object_key=candidate.key, storage_class='STANDARD', etag=candidate.etag,
        size_bytes=candidate.size_bytes, last_modified=candidate.last_modified,
        source_checksum='from-inventory', checksum_algorithm='SHA256', planned_transfer_seconds=42)
    db.add(obj)
    baseline = check.inspect_candidate(db, candidate)
    assert baseline['reason'] == 'AVAILABLE'
    now = main.utcnow()
    for field, value in (
            ('multipart_updated_at', now), ('transfer_progress_at', now), ('restored_at', now),
            ('transfer_elapsed_seconds', 3), ('transfer_rate_mbps', 1),
            ('destination_checksum', 'private-receipt'), ('integrity_verified_at', now),
            ('delivery_integrity_algorithm', 'SHA256_MULTIPART')):
        previous = getattr(obj, field)
        setattr(obj, field, value)
        result = check.inspect_candidate(db, candidate, baseline['candidate_fingerprint'])
        assert result['reason'] == 'REVIEW_STATE' and not result['local_checks_passed'], field
        assert 'candidate_fingerprint' not in result and 'private' not in repr(result)
        assert getattr(obj, field) == value
        setattr(obj, field, previous)
    assert check.inspect_candidate(db, candidate) == baseline


def test_first_file_rechecks_local_route_and_blockers(proposed, monkeypatch):
    from app import maintenance
    db, source, record = proposed
    candidate = check.parse_candidate(json.dumps(record).encode())

    def reason():
        return check.inspect_candidate(db, candidate)['reason']

    db.execute(maintenance.control.update().values(active=True))
    assert reason() == 'MAINTENANCE_OR_UNKNOWN'
    db.execute(maintenance.control.update().values(active=False))
    with monkeypatch.context() as patch:
        patch.setattr(main.aws_auth_blocker, 'is_blocked', lambda *_: True)
        assert reason() == 'ROUTE_OR_SOURCE_UNAVAILABLE'
    conflict = main.Source(name='elsewhere', s3_bucket='other', aws_region='us-east-1',
                           destination_bucket=source.destination_bucket)
    db.add(conflict)
    assert reason() == 'ROUTE_OR_SOURCE_UNAVAILABLE'
    conflict.destination_bucket = 'elsewhere'
    conflict.s3_bucket = source.s3_bucket
    assert reason() == 'ROUTE_OR_SOURCE_UNAVAILABLE'
    conflict.s3_bucket = 'other'
    db.add(main.DynamicPipelineRun(source_id=conflict.id))
    assert reason() == 'NEW'
    db.get(main.RuntimeSettings, 1).continuous_transfer_drain_requested = True
    assert reason() == 'TRANSFER_DRAIN'


def test_preflight_cli_is_read_only_and_redacted(proposed, monkeypatch, capsys):
    from app import express_shadow, runtime_context
    db, source, record = proposed
    if db.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL read-only transaction contract')
    monkeypatch.setattr(main, 'SessionLocal', sessionmaker(bind=db.bind))
    for module in (express_shadow, runtime_context):
        monkeypatch.setattr(module, 'RAIJIN_BUILD_REVISION', 'a'*40)
        monkeypatch.setattr(module, 'boot_identity', lambda: 'test-boot')
    statements = []

    def capture(conn, cursor, query, *_):
        statements.append(' '.join(query.lower().split()))

    def cli(payload, *args):
        monkeypatch.setattr(check.sys, 'argv', ['express_first_file', *args])
        monkeypatch.setattr(check.sys, 'stdin', SimpleNamespace(buffer=BytesIO(payload)))
        statements.clear()
        code = check.run()
        out, err = capsys.readouterr()
        assert not err and all(value not in out for value in ('private', 'config-bucket', 'target'))
        assert statements[0] == 'set transaction isolation level repeatable read read only'
        assert all(q.startswith('select ') and 'for update' not in q for q in statements[1:])
        assert len(statements) <= 24
        return code, json.loads(out)

    event.listen(db.bind, 'before_cursor_execute', capture)
    try:
        payload = json.dumps(record).encode()
        code, report = cli(payload)
        assert code == 0 and report['reason'] == 'NEW' and report['captured_at']
        assert not report['pilot_authorized'] and not report['preparation_authorized']
        size, tag = express_shadow.checked_candidate(json.dumps(report).encode())
        assert size == record['size_bytes'] and tag != report['candidate_fingerprint']
        assert len([q for q in statements if ' from objects ' in q]) == 1
        assert any('object_key =' in q and 'limit' in q for q in statements)
        code, changed = cli(payload, '--expected-fingerprint', 'a'*64)
        assert code == 1 and changed['reason'] == 'CANDIDATE_CHANGED'
        for invalid in [payload[:-1] + b',"key":"private"}', payload + b' ' * 16385,
                        payload.replace(b'STANDARD', b'GLACIER'), payload.replace(b'00Z', b'00')]:
            with pytest.raises(SystemExit) as rejected:
                cli(invalid)
            assert rejected.value.code == 2 and not statements
            out, err = capsys.readouterr()
            assert not out and 'private' not in err
    finally:
        event.remove(db.bind, 'before_cursor_execute', capture)
