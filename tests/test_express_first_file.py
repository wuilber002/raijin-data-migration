"""First-file checks run against local metadata with both approvals off."""
from io import BytesIO
import json
from types import SimpleNamespace

import pytest
from sqlalchemy import event, select
from sqlalchemy.orm import sessionmaker

from app import express_first_file as check, express_priority, incremental_pipeline, main, real_worker
from test_incremental_pipeline import inventory, session


def test_opaque_source_tags_keep_their_exact_identity():
    from app.express_preparation import source_etag
    for tag in ('AbC-17', 'opaque+/=', 'x' * 128):
        assert source_etag(tag) == source_etag(f'"{tag}"') == tag
    for invalid in (None, 5, '', '""', '"a', 'a"', '"a"b"', 'a b', 'a\n', 'a\x7f', 'é', 'x' * 129):
        assert source_etag(invalid) is None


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


def test_exact_file_uses_literal_key_and_retains_prefix_contract(proposed):
    db, source, record = proposed

    def candidate(data):
        return check.parse_candidate(json.dumps(data).encode())

    legacy = check.inspect_candidate(db, candidate(record))
    assert legacy == check.inspect_candidate(db, candidate(record | dict(selection='PREFIX')))
    exact = record | dict(selection='EXACT_KEY')
    del exact['prefix_uri']
    checked = check.inspect_candidate(db, candidate(exact))
    assert checked['reason'] == 'NEW' and checked['candidate_fingerprint'] != legacy['candidate_fingerprint']
    locator = check.parse_candidate(json.dumps(inventory_locator(exact)).encode(), inventory_only=True)
    assert locator.prefix_uri == record['prefix_uri'] and locator.selection == 'EXACT_KEY'
    encoded = candidate(exact | dict(key='private%2F folder/a+b#file'))
    assert encoded.prefix_uri == 's3://config-bucket/private%252F%20folder/'
    assert check.inspect_candidate(db, encoded)['reason'] == 'NEW'
    root = exact | dict(key='error%2F +Á.parquet')
    assert candidate(root).prefix_uri == 's3://config-bucket/error%252F%20%2B%C3%81.parquet'
    assert check.inspect_candidate(db, candidate(root))['reason'] == 'NEW'
    for invalid in (root | dict(selection='PREFIX', prefix_uri=candidate(root).prefix_uri),
                    root | dict(prefix_uri='s3://config-bucket/error'),
                    root | dict(prefix_uri='s3://config-bucket/')):
        assert not check.inspect_candidate(db, candidate(invalid))['local_checks_passed']
    for change in (dict(key='folder/'), dict(key='/root'), dict(key='private folder/file\n'),
                   dict(prefix_uri='s3://config-bucket/other/')):
        assert not check.inspect_candidate(db, candidate(exact | change))['local_checks_passed']
    for selection in [None, 'file', ['EXACT_KEY']]:
        with pytest.raises(ValueError):
            candidate(exact | dict(selection=selection))
    source.s3_prefix = 'private folder/'
    assert check.inspect_candidate(db, candidate(root))['reason'] == 'ROUTE_OR_SOURCE_UNAVAILABLE'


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


def test_destination_conflict_blocks_new_and_inventory_review(proposed):
    db, source, record = proposed
    source.destination_prefix = record['destination_prefix'] = 'routed'
    candidate = check.parse_candidate(json.dumps(record).encode())
    locator = check.parse_candidate(json.dumps(inventory_locator(record)).encode(), inventory_only=True)
    target = main.resolve_destination_object_key(source, candidate.key)
    alias = main.ObjectRecord(source_id=source.id, object_key='/' + candidate.key,
        destination_object_key=main.resolve_destination_object_key(source, '/' + candidate.key),
        size_bytes=123, storage_class='STANDARD', is_current_revision=False)
    assert alias.destination_object_key == target
    db.add(alias)
    result = check.inspect_candidate(db, candidate)
    assert result['reason'] == 'DESTINATION_CONFLICT'
    assert not result['local_checks_passed'] and 'candidate_fingerprint' not in result
    assert 'private' not in str(result)
    db.add(main.ObjectRecord(source_id=source.id, object_key=candidate.key, destination_object_key=target,
        size_bytes=candidate.size_bytes, etag=candidate.etag, last_modified=candidate.last_modified,
        storage_class='STANDARD'))
    alias.object_key = 'old-key'
    assert check.inspect_candidate(db, candidate)['reason'] == 'DESTINATION_CONFLICT'
    lookup = check.inspect_candidate(db, locator, inventory_only=True)
    assert lookup['reason'] == 'DESTINATION_CONFLICT' and 'inventory_fingerprint' not in lookup
    alias.object_key, alias.destination_object_key = target, ''
    assert check.inspect_candidate(db, candidate)['reason'] == 'DESTINATION_CONFLICT'
    alias.destination_object_key = target + '-different'
    assert check.inspect_candidate(db, candidate)['reason'] == 'AVAILABLE'
    assert check.inspect_candidate(db, locator, inventory_only=True)['reason'] == 'INVENTORY_MATCH'


def test_postgres_destination_conflict_uses_both_exact_indexes(proposed):
    from app.express_preparation import destination_conflict
    db, source, record = proposed
    if db.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL planner evidence')
    db.execute(main.ObjectRecord.__table__.insert(), [
        dict(source_id=source.id, object_key=f'file/{i}', destination_object_key=f'routed/file/{i}',
             size_bytes=10, storage_class='STANDARD') for i in range(4000)])
    conn = db.connection()
    conn.exec_driver_sql('ANALYZE objects')
    probe = select(destination_conflict(source.id, record['key'], 'routed/' + record['key']))
    sql = str(probe.compile(dialect=conn.dialect, compile_kwargs={'literal_binds': True}))
    plan = conn.exec_driver_sql('EXPLAIN (ANALYZE, FORMAT JSON) ' + sql).scalar_one()
    assert 'ix_objects_source_destination_key_id' in str(plan)
    assert 'ix_objects_source_key_id' in str(plan)
    assert 'Seq Scan' not in str(plan)


def test_prior_work_and_identity(proposed):
    db, source, record = proposed
    candidate = check.parse_candidate(json.dumps(record).encode())

    def inspect(expected=None):
        return check.inspect_candidate(db, candidate, expected)

    result = inspect()
    fingerprint = result['candidate_fingerprint']
    alternate = check.parse_candidate(json.dumps(record | dict(
        last_modified='2026-12-22T10:00:00-03:00', etag='private-etag')).encode())
    assert check.inspect_candidate(db, alternate, fingerprint) == result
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
    current.etag = candidate.etag + '"'
    assert inspect()['reason'] == 'REVIEW_REVISION'
    locator = check.parse_candidate(json.dumps(inventory_locator(record)).encode(), inventory_only=True)
    assert check.inspect_candidate(db, locator, inventory_only=True)['reason'] == 'REVIEW_REVISION'
    current.etag = candidate.etag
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


def inventory_locator(record):
    return {k: v for k, v in record.items() if k not in ('storage_class', 'size_bytes', 'etag', 'last_modified')}


def test_inventory_lookup_never_selects_or_approves_a_file(proposed):
    db, source, record = proposed
    locator = inventory_locator(record)
    for data, mode in ((record, True), (locator, False), (locator | {'etag': 'private'}, True),
                       (locator | {'key': ''}, True), (locator | {'extra': True}, True)):
        with pytest.raises(ValueError):
            check.parse_candidate(json.dumps(data).encode(), inventory_only=mode)

    def lookup(**changes):
        value = check.parse_candidate(json.dumps(locator | changes).encode(), inventory_only=True)
        result = check.inspect_candidate(db, value, inventory_only=True)
        assert not result['local_checks_passed'] and not result['pilot_authorized']
        assert not result['preparation_authorized'] and 'candidate_fingerprint' not in result
        assert all(s not in repr(result) for s in ('private', 'target', 'config-bucket'))
        if result['reason'] != 'INVENTORY_MATCH':
            assert result['size_bytes'] is None and 'inventory_fingerprint' not in result
        return result

    assert lookup()['reason'] == 'NOT_IN_INVENTORY'
    candidate = check.parse_candidate(json.dumps(record).encode())
    fields = dict(source_id=source.id, object_key=candidate.key, destination_object_key=candidate.key,
                  storage_class='STANDARD', etag=record['etag'], size_bytes=candidate.size_bytes,
                  last_modified=candidate.last_modified)
    obj = main.ObjectRecord(**fields)
    db.add(obj)
    match = lookup()
    assert match['reason'] == 'INVENTORY_MATCH' and match['size_bytes'] == record['size_bytes']
    fingerprint = match['inventory_fingerprint']
    assert check.inspect_candidate(db, candidate, fingerprint)['reason'] == 'AVAILABLE'
    assert lookup(key='private folder/other')['reason'] == 'NOT_IN_INVENTORY'
    assert lookup(key='outside')['reason'] == 'OUTSIDE_FIRST_FILE_SCOPE'
    assert lookup(destination_prefix='unexpected')['reason'] == 'ROUTE_OR_SOURCE_UNAVAILABLE'
    assert lookup(project_id=999)['reason'] == 'SOURCE_MISMATCH'
    for field, value, reason in (
            ('storage_class', 'GLACIER', 'REVIEW_REVISION'), ('etag', None, 'REVIEW_REVISION'),
            ('is_current_revision', False, 'REVIEW_REVISION'), ('last_modified', None, 'REVIEW_REVISION'),
            ('size_bytes', 42, 'OUTSIDE_FIRST_FILE_SCOPE'), ('destination_checksum', 'private', 'REVIEW_STATE')):
        before = getattr(obj, field)
        setattr(obj, field, value)
        assert lookup()['reason'] == reason
        setattr(obj, field, before)
    obj.etag = candidate.etag = 'replacement'
    assert lookup()['inventory_fingerprint'] != fingerprint
    assert check.inspect_candidate(db, candidate, fingerprint)['reason'] == 'CANDIDATE_CHANGED'
    db.add(main.ObjectRecord(**fields))
    assert lookup()['reason'] == 'REVIEW_REVISION'
    assert not db.scalar(select(main.DiscoveryJob.id)) and not db.scalar(select(main.Wave.id))


def test_destination_ownership_before_first_file(proposed):
    db, source, record = proposed
    candidate = check.parse_candidate(json.dumps(record).encode())
    locator = check.parse_candidate(json.dumps(inventory_locator(record)).encode(), inventory_only=True)
    peer = main.Source(name='historical', s3_bucket='other', aws_region='us-east-1',
                       destination_bucket=source.destination_bucket, archived_at=main.utcnow(),
                       destination_identity_copy=True)
    db.add(peer)
    assert check.inspect_candidate(db, candidate)['reason'] == 'ROUTE_OR_SOURCE_UNAVAILABLE'
    assert check.inspect_candidate(db, locator, inventory_only=True)['reason'] == 'ROUTE_OR_SOURCE_UNAVAILABLE'
    peer.destination_identity_copy = False
    assert check.inspect_candidate(db, candidate)['reason'] == 'NEW'
    source.destination_identity_copy = True
    assert check.inspect_candidate(db, candidate)['reason'] == 'ROUTE_OR_SOURCE_UNAVAILABLE'
    peer.destination_bucket = 'another'
    assert check.inspect_candidate(db, candidate)['reason'] == 'NEW'


def test_destination_ownership_checks_literal_directories_and_bounds(proposed, monkeypatch):
    from app import express_preparation
    db, source, record = proposed
    source.destination_prefix = record['destination_prefix'] = 'data_%'
    candidate = check.parse_candidate(json.dumps(record).encode())
    monkeypatch.setattr(express_preparation, 'MAX_ROUTE_PEERS', 1)
    peer = main.Source(name='sibling', s3_bucket='other', aws_region='us-east-1',
                       destination_bucket=source.destination_bucket, destination_prefix='data_%2')
    db.add(peer)
    assert check.inspect_candidate(db, candidate)['reason'] == 'NEW'
    peer.destination_prefix = ' /data_%/nested/ '
    assert check.inspect_candidate(db, candidate)['reason'] == 'ROUTE_OR_SOURCE_UNAVAILABLE'
    peer.destination_prefix = 'data12'
    assert check.inspect_candidate(db, candidate)['reason'] == 'NEW'
    db.add(main.Source(name='overflow', s3_bucket='another', aws_region='us-east-1',
                       destination_bucket=source.destination_bucket, destination_prefix='sibling'))
    assert check.inspect_candidate(db, candidate)['reason'] == 'ROUTE_OR_SOURCE_UNAVAILABLE'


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


def test_observe_rechecks_exact_source_after_sampling(proposed, monkeypatch, capsys, tmp_path):
    from pathlib import Path
    import subprocess
    import sys
    from zipfile import ZipFile

    from app import express_shadow, runtime_context

    db, source, record = proposed
    if db.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL read-only transaction contract')
    payload = json.dumps(record).encode()
    candidate = check.parse_candidate(payload)
    fingerprint = check.inspect_candidate(db, candidate)['candidate_fingerprint']
    db.commit()
    for module in (express_shadow, runtime_context):
        monkeypatch.setattr(module, 'RAIJIN_BUILD_REVISION', 'a'*40)
        monkeypatch.setattr(module, 'boot_identity', lambda: '12345678-1234-4567-89ab-123456789abc')
    monkeypatch.setattr(main, 'SessionLocal', sessionmaker(bind=db.bind))
    monkeypatch.setattr(main, 'engine', db.bind)
    collect = express_shadow.collect
    polls = []
    statements = []

    def trace(conn, cursor, query, *_):
        statements.append(' '.join(query.lower().split()))

    def sample(engine, count, interval, **kwargs):
        assert (count, interval) == (121, 5)
        assert kwargs == dict(explain=True, candidate_bytes=record['size_bytes'], bound=True)
        polls.append(1)
        # Keep the observer's real grant and budget reads, shortening only the poll loop.
        result = collect(engine, 1, interval, **kwargs)
        if change:
            change()
            db.commit()
        return result

    def observe():
        monkeypatch.setattr(check.sys, 'argv', ['first', '--observe', '--expected-fingerprint', fingerprint])
        monkeypatch.setattr(check.sys, 'stdin', SimpleNamespace(buffer=BytesIO(payload)))
        return check.run()

    monkeypatch.setattr(express_shadow, 'collect', sample)
    change = None
    event.listen(db.bind, 'before_cursor_execute', trace)
    try:
        assert observe() == 0
    finally:
        event.remove(db.bind, 'before_cursor_execute', trace)
    out = capsys.readouterr()
    assert not out.err and not any(v in out.out for v in ('private', fingerprint, 'config-bucket', 'target'))
    assert all(q.startswith(('set ', 'select ')) and 'for update' not in q for q in statements)
    assert sum(' from objects ' in q and 'object_key =' in q for q in statements) == 2
    report = json.loads(out.out)
    measured = report['diagnostics']['candidate_file']
    assert measured['observation_tag'] == express_shadow.observation_tag(fingerprint, record['size_bytes'])
    assert measured['local_review']['state'] == 'NEW'
    assert measured['local_review']['before'] <= report['start'] <= report['end'] <= measured['local_review']['after']

    observer, bundle = tmp_path/'observer.json', tmp_path/'bundle.zip'
    with ZipFile(bundle, 'w') as archive:
        archive.writestr('runtime.json', json.dumps(dict(build_revision=report['build_revision'],
            boot_id=report['boot_id'], express_pilot_enabled=False, express_preparation_enabled=False,
            express_grants=report['express_grants']['end'])))
    script = Path(__file__).resolve().parents[1]/'scripts/express-pilot-evidence.py'

    def review():
        observer.write_text(json.dumps(report))
        return subprocess.run([sys.executable, str(script), str(observer), str(bundle), '--express-only'],
                              capture_output=True, text=True)

    reviewed = review()
    assert reviewed.returncode == 0, reviewed.stderr
    evidence = json.loads(reviewed.stdout)
    assert evidence['observer']['candidate_file']['local_review'] == measured['local_review']
    assert not evidence['pilot_authorized'] and 'SHORT_OBSERVER_SAMPLE' in evidence['observer']['gaps']
    assert measured['observation_tag'] not in reviewed.stdout
    original = measured['local_review']
    for invalid in (dict(original, before='2099-01-01T00:00:00Z'), dict(original, state='BLOCKED'),
                    dict(original, key='private')):
        measured['local_review'] = invalid
        rejected = review()
        assert rejected.returncode == 2 and 'private' not in rejected.stdout + rejected.stderr

    def add_inventory():
        db.add(main.ObjectRecord(source_id=source.id, object_key=candidate.key,
            destination_object_key=candidate.key, size_bytes=candidate.size_bytes, storage_class='STANDARD',
            last_modified=candidate.last_modified, etag=candidate.etag))

    for change in (add_inventory, lambda: setattr(source, 'continuous_transfer_drain_requested', True),
                   None):
        assert observe() == 1
        output = capsys.readouterr()
        assert not output.out and output.err and 'private' not in output.err
    assert len(polls) == 3  # The last run was already draining at the first check.

    source.continuous_transfer_drain_requested = False
    db.commit()
    change = None
    monkeypatch.setattr(check.sys, 'argv', ['first', '--source-id', str(source.id), '--observe'])
    monkeypatch.setattr(check.sys, 'stdin', SimpleNamespace(buffer=BytesIO(candidate.key.encode())))
    assert check.run() == 0
    output = capsys.readouterr()
    assert 'private' not in output.out and not output.err
    assert json.loads(output.out)['diagnostics']['candidate_file']['local_review']['state'] == 'AVAILABLE'
    obj = db.scalar(select(main.ObjectRecord).where(main.ObjectRecord.object_key == candidate.key))
    change = lambda: setattr(obj, 'etag', 'changed')
    monkeypatch.setattr(check.sys, 'stdin', SimpleNamespace(buffer=BytesIO(candidate.key.encode())))
    assert check.run() == 1
    output = capsys.readouterr()
    assert not output.out and 'changed' in output.err and 'private' not in output.err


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
        locator = json.dumps(inventory_locator(record)).encode()
        code, absent = cli(locator, '--inventory-only')
        assert code == 1 and absent['reason'] == 'NOT_IN_INVENTORY'
        proposal = check.parse_candidate(payload)
        db.add(main.ObjectRecord(source_id=source.id, object_key=proposal.key,
            destination_object_key=proposal.key, size_bytes=proposal.size_bytes, storage_class='STANDARD',
            last_modified=proposal.last_modified, etag=proposal.etag))
        db.commit()
        code, match = cli(locator, '--inventory-only')
        assert code == 0 and match['reason'] == 'INVENTORY_MATCH'
        reads = [q for q in statements if ' from objects ' in q]
        assert len(reads) == 3
        assert 'object_key =' in reads[0] and 'limit' in reads[0]
        assert 'metadata_json' not in reads[0] and 'tags_json' not in reads[0]
        assert all('objects.id in (' in query for query in reads[1:])
        assert match['inventory_fingerprint'] == report['candidate_fingerprint']
        with pytest.raises(ValueError):
            express_shadow.checked_candidate(json.dumps(match).encode())
        code, verified = cli(payload, '--expected-fingerprint', match['inventory_fingerprint'])
        assert code == 0 and verified['reason'] == 'AVAILABLE'
        assert express_shadow.checked_candidate(json.dumps(verified).encode()) == (size, tag)
        source_args = ('--source-id', str(record['source_id']))
        code, direct = cli(record['key'].encode() + b'\n', *source_args)
        assert code == 0 and direct['reason'] == 'AVAILABLE'
        assert direct['candidate_fingerprint'] != match['inventory_fingerprint']
        code, exact = cli(json.dumps(record | dict(selection='EXACT_KEY')).encode())
        assert code == 0 and exact['candidate_fingerprint'] == direct['candidate_fingerprint']
        code, absent = cli(record['key'].encode() + b'.bak', *source_args)
        assert code == 1 and absent['reason'] == 'NOT_IN_INVENTORY'
        for invalid in [payload[:-1] + b',"key":"private"}', payload + b' ' * 16385,
                        json.dumps(record | dict(last_modified='2026-12-22T14:00:00+00:60')).encode(),
                        json.dumps(record | dict(etag='"private-etag')).encode(),
                        payload.replace(b'STANDARD', b'GLACIER'), payload.replace(b'00Z', b'00')]:
            with pytest.raises(SystemExit) as rejected:
                cli(invalid)
            assert rejected.value.code == 2 and not statements
            out, err = capsys.readouterr()
            assert not out and 'private' not in err
    finally:
        event.remove(db.bind, 'before_cursor_execute', capture)
