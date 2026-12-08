"""Five real legacy serializers versus native bounded providers; no cloud."""
import asyncio
import csv
from datetime import datetime, timedelta, timezone
import hashlib
import io
import json
import os
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, delete, event, insert, select, text, update
from sqlalchemy.engine import make_url
from sqlalchemy.orm import Session

from app import main, maintenance, console_export_pg_csv as native
from app import console_export_pg_snapshot as snapshots, console_export_pg_cells as cells

AT = datetime(2026, 12, 6, 11, 12, 13, 123456, tzinfo=timezone.utc)


@pytest.fixture(scope='module')
def csv_database():
    raw = os.getenv('RAIJIN_TEST_POSTGRES_URL')
    if not raw:
        pytest.skip('Set RAIJIN_TEST_POSTGRES_URL for isolated CSV snapshot tests')
    url = make_url(raw)
    assert url.host in {'127.0.0.1', 'localhost'} and url.database == 'maintenance_test'
    schema = 'native_csv_' + uuid4().hex[:12]
    admin = create_engine(url)
    with admin.begin() as connection:
        connection.execute(text(f'CREATE SCHEMA "{schema}"'))
    engine = create_engine(url, connect_args={'options': f'-c search_path={schema}'})
    main.Base.metadata.create_all(engine)
    maintenance.metadata.create_all(engine)
    try:
        yield engine, schema
    finally:
        engine.dispose()
        with admin.begin() as connection:
            connection.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
        admin.dispose()


@pytest.fixture
def data(csv_database):
    engine, schema = csv_database
    assert engine.pool.checkedout() == 0
    with engine.begin() as connection:
        assert connection.execute(select(maintenance.operations.c.id)).first() is None
        # Only this fixture-created schema. Keep the actual model constraints;
        # reset committed business rows without rebuilding hundreds of tables.
        names = ('migration_projects', 'sources', 'objects', 'waves', 'tasks', 'events',
            'source_prefixes', 'dynamic_pipeline_runs', 'wave_recovery_snapshots',
            'maintenance_control', 'maintenance_runs', 'maintenance_participants')
        connection.execute(text('TRUNCATE ' + ','.join(f'"{schema}"."{name}"' for name in names) + ' RESTART IDENTITY CASCADE'))
        maintenance.locked_control(connection)
    with Session(engine) as session, session.begin():
        session.add_all([main.MigrationProject(id=1, name='Project, "é😀"'), main.MigrationProject(id=2, name='outside')])
        session.flush()
        session.add_all([main.Source(id=1, name='source-one', migration_project_id=1, s3_bucket='bucket-one',
            aws_region='us-east-1', destination_bucket='oci-one', destination_prefix=' /dest/ \t'),
            main.Source(id=2, name='source-two', migration_project_id=1, s3_bucket='bucket-two',
                aws_region='sa-east-1', s3_prefix=' /legacy/ ', destination_bucket='oci-two'),
            main.Source(id=3, name='outside-source', migration_project_id=2, s3_bucket='outside',
                aws_region='us-west-2', destination_bucket='outside')])
        session.flush()
        session.add_all([main.SourcePrefix(source_id=1, prefix=value) for value in ('/b/', ' a/ \t', '\u2003///c/')])
        session.add_all([main.Wave(id=i, source_id=i, name=f'wave-{i}', max_bytes=1024**4,
            restore_days=7, restore_tier='BULK') for i in (1, 2)])
        session.flush()
        session.add_all([
            main.ObjectRecord(id=1, source_id=1, object_key='a b,+%/汉字😀', size_bytes=2**60 + 7, wave_id=1,
                state='TRANSFERRED', last_modified=AT, delivery_integrity_status='CONFIRMED',
                delivery_integrity_verified_at=AT + timedelta(minutes=1)),
            main.ObjectRecord(id=2, source_id=1, object_key='z,"x\n', destination_object_key='frozen/😀',
                version_id='"v,1"', size_bytes=0, wave_id=1, storage_class='INTELLIGENT_TIERING',
                archive_status='ARCHIVE_ACCESS', metadata_json='{"é":"汉字"}', tags_json='{"a":"b"}'),
            main.ObjectRecord(id=3, source_id=1, object_key='old', size_bytes=123, wave_id=1,
                is_current_revision=False, version_id='old-version'),
            main.ObjectRecord(id=4, source_id=2, object_key='other', size_bytes=42, wave_id=2, version_id='v2'),
            main.ObjectRecord(id=5, source_id=3, object_key='outside', size_bytes=555),
        ])
        session.add_all([
            main.Task(id=2**53 + 7, wave_id=1, kind='TRANSFER_CONTINUOUS', state='READY',
                available_at=AT, error='error,"é"\nline'),
            main.Task(id=2**53 + 8, wave_id=2, kind='POLL_RESTORE', state='FAILED', attempts=3,
                available_at=AT + timedelta(seconds=1), lease_expires_at=AT, worker_id='raiju'),
        ])
        session.add_all([
            main.Event(id=2**53 + 1, source_id=1, wave_id=1, kind='NORMAL', message='first', created_at=AT),
            main.Event(id=2**53 + 2, source_id=None, wave_id=2, kind='FALLBACK', message='wave source', created_at=AT),
            main.Event(id=2**53 + 3, source_id=3, wave_id=1, kind='EXPLICIT', message='direct source wins', created_at=AT),
            main.Event(id=2**53 + 4, kind='GLOBAL', message='no source,"汉字"\n', created_at=AT + timedelta(seconds=1)),
        ])
    yield SimpleNamespace(engine=engine)
    assert engine.pool.checkedout() == 0
    with engine.connect() as connection:
        assert connection.execute(select(maintenance.operations.c.id)).first() is None


def legacy(data, kind, scope):
    with Session(data.engine) as session:
        if kind == 'source-inventory':
            # Frozen original serializer is a golden reference, not an HTTP
            # request. The direct route now deliberately refuses oversized
            # cells and new builds in maintenance; the native producer must
            # still preserve arbitrary legacy bytes in both cases.
            output = io.StringIO()
            writer = csv.writer(output, lineterminator='\n')
            writer.writerow(['object_key', 'destination_object_key', 'version_id', 'size_bytes',
                'etag', 'storage_class', 'archive_status', 'last_modified', 'state',
                'delivery_evidence', 'delivery_evidence_at', 'wave_id', 'metadata_json', 'tags_json'])
            for obj in session.scalars(select(main.ObjectRecord).where(
                    main.ObjectRecord.source_id == scope,
                    main.ObjectRecord.is_current_revision.is_(True)).order_by(main.ObjectRecord.object_key)):
                writer.writerow([obj.object_key, main.object_destination_key(obj), obj.version_id or '',
                    obj.size_bytes, obj.etag or '', obj.storage_class or '', obj.archive_status or '',
                    obj.last_modified.isoformat() if obj.last_modified else '', obj.state,
                    obj.delivery_integrity_status or '',
                    obj.delivery_integrity_verified_at.isoformat() if obj.delivery_integrity_verified_at else '',
                    obj.wave_id or '', obj.metadata_json, obj.tags_json])
            return output.getvalue().encode('utf-8')
        # Explicit internal reference, never a public query parameter. Keep
        # comparing the original serializer rather than its new landing URL.
        session.info['console_projection_validation']=True
        response = {
            'source-inventory': lambda: main.export_inventory(scope, session),
            'project-inventory': lambda: main.export_migration_project_inventory(scope, session),
            'wave-manifest': lambda: main.wave_manifest(scope, session),
            'tasks': lambda: main.export_tasks(session),
            'events': lambda: main.export_events(session),
        }[kind]()
    async def body():
        return b''.join([part.encode('utf-8') if isinstance(part, str) else part async for part in response.body_iterator])
    return asyncio.run(body())


def produced(snapshot, kind, scope):
    stream = native.Stream(snapshot, kind, scope)
    parts = list(stream.chunks())
    assert stream.complete
    assert stream.rows == sum(part.rows for part in parts)
    assert stream.size_bytes == sum(len(part.body) for part in parts)
    assert all(0 < len(part.body) <= native.CHUNK_BYTES for part in parts)
    return b''.join(part.body for part in parts), stream


@pytest.mark.parametrize('kind,scope,rows', [
    ('source-inventory', 1, 2), ('project-inventory', 1, 3), ('wave-manifest', 1, 3),
    ('tasks', 0, 2), ('events', 0, 4),
])
def test_all_five_providers_match_actual_legacy_bytes_and_counts(data, kind, scope, rows):
    expected = legacy(data, kind, scope)
    with snapshots.Snapshot(data.engine, limits=snapshots.Limits(batch_rows=1)) as snapshot:
        body, stream = produced(snapshot, kind, scope)
        assert body == expected and stream.rows == rows
    assert snapshot.acknowledged


def test_source_and_project_exclude_old_revisions_but_manifest_keeps_them(data):
    with snapshots.Snapshot(data.engine) as snapshot:
        inventory, _ = produced(snapshot, 'source-inventory', 1)
        manifest, _ = produced(snapshot, 'wave-manifest', 1)
    assert b'old-version' not in inventory and b'old-version' in manifest
    assert b'frozen/' in inventory and b'%E6%B1%89%E5%AD%97' in manifest


@pytest.mark.parametrize('kind,scope', [('source-inventory', 1), ('project-inventory', 1), ('wave-manifest', 1), ('tasks', 0), ('events', 0)])
def test_concurrent_original_and_routing_changes_do_not_mix_snapshots(data, kind, scope):
    expected = legacy(data, kind, scope)
    with snapshots.Snapshot(data.engine, limits=snapshots.Limits(batch_rows=1)) as snapshot:
        with data.engine.begin() as writer:
            writer.execute(update(main.ObjectRecord).values(metadata_json='changed', destination_object_key='rerouted'))
            writer.execute(update(main.Source).values(destination_prefix='changed'))
            writer.execute(update(main.Source).where(main.Source.id == 1).values(name='new-source-name'))
            writer.execute(update(main.SourcePrefix).values(prefix=main.SourcePrefix.prefix + 'new/'))
            writer.execute(update(main.MigrationProject).where(main.MigrationProject.id == 1).values(name='new-project'))
            writer.execute(update(main.Task).values(error='changed'))
            writer.execute(update(main.Event).values(message='changed'))
        assert produced(snapshot, kind, scope)[0] == expected


def test_ordinary_thousand_row_export_uses_one_bounded_object_cursor_not_cell_queries(data, monkeypatch):
    with data.engine.begin() as connection:
        connection.execute(insert(main.ObjectRecord), [dict(id=100 + i, source_id=1,
            object_key=f'ordinary/{i:05d}', size_bytes=i) for i in range(1000)])
    def forbidden(*_args, **_kwargs):
        pytest.fail('Normal inline rows performed an overflow-cell query')
    monkeypatch.setattr(cells, 'prepare', forbidden)
    calls = []
    def query(_connection, _cursor, statement, *_args):
        normalized = ' '.join(statement.lower().split())
        if ' from objects ' in normalized:
            calls.append(normalized)
    event.listen(data.engine, 'before_cursor_execute', query)
    try:
        with snapshots.Snapshot(data.engine) as snapshot:
            _body, stream = produced(snapshot, 'source-inventory', 1)
            assert stream.rows == 1002
    finally:
        event.remove(data.engine, 'before_cursor_execute', query)
    assert len(calls) == 1
    assert 'substr(objects.metadata_json' in calls[0] and 'substr(objects.tags_json' in calls[0]


@pytest.mark.parametrize('kind,table,field,identity,scope', [
    ('source-inventory', main.ObjectRecord, 'metadata_json', 1, 1),
    ('tasks', main.Task, 'error', 2**53 + 7, 0),
    ('events', main.Event, 'message', 2**53 + 4, 0),
])
def test_large_text_cells_are_fragmented_with_exact_legacy_csv_and_no_complete_text_projection(data, kind, table, field, identity, scope):
    value = json.dumps({'large': '😀汉字,"\n' * 60000}, ensure_ascii=False)
    with data.engine.begin() as connection:
        connection.execute(update(table).where(table.id == identity).values(**{field: value}))
    expected = hashlib.sha256(legacy(data, kind, scope)).digest()
    with snapshots.Snapshot(data.engine) as snapshot:
        stream = native.Stream(snapshot, kind, scope)
        digest, count = hashlib.sha256(), 0
        for part in stream.chunks():
            assert len(part.body) <= native.CHUNK_BYTES
            digest.update(part.body)
            count += 1
        assert stream.complete and stream.size_bytes > 500000 and count > 30
        assert digest.digest() == expected


@pytest.mark.parametrize('saved', ['', 'bucket,key\n', 'bucket,"key\nline",v\r\nbucket,other,v',
    'bucket,"' + ('😀,""\n' * 10000) + '"\n'])
def test_preserved_manifest_is_streamed_unchanged_not_rebuilt_from_live_objects(data, saved):
    with Session(data.engine) as session, session.begin():
        run = main.DynamicPipelineRun(source_id=1)
        session.add(run)
        session.flush()
        session.add(main.WaveRecoverySnapshot(wave_id=1, successor_run_id=run.id,
            report_json='{}', objects_json='[]', manifest_csv=saved))
    with snapshots.Snapshot(data.engine) as snapshot:
        body, stream = produced(snapshot, 'wave-manifest', 1)
    assert body == saved.encode('utf-8') == legacy(data, 'wave-manifest', 1)
    assert stream.rows == len(list(csv.reader(io.StringIO(saved, newline=''))))


def test_project_prefixes_are_normalized_sorted_and_deduplicated_like_legacy(data):
    with Session(data.engine) as session, session.begin():
        session.add(main.SourcePrefix(source_id=1, prefix='a/'))
        session.add(main.SourcePrefix(source_id=1, prefix='\u2009///d/\u2009'))
    expected = legacy(data, 'project-inventory', 1)
    with snapshots.Snapshot(data.engine) as snapshot:
        body, _ = produced(snapshot, 'project-inventory', 1)
    assert body == expected
    assert b'a/;b/;c/;d/' in body and b'legacy/' in body


@pytest.mark.parametrize('prefix', ['a/child/', '', '/b/nested/'])
def test_invalid_overlapping_prefixes_are_not_silently_serialized(data, prefix):
    with Session(data.engine) as session, session.begin():
        session.add(main.SourcePrefix(source_id=1, prefix=prefix))
    with snapshots.Snapshot(data.engine) as snapshot:
        with pytest.raises(snapshots.Unavailable, match='SOURCE_PREFIXES_INVALID'):
            list(native.Stream(snapshot, 'project-inventory', 1).chunks())


@pytest.mark.parametrize('kind,scope,code', [('source-inventory', 999, 'SOURCE'), ('project-inventory', 999, 'PROJECT'), ('wave-manifest', 999, 'WAVE')])
def test_deleted_scope_cannot_be_reported_as_a_successful_empty_export(data, kind, scope, code):
    with snapshots.Snapshot(data.engine) as snapshot:
        stream = native.Stream(snapshot, kind, scope)
        with pytest.raises(snapshots.Unavailable, match='EXPORT_' + code + '_NOT_FOUND'):
            list(stream.chunks())
        assert not stream.complete


def test_cancellation_does_not_certify_eof_and_releases_server_cursor(data):
    with snapshots.Snapshot(data.engine) as snapshot:
        stream = native.Stream(snapshot, 'source-inventory', 1)
        iterator = stream.chunks()
        next(iterator)  # header
        next(iterator)  # first row
        iterator.close()
        assert not stream.complete
        assert list(snapshot.batches(select(main.Source.id)))
        with pytest.raises(snapshots.Unavailable, match='CSV_SINGLE_USE'):
            list(stream.chunks())


def test_read_projection_matches_actual_orm_types_and_never_installs_a_schema():
    models = (main.MigrationProject, main.Source, main.SourcePrefix, main.ObjectRecord,
        main.Wave, main.WaveRecoverySnapshot, main.Task, main.Event)
    actual = {model.__tablename__: model.__table__ for model in models}
    for table in native.TABLES.values():
        for column in table.c:
            expected = actual[table.name].c[column.name].type
            assert type(column.type) is type(expected)
            assert getattr(column.type, 'length', None) == getattr(expected, 'length', None)
            assert getattr(column.type, 'timezone', None) == getattr(expected, 'timezone', None)


def test_provider_import_does_not_bootstrap_web_app_database_or_cloud_sdks():
    import subprocess
    import sys
    command = 'import sys; import app.console_export_pg_csv; assert "app.main" not in sys.modules; assert "oci" not in sys.modules; assert "boto3" not in sys.modules'
    result = subprocess.run([sys.executable, '-c', command], env=dict(os.environ, DATABASE_URL='not-a-database-url'),
        capture_output=True, text=True, timeout=10)
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize('kind,scope', [('unknown', 1), ('source-inventory', 0),
    ('project-inventory', -1), ('wave-manifest', 2**63), ('events', 1),
    ('tasks', True), ('tasks', '0'), (None, 1)])
def test_invalid_scopes_fail_before_accessing_any_snapshot(kind, scope):
    with pytest.raises(snapshots.Unavailable, match='EXPORT_CSV_SCOPE_INVALID'):
        native.Stream(object(), kind, scope)


def test_large_project_prefix_list_uses_fragment_transport_and_matches_legacy(data, monkeypatch):
    with data.engine.begin() as connection:
        connection.execute(delete(main.SourcePrefix).where(main.SourcePrefix.source_id == 1))
        connection.execute(insert(main.SourcePrefix), [dict(source_id=1, prefix=f'p{i:05d}/') for i in range(700)])
    expected = legacy(data, 'project-inventory', 1)
    prepare, sizes = cells.prepare, []
    def observed(*args, **kwargs):
        cell = prepare(*args, **kwargs)
        sizes.append(cell.size_bytes)
        return cell
    monkeypatch.setattr(cells, 'prepare', observed)
    with snapshots.Snapshot(data.engine) as snapshot:
        body, stream = produced(snapshot, 'project-inventory', 1)
    assert body == expected and stream.rows == 3
    assert any(size > native.INLINE_CHARS for size in sizes)


@pytest.mark.parametrize('kind,scope', [('source-inventory', 1), ('project-inventory', 1),
    ('wave-manifest', 1), ('tasks', 0), ('events', 0)])
def test_empty_existing_scopes_preserve_headers_and_true_eof(data, kind, scope):
    with data.engine.begin() as connection:
        for table in (main.Event, main.Task, main.ObjectRecord):
            connection.execute(delete(table))
    expected = legacy(data, kind, scope)
    with snapshots.Snapshot(data.engine) as snapshot:
        body, stream = produced(snapshot, kind, scope)
    assert body == expected and stream.rows == 0 and stream.complete
    assert bool(body) == (kind != 'wave-manifest')


def test_all_real_csv_providers_publish_through_native_attempts_and_shared_signed_parts(data, tmp_path):
    from dataclasses import replace
    from app import console_export_jobs as jobs, console_export_resources as resources
    from app import console_export_runtime as runtime, console_export_store as files
    from app import console_export_pg_attempts as attempts
    from test_console_export_pg_attempts import publish
    jobs.metadata.create_all(data.engine)
    resources.metadata.create_all(data.engine)
    store = files.Store(tmp_path / 'csv-provider-signed')
    store.initialize()
    store.bind_identity('e' * 32)
    config = runtime.Config(store, 'a' * 64, 'd' * 32, 'e' * 32)
    with data.engine.begin() as connection:
        attempts.install(connection)
        resources.configure(connection, tenant='csv-provider-tests', binding=config.binding, enabled=True,
            policy=replace(resources.Policy(min_free_bytes=1), global_jobs=8, owner_jobs=8))
    for kind in sorted(native.point.KINDS):
        scope = 0 if kind in {'tasks', 'events'} else 1
        expected = legacy(data, kind, scope)
        with data.engine.begin() as connection:
            job = resources.request(connection, binding=config.binding, owner=7, kind=kind, scope=scope,
                request_key=uuid4().hex, byte_limit=4 * files.PART_BYTES, input_limit=attempts.META_BYTES,
                retention_seconds=3600)
            attempts.enroll(connection, job['job_id'], config)
        with data.engine.begin() as connection:
            participant = attempts.begin(connection, job['job_id'], config)
        service = SimpleNamespace(engine=data.engine, identity=job['job_id'], config=config, store=store)
        with snapshots.Snapshot(data.engine, participant=participant) as snapshot:
            body, stream = produced(snapshot, kind, scope)
            assert body == expected
            if body:
                publish(service, participant, body, rows=stream.rows)
            with data.engine.begin() as connection:
                ready = participant.finish(connection, rows=stream.rows, size_bytes=stream.size_bytes, config=config)
        assert ready['state'] == 'READY' and ready['point']['protocol'] == 2
        assert b''.join(jobs.output(data.engine, store, ready, signing_key=config.signing_key,
            signing_generation=config.signing_generation)) == expected
