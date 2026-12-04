"""Unified durable parent reads, still without family promotion/registration."""

import asyncio
from datetime import timedelta
import hashlib
import json

import pytest
from fastapi import HTTPException
from sqlalchemy import delete, event, select, text, update
from sqlalchemy.orm import Session, sessionmaker

from app import main, console_read_models as rm, console_read_panels as panels
from app import console_wave_report_frames as frames, console_wave_report_publication as publication
from app import console_archive_index as archive, console_recovery_fragments as fragments
from app import console_report_page_tokens as tokens
from test_console_wave_report_frames import model, group_model, evidence_model, session, isolated_root_lock, finish
from test_console_archive_index import captured, indexed
from test_console_batch_driver import isolated_database_advisory_key


def enable_reader_for_test(engine, *, enabled=True):
    # No public CLI can yet promote this family: independent whole-family
    # comparison remains mandatory. This flag exercises only the HTTP adapter.
    with engine.begin() as connection:
        current = rm.state(connection)
        rm._upsert(connection, rm.routes, dict(tenant_id=rm.route_owner(current), route='wave-report', scope_id=1,
            enabled=enabled, verified_version=current['version'], verified_at=rm.now()),
            ('tenant_id', 'route', 'scope_id'), ('enabled', 'verified_version', 'verified_at'))


def read(engine):
    with engine.connect() as connection:
        return publication.payload(connection, rm.state(connection), 1)


def finish_reports(engine):
    # Deterministic dependency-retry clock for the combined producer fixture.
    # Unlike the old current-only helper, ArchivePending is expected while a
    # replaced immutable index reaches its final publication boundary.
    for _ in range(240):
        step = rm.consume(engine, batch_size=40, budget_seconds=30)
        assert step['processed']+step['inventory_processed'] <= 40
        with engine.begin() as connection:
            current = rm.state(connection)
            for table in (archive.jobs, rm.failure_groups.jobs):
                errors = list(connection.scalars(select(table.c.error_code).where(table.c.failures > 0)))
                assert set(errors) <= {'ProjectionUnavailable', 'ArchivePending'}, errors
                connection.execute(update(table).where(table.c.failures > 0).values(retry_at=None))
            if (not archive.pending(connection, current) and not rm.failure_groups.pending(connection, current)
                    and not rm.capture_namespace.pending(connection, current['tenant_id'])):
                return
    pytest.fail('Combined current/saved report publication did not settle')


def enable_saved(value):
    rm.report_vectors.configure_producer(value.engine, enabled=True)
    for _ in range(80):
        rm.consume(value.engine, batch_size=50, budget_seconds=30)
        with value.engine.connect() as connection:
            intent = rm.report_vectors.head(connection, rm.state(connection)['tenant_id'])
            if intent and intent['active_generation'] and not rm.report_vectors.pending(connection, rm.state(connection), rm.now()): break
    else: pytest.fail('Vectors did not prepare')
    frames.configure(value.engine, enable=True)
    finish_reports(value.engine)


def test_current_route_serves_one_attested_persisted_parent_without_serializer_or_originals(model, monkeypatch):
    finish(model)
    enable_reader_for_test(model)
    def forbidden(*_a, **_k): pytest.fail('GET attempted report calculation or consolidation')
    monkeypatch.setattr(main, '_calculate_wave_report', forbidden)
    monkeypatch.setattr(rm, 'consume', forbidden)
    sql = []
    def record(_c, _cu, statement, *_a): sql.append(' '.join(statement.lower().split()))
    event.listen(model, 'before_cursor_execute', record)
    try:
        with Session(model) as session:
            if model.dialect.name == 'postgresql': session.execute(text('SET TRANSACTION READ ONLY'))
            value = main.wave_report(1, session)
    finally: event.remove(model, 'before_cursor_execute', record)
    assert value['objects'] == 2 and value['report_publication']['kind'] == 'CURRENT'
    assert value['report_publication']['source_version'] == value['data_as_of']['source_version']
    assert rm.facts.timestamp(value['read_model']['computed_at']).isoformat() == value['data_as_of']['sampled_at']
    assert not any(word in statement for statement in sql for word in (
        ' from objects ', ' from transfer_queue_items ', 'count(', 'sum(', 'priority_details_json', 'decision_reason'))
    assert not any(statement.startswith(('insert ', 'update ', 'delete ')) for statement in sql)
    bodies = [statement for statement in sql if 'body_json' in statement]
    assert len(bodies) == 1 and 'substr(' in bodies[0]
    assert 'wave-report' in panels.READERS and 'wave-report' not in panels.FAMILIES


def test_missing_parent_does_not_fall_back_and_unknown_wave_is_404(model, monkeypatch):
    enable_reader_for_test(model)
    monkeypatch.setattr(main, '_calculate_wave_report', lambda *_a: pytest.fail('Fallback report calculation'))
    with Session(model) as session:
        with pytest.raises(HTTPException) as absent: main.wave_report(1, session)
        assert absent.value.status_code == 503
        # Global rollout is not exposed, but its existing route precedence
        # permits exercising the missing-wave fence without a body read.
        session.execute(update(rm.routes).values(scope_id=0)); session.commit()
        with pytest.raises(HTTPException) as gone: main.wave_report(999, session)
        assert gone.value.status_code == 404


def test_paused_or_disabled_producer_keeps_last_dated_parent_as_stale_without_writes(model):
    finish(model)
    before = read(model)
    frames.configure(model, enable=False)
    with model.begin() as connection:
        connection.execute(update(rm.control).where(rm.control.c.id == 1).values(state='SUSPENDED', capture_enabled=False))
    value = read(model)
    assert value['report_publication'] == before['report_publication'] and value['objects'] == before['objects']
    assert value['read_model']['availability'] == 'STALE'
    assert set(value['read_model']['reason_codes']) >= {'SUSPENDED', 'CAPTURE_DISABLED', 'REPORT_PRODUCER_DISABLED'}


def test_key_rotation_refuses_old_receipt_until_explicit_root_republication(model):
    finish(model)
    before = read(model)
    with model.begin() as connection:
        connection.execute(update(tokens.control).values(signing_key='f'*64))
    with pytest.raises(rm.ProjectionUnavailable): read(model)
    frames.configure(model, enable=True, rebuild=True)
    finish(model)
    value = read(model)
    assert value['report_publication']['data_generation'] != before['report_publication']['data_generation']
    assert value['objects'] == before['objects']


def test_attested_body_cannot_be_changed_even_with_a_recomputed_storage_checksum(model):
    finish(model)
    body = read(model)
    with model.begin() as connection:
        row = connection.execute(select(frames.entries).where(
            frames.entries.c.generation == body['failure_pages']['generation'])).mappings().one()
        changed = json.loads(row['body_json']); changed['objects'] += 1
        raw = rm.dumps(changed)
        connection.execute(update(frames.entries).where(frames.entries.c.generation == row['generation']).values(
            body_json=raw, checksum=hashlib.sha256(raw.encode('ascii')).hexdigest()))
    with pytest.raises(rm.ProjectionUnavailable): read(model)


def test_same_timestamp_from_another_snapshot_revision_cannot_authorize_current_frame(model):
    finish(model)
    before = read(model)
    with model.begin() as connection:
        current = rm.state(connection)
        connection.execute(update(rm.control).where(rm.control.c.id == 1).values(version=current['version']+1))
        connection.execute(update(rm.snapshots).where(rm.snapshots.c.scope_type == 'ui/wave-report', rm.snapshots.c.scope_id == 1)
            .values(version=current['version']+1))
    with pytest.raises(rm.ProjectionUnavailable): read(model)
    assert before['report_publication']['published_version'] == before['read_model']['version']


@pytest.mark.parametrize('kind', ['producer', 'signing'])
def test_future_protocol_closes_reader_without_overwrite_or_fallback(model, kind):
    finish(model)
    table = frames.control if kind == 'producer' else tokens.control
    with model.begin() as connection:
        connection.execute(update(table).values(protocol=999))
    with pytest.raises(rm.ProjectionUnavailable): read(model)
    with model.connect() as connection:
        assert connection.scalar(select(table.c.protocol)) == 999


def test_wave_report_scope_alias_uses_wave_owner_not_source_identity(model):
    with model.begin() as connection:
        connection.execute(main.Source.__table__.insert().values(id=2, name='outside', s3_bucket='outside',
            destination_bucket='dest', aws_region='us-east-1'))
        assert rm.scopes.covers_reader(connection, 'wave-report', 2)
        connection.execute(update(main.Wave).where(main.Wave.id == 2).values(source_id=2))
        assert not rm.scopes.covers_reader(connection, 'wave-report', 2)
        assert rm.scopes.covers_reader(connection, 'wave-report', 1)


def test_another_wave_pending_does_not_mark_this_parent_pending(model):
    finish(model)
    with model.begin() as connection:
        rm.failure_groups.request(connection, rm.state(connection), 2, rm.now())
    assert 'REPORT_PUBLICATION_PENDING' not in read(model)['read_model']['reason_codes']
    with model.begin() as connection:
        rm.failure_groups.request(connection, rm.state(connection), 1, rm.now())
    assert 'REPORT_PUBLICATION_PENDING' in read(model)['read_model']['reason_codes']


def test_saved_parent_is_published_by_actual_root_and_get_reads_no_originals_or_index_nodes(indexed, monkeypatch):
    enable_saved(indexed)
    enable_reader_for_test(indexed.engine)
    def forbidden(*_a, **_k): pytest.fail('GET attempted saved composition')
    from app import console_archive_report as compositor
    monkeypatch.setattr(compositor, 'compose', forbidden)
    monkeypatch.setattr(main, '_calculate_wave_report', forbidden)
    sql = []
    def record(_c, _cu, statement, *_a): sql.append(' '.join(statement.lower().split()))
    event.listen(indexed.engine, 'before_cursor_execute', record)
    try:
        with Session(indexed.engine) as session:
            if indexed.engine.dialect.name == 'postgresql': session.execute(text('SET TRANSACTION READ ONLY'))
            value = main.wave_report(1, session)
    finally: event.remove(indexed.engine, 'before_cursor_execute', record)
    assert value['status'] == 'SUPERSEDED' and value['report_publication']['kind'] == 'SAVED'
    assert value['objects'] == 12 and value['archive_pages']['files']
    assert value['object_sample']['reference'] == 'ARCHIVED_REPORT_SAMPLE'
    assert rm.facts.timestamp(value['read_model']['computed_at']) == rm.facts.timestamp(value['archive_pages']['computed_at'])
    assert not any(word in statement for statement in sql for word in (
        'report_json', 'objects_json', 'manifest_csv', ' from console_archive_nodes ', ' from objects ', 'count(', 'sum('))
    assert not any(statement.startswith(('insert ', 'update ', 'delete ')) for statement in sql)


def test_actual_saved_publication_passes_independent_complete_original_comparison(indexed, monkeypatch):
    from app import console_archive_reference as reference, console_archive_report as compositor
    enable_saved(indexed)
    value = read(indexed.engine)
    candidate = {key: item for key, item in value.items() if key not in {'read_model', publication.FIELD}}
    monkeypatch.setattr(compositor, 'compose', lambda *_a, **_k: pytest.fail('Reference reused producer'))
    result = reference.compare_saved(indexed.engine, 1, candidate=candidate, budget_seconds=30)
    assert result['matches'] and result['state'] == 'MATCH' and result['mode'] == 'PROVIDED_CANDIDATE'
    assert result['checked_nodes'] > 70 and result['checked_pages'] > 0
    assert read(indexed.engine)[publication.FIELD] == value[publication.FIELD]
    assert not result['promoted']


def test_saved_index_and_parent_remain_together_if_final_publication_fails(indexed, monkeypatch):
    enable_saved(indexed)
    old = read(indexed.engine)
    with indexed.engine.connect() as connection:
        old_head = dict(connection.execute(select(archive.heads).where(archive.heads.c.wave_id == 1)).mappings().one())
    bodies = dict(indexed.bodies)
    report = json.loads(bodies['report_json']); report['summary']['transferred_files'] = 7
    bodies['report_json'] = json.dumps(report, ensure_ascii=False)
    with indexed.engine.begin() as connection:
        connection.execute(update(main.WaveRecoverySnapshot).where(main.WaveRecoverySnapshot.wave_id == 1).values(**bodies))
        fragments.record(connection, 1, bodies, rm.now())
    original = rm._store
    def fail_parent(connection, current, scope, *args, **kwargs):
        if scope == 'ui/wave-report': raise RuntimeError('simulated final publication failure')
        return original(connection, current, scope, *args, **kwargs)
    monkeypatch.setattr(rm, '_store', fail_parent)
    for _ in range(150):
        rm.consume(indexed.engine, batch_size=40, budget_seconds=30)
        with indexed.engine.connect() as connection:
            job = connection.execute(select(archive.jobs).where(archive.jobs.c.wave_id == 1)).mappings().first()
            if job and job['failures']:
                current_head = dict(connection.execute(select(archive.heads).where(archive.heads.c.wave_id == 1)).mappings().one())
                raw = connection.scalar(select(rm.snapshots.c.payload_json).where(rm.snapshots.c.scope_type == 'ui/wave-report', rm.snapshots.c.scope_id == 1))
                assert current_head == old_head and json.loads(raw)['report_publication'] == old['report_publication']
                break
    else: pytest.fail('Expected publication boundary was not reached')
    monkeypatch.setattr(rm, '_store', original)
    with indexed.engine.begin() as connection:
        connection.execute(update(archive.jobs).where(archive.jobs.c.wave_id == 1).values(retry_at=None, failures=0, error_code=None))
        connection.execute(update(rm.failure_groups.jobs).where(rm.failure_groups.jobs.c.wave_id == 1).values(retry_at=None, failures=0, error_code=None))
    finish_reports(indexed.engine)
    value = read(indexed.engine)
    assert value['summary']['transferred_files'] == 7
    assert value['report_publication']['data_generation'] != old['report_publication']['data_generation']


@pytest.mark.parametrize('change', ['owner', 'key', 'publication'])
def test_final_parent_fence_rejects_changes_during_health_read(model, monkeypatch, change):
    finish(model)
    original = rm.projection_health
    def change_after_health(connection, current, oldest):
        value = original(connection, current, oldest)
        if change == 'owner':
            connection.execute(main.Source.__table__.insert().values(id=2, name='new-owner', s3_bucket='other',
                destination_bucket='dest', aws_region='us-east-1'))
            connection.execute(update(main.Wave).where(main.Wave.id == 1).values(source_id=2))
        elif change == 'key': connection.execute(update(tokens.control).values(signing_key='e'*64))
        else: connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type == 'ui/wave-report', rm.snapshots.c.scope_id == 1))
        return value
    monkeypatch.setattr(rm, 'projection_health', change_after_health)
    with model.begin() as connection:
        with pytest.raises(rm.ProjectionUnavailable): publication.payload(connection, rm.state(connection), 1)


def test_http_parent_keeps_viewer_auth_and_never_returns_body_to_anonymous(model, monkeypatch):
    if model.dialect.name != 'postgresql': pytest.skip('ASGI fixture needs PostgreSQL across worker threads')
    import httpx
    from app.web_auth import ConsoleRole, load_web_auth_settings
    finish(model); enable_reader_for_test(model)
    monkeypatch.setattr(main, 'web_auth_settings', load_web_auth_settings({'RAIJIN_WEB_AUTH_MODE': 'local',
        'RAIJIN_WEB_BIND_HOST': '127.0.0.1', 'RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED': 'false'}))
    monkeypatch.setattr(main, 'SessionLocal', sessionmaker(bind=model))
    with Session(model) as session:
        viewer = main.ConsoleUser(username='report-viewer', password_hash='fixture', role=ConsoleRole.VIEWER)
        session.add(viewer); session.flush(); now = main.utcnow()
        session.add(main.ConsoleSession(user_id=viewer.id, token_hash=main.hash_opaque_token('report-viewer-token'),
            csrf_hash=main.hash_opaque_token('csrf'), last_seen_at=now, idle_expires_at=now+timedelta(minutes=5),
            expires_at=now+timedelta(hours=1)))
        session.commit()
    def request_session():
        with Session(model) as session: yield session
    previous = dict(main.app.dependency_overrides)
    main.app.dependency_overrides[main.get_session] = request_session
    monkeypatch.setattr(main, '_calculate_wave_report', lambda *_a: pytest.fail('HTTP calculated a report'))
    async def requests():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url='http://testserver') as client:
            denied = await client.get('/api/waves/1/report')
            client.cookies.set(main.CONSOLE_SESSION_COOKIE, 'report-viewer-token')
            accepted = await client.get('/api/waves/1/report')
            return denied, accepted
    try: denied, accepted = asyncio.run(requests())
    finally:
        main.app.dependency_overrides.clear(); main.app.dependency_overrides.update(previous)
    assert denied.status_code == 401 and 'report_publication' not in denied.json()
    assert accepted.status_code == 200 and accepted.json()['objects'] == 2
    assert accepted.json()['report_publication']['kind'] == 'CURRENT'
    assert accepted.headers['cache-control'] == 'no-store'
