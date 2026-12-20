"""Signed current-parent details; no public family promotion by these tests."""

import asyncio
from dataclasses import replace
from datetime import timedelta
import hashlib
import json

import pytest
from fastapi import HTTPException
from sqlalchemy import event, select, text, update
from sqlalchemy.orm import Session, sessionmaker

from app import main, console_read_models as rm, console_wave_report_frames as frames
from app import console_failure_pages as pages, console_failure_files as files, console_failure_artifacts as artifacts
from app import console_report_page_tokens as tokens
from test_console_wave_report_frames import (model, group_model, evidence_model, session, isolated_root_lock,
    finish, read, finish_vectors, finish_groups)
from test_console_failure_groups import add_failures


@pytest.fixture
def paged(model):
    add_failures(model, [(identity, {'message': f'failure-{identity}', 'unknown': list(range(40))}) for identity in range(3, 16)])
    finish(model)
    return model


def parent(engine):
    return read(engine)


def file_ref(engine):
    return parent(engine)['transfer_failure_evidence'][0]['evidence_file']['cursor']


def resource(engine, cursor=None):
    cursor = cursor or file_ref(engine)
    with engine.connect() as connection:
        return files.prepare(connection, rm.state(connection), 1, cursor)


def publish_for_test(engine):
    # The real family remains unregistered; only authenticated auxiliary routes
    # are gated on these already-tested explicit publication/flag fixtures.
    with engine.begin() as connection:
        current = rm.state(connection)
        rm._upsert(connection, rm.routes, dict(tenant_id=rm.route_owner(current), route='wave-report', scope_id=1,
            enabled=True, verified_version=current['version'], verified_at=rm.now()),
            ('tenant_id', 'route', 'scope_id'), ('enabled', 'verified_version', 'verified_at'))


def test_all_signed_pages_reach_every_group_without_skipping_or_loading_parent_body(paged):
    body = parent(paged)
    assert body['failure_pages']['protocol'] == pages.VERSION
    items, cursor = list(body['transfer_failure_evidence']), body['failure_pages']['next']
    statements = []
    with paged.begin() as connection:
        if connection.dialect.name == 'postgresql': connection.execute(text('SET TRANSACTION READ ONLY'))
        def record(_c, _cu, sql, *_a): statements.append(' '.join(sql.lower().split()))
        event.listen(connection, 'before_cursor_execute', record)
        while cursor:
            value = pages.continuation(connection, rm.state(connection), 1, cursor, limit=3)
            assert len(value['items']) <= 3
            items.extend(value['items']); cursor = value['next']
        event.remove(connection, 'before_cursor_execute', record)
    assert len(items) == 14 and len({item['signature'] for item in items}) == 14
    assert [item['representative_id'] for item in items] == list(range(15, 1, -1))
    assert all(len(item['evidence_file']['cursor']) <= pages.MAX_TOKEN for item in items)
    assert all(sql.startswith('select ') for sql in statements)
    assert not any('body_json' in sql or 'priority_details_json' in sql or 'decision_reason' in sql for sql in statements)
    assert not any('count(' in sql or 'sum(' in sql for sql in statements)


def test_parent_replacement_invalidates_old_page_and_file_references(paged):
    before = parent(paged)
    with paged.begin() as connection:
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1).values(size_bytes=99))
    finish(paged)
    with paged.connect() as connection:
        current = rm.state(connection)
        with pytest.raises(pages.PageChanged):
            pages.continuation(connection, current, 1, before['failure_pages']['next'])
        with pytest.raises(pages.PageChanged):
            files.prepare(connection, current, 1, before['transfer_failure_evidence'][0]['evidence_file']['cursor'])


def test_pinned_parent_continuations_ignore_a_newer_unpaired_group_head(paged, monkeypatch):
    before = parent(paged)
    monkeypatch.setattr(frames, 'capture', lambda *_: False)
    with paged.begin() as connection:
        rm.failure_groups.request(connection, rm.state(connection), 1, rm.now())
    finish_groups(paged)
    with paged.connect() as connection:
        current = rm.state(connection)
        assert connection.scalar(select(rm.failure_groups.heads.c.generation).where(
            rm.failure_groups.heads.c.wave_id == 1)) != before['failure_pages']['generation']
        value = pages.continuation(connection, current, 1, before['failure_pages']['next'])
        assert value['generation'] == before['failure_pages']['generation']
    assert resource(paged, before['transfer_failure_evidence'][0]['evidence_file']['cursor']).generation == before['failure_pages']['generation']


def test_file_is_complete_original_canonical_json_not_preview_or_recalculated_export(paged):
    with paged.begin() as connection:
        raw = json.dumps({'last_transfer_error': {'message': '😀'*3000, 'unknown_tail': 'z'*131072,
            'extra': list(range(80))}, 'unrelated_schedule': 'not evidence'})
        connection.execute(update(main.TransferQueueItem).where(main.TransferQueueItem.id == 15).values(priority_details_json=raw))
    artifacts.normalize(paged, 15, max_bytes=250000, budget_seconds=30)
    finish(paged)
    item = parent(paged)['transfer_failure_evidence'][0]
    assert not item['complete']
    value = resource(paged, item['evidence_file']['cursor'])
    statements = []
    def record(_c, _cu, sql, *_a): statements.append(' '.join(sql.lower().split()))
    event.listen(paged, 'before_cursor_execute', record)
    try:
        chunks = list(value.chunks(paged))
    finally: event.remove(paged, 'before_cursor_execute', record)
    data = b''.join(chunks)
    assert json.loads(data) == json.loads(raw)['last_transfer_error']
    assert hashlib.sha256(data).hexdigest() == value.document['signature']
    assert all(len(chunk) <= artifacts.PART_CHARS for chunk in chunks)
    assert len(data) == int(value.headers['Content-Length']) == int(item['evidence_file']['size_bytes'])
    assert not any(name in sql for sql in statements for name in ('priority_details_json', 'decision_reason', 'body_json'))
    assert all('part_id =' in sql and 'substr(' in sql for sql in statements if ' from console_failure_fragments ' in sql)


def test_last_chunk_is_not_delivered_on_signature_or_chain_failure_and_pool_is_released(paged):
    original = resource(paged)
    for field in ('signature', 'checksum'):
        bad = replace(original, document=dict(original.document, **{field: '0'*64}))
        received = []
        stream = bad.chunks(paged)
        checked_out = paged.pool.checkedout() if hasattr(paged.pool, 'checkedout') else None
        with pytest.raises(rm.ProjectionUnavailable):
            while True:
                received.append(next(stream))
                if checked_out is not None: assert paged.pool.checkedout() == checked_out
        assert sum(map(len, received)) < int(original.headers['Content-Length'])
        stream.close()


def test_admitted_immutable_download_keeps_identity_when_parent_advances(paged):
    value = resource(paged)
    expected = b''.join(value.chunks(paged))
    with paged.begin() as connection:
        connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id == 1).values(size_bytes=88))
    finish(paged)
    assert b''.join(value.chunks(paged)) == expected


def test_corruption_cross_kind_wrong_wave_and_unknown_key_protocol_never_authorize(paged):
    body = parent(paged)
    with paged.begin() as connection:
        current = rm.state(connection)
        page, file = body['failure_pages']['next'], file_ref(paged)
        for bad in ('invalid', page[:-1]+('0' if page[-1] != '0' else '1')):
            with pytest.raises(ValueError): pages.continuation(connection, current, 1, bad)
        with pytest.raises(ValueError): pages.continuation(connection, current, 1, file)
        with pytest.raises(ValueError): files.prepare(connection, current, 1, page)
        with pytest.raises(ValueError): files.prepare(connection, current, 2, file)
        connection.execute(update(tokens.control).values(protocol=999))
        with pytest.raises(rm.ProjectionUnavailable): files.prepare(connection, current, 1, file)
        assert connection.scalar(select(tokens.control.c.protocol)) == 999


def test_routes_require_publication_gate_and_dont_recalculate_or_hold_caller_transaction(paged, monkeypatch):
    body = parent(paged)
    ref = body['transfer_failure_evidence'][0]['evidence_file']['cursor']
    with Session(paged) as session:
        with pytest.raises(HTTPException) as denied: main.wave_failure_report_file(1, ref, session)
        assert denied.value.status_code == 503
        with pytest.raises(HTTPException) as denied: main.wave_failure_report_page(1, body['failure_pages']['next'], 5, session)
        assert denied.value.status_code == 503
    publish_for_test(paged)
    def forbidden(*_a, **_k): pytest.fail('Detail reader attempted calculation')
    monkeypatch.setattr(main, '_calculate_wave_report', forbidden)
    monkeypatch.setattr(rm, 'consume', forbidden)
    with Session(paged) as session:
        page = main.wave_failure_report_page(1, body['failure_pages']['next'], 5, session)
        assert page['generation'] == body['failure_pages']['generation'] and len(page['items']) == 5
        assert page['report_publication']['generation'] == body['data_as_of']['root_generation']
        session.rollback()
        response = main.wave_failure_report_file(1, ref, session)
        assert not session.in_transaction()
        assert response.headers['content-length'] == body['transfer_failure_evidence'][0]['evidence_file']['size_bytes']
        with pytest.raises(HTTPException) as invalid: main.wave_failure_report_file(1, 'invalid', session)
        assert invalid.value.status_code == 400
    if paged.dialect.name == 'postgresql':
        async def collect(): return b''.join([chunk async for chunk in response.body_iterator])
        assert json.loads(asyncio.run(collect()))['message'] == 'failure-15'


@pytest.mark.parametrize('change', ['head', 'disabled', 'key'])
def test_final_fence_refuses_parent_or_policy_change_during_page_read(model, monkeypatch, change):
    # Use the small parent fixture and a legitimate seek token; no process or
    # background thread is needed to exercise the exact final-read boundary.
    finish(model)
    body = parent(model)
    with model.connect() as connection:
        current = rm.state(connection)
        row = connection.execute(select(frames.entries).where(
            frames.entries.c.generation == body['failure_pages']['generation'])).mappings().one()
        anchor = pages._anchor(current, row, body['failure_pages'])
        cursor = pages.seal(anchor, 'groups', 3, pages.key(connection))
    original = rm.failure_groups._page_at
    def change_after_read(connection, *args, **kwargs):
        result = original(connection, *args, **kwargs)
        if change == 'head': connection.execute(update(frames.heads).values(generation='f'*32))
        elif change == 'disabled': connection.execute(update(frames.control).values(enabled=False))
        else: connection.execute(update(tokens.control).values(signing_key='f'*64))
        return result
    monkeypatch.setattr(rm.failure_groups, '_page_at', change_after_read)
    with model.begin() as connection:
        with pytest.raises((pages.PageChanged, rm.ProjectionUnavailable)):
            pages.continuation(connection, rm.state(connection), 1, cursor)


def test_authenticated_viewer_can_page_and_download_but_anonymous_cannot(paged, monkeypatch):
    if paged.dialect.name != 'postgresql': pytest.skip('ASGI fixture uses PostgreSQL across worker threads')
    import httpx
    from app.web_auth import ConsoleRole, load_web_auth_settings
    publish_for_test(paged)
    monkeypatch.setattr(main, 'web_auth_settings', load_web_auth_settings({'RAIJIN_WEB_AUTH_MODE': 'local',
        'RAIJIN_WEB_BIND_HOST': '127.0.0.1', 'RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED': 'false'}))
    monkeypatch.setattr(main, 'SessionLocal', sessionmaker(bind=paged))
    with Session(paged) as session:
        viewer = main.ConsoleUser(username='failure-viewer', password_hash='fixture', role=ConsoleRole.VIEWER)
        session.add(viewer); session.flush(); now = main.utcnow()
        session.add(main.ConsoleSession(user_id=viewer.id, token_hash=main.hash_opaque_token('failure-viewer-token'),
            csrf_hash=main.hash_opaque_token('csrf'), last_seen_at=now, idle_expires_at=now+timedelta(minutes=5),
            expires_at=now+timedelta(hours=1)))
        session.commit()
    def request_session():
        with Session(paged) as session: yield session
    previous = dict(main.app.dependency_overrides)
    main.app.dependency_overrides[main.get_session] = request_session
    body = parent(paged)
    async def requests():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url='http://testserver') as client:
            path = '/api/waves/1/report/failures/file'
            params = {'cursor': body['transfer_failure_evidence'][0]['evidence_file']['cursor']}
            denied = await client.get(path, params=params)
            client.cookies.set(main.CONSOLE_SESSION_COOKIE, 'failure-viewer-token')
            downloaded = await client.get(path, params=params)
            continued = await client.get('/api/waves/1/report/failures/page', params={'cursor': body['failure_pages']['next']})
            from report_page_contention import resume_page
            resumed = await resume_page(client, paged, '/api/waves/1/report/failures/page',
                                        {'cursor': body['failure_pages']['next']})
            assert resumed.json()['items'] == continued.json()['items']
            return denied, downloaded, continued
    try: denied, downloaded, continued = asyncio.run(requests())
    finally:
        main.app.dependency_overrides.clear(); main.app.dependency_overrides.update(previous)
    assert denied.status_code == 401 and downloaded.status_code == continued.status_code == 200
    assert downloaded.json()['message'] == 'failure-15' and continued.json()['items']
    assert downloaded.headers['cache-control'] == 'no-store'


def test_unsigned_private_parent_requires_explicit_bounded_rebuild_not_read_repair(model):
    finish(model)
    before = parent(model)
    with model.begin() as connection:
        row = connection.execute(select(frames.entries).where(
            frames.entries.c.generation == before['failure_pages']['generation'])).mappings().one()
        body = json.loads(row['body_json']); body['failure_pages']['protocol'] = 1
        raw = rm.dumps(body)
        connection.execute(update(frames.entries).where(frames.entries.c.generation == row['generation']).values(
            body_json=raw, checksum=hashlib.sha256(raw.encode('ascii')).hexdigest()))
    with pytest.raises(rm.ProjectionUnavailable): parent(model)
    frames.configure(model, enable=True, rebuild=True)
    finish(model)
    assert parent(model)['failure_pages']['protocol'] == pages.VERSION


@pytest.mark.parametrize('change', [dict(wave=True), dict(version=0), dict(sample_size=1001), dict(group_count=-1),
    dict(kind='file', position=[1, 'f'*32, 'bad']), dict(kind='groups', position=0), dict(extra='unknown')])
def test_invalid_signed_payload_fields_are_rejected_before_any_database_read(change):
    import base64
    anchor = dict(v=pages.VERSION, tenant='active', root='a'*32, wave=1, source=1, frame='b'*32, version=1,
        at='2026-12-04T03:00:00+00:00', sample_size=2, group_count=1, kind='groups', position=2)
    anchor.update(change)
    payload = base64.urlsafe_b64encode(json.dumps(anchor).encode()).decode().rstrip('=')
    secret = 'c'*64
    cursor = payload+'.'+tokens._sign(pages.PURPOSE+payload, secret)
    with pytest.raises(ValueError): pages.resume(cursor, secret)
