"""Text details are explicit current bounded PK chunks, not report recomputation."""

import asyncio

import pytest
from fastapi import HTTPException
from sqlalchemy import delete, event, insert, text, update
from sqlalchemy.orm import Session

from app import main, console_read_models as rm, console_report_text as details
from app.web_auth import ConsoleRole, load_web_auth_settings
from test_console_report_history_pages import model
from test_restored_transfer_priority import session


def seed(model):
    with model.engine.begin() as connection:
        connection.execute(insert(main.Task), [dict(id=20, wave_id=1, kind='POLL_RESTORE', error='😀'*2500+'end'),
            dict(id=30, wave_id=2, kind='OTHER', error='other wave')])


def read(model, *, identity=20, offset=0, limit=1000, field='error'):
    with Session(model.engine) as session:
        return main.wave_report_text_chunk(1, 'tasks', identity, field, offset=offset, limit=limit, session=session)


def test_unicode_chunks_have_explicit_current_provenance_and_no_global_count(model):
    seed(model)
    first = read(model)
    assert first['text'] == '😀'*1000 and first['next_offset'] == 1000
    second = read(model, offset=first['next_offset'])
    third = read(model, offset=second['next_offset'])
    assert second['text'] == '😀'*1000 and third['text'] == '😀'*500+'end'
    assert third['next_offset'] is None and not third['more']
    assert first['reference'] == 'CURRENT_OPERATIONAL_TEXT' and first['consistency'] == 'CURRENT_CHUNK_ONLY'
    assert first['observed_at'] and set(first['publication']) == {'generation', 'version', 'computed_at'}
    # Changes are intentionally current, not falsely presented as an immutable snapshot.
    with model.engine.begin() as connection:
        connection.execute(update(main.Task).where(main.Task.id == 20).values(error='changed'))
    assert read(model)['text'] == 'changed'


def test_text_read_is_readonly_bounded_and_never_loads_full_orm_record_or_length(model):
    seed(model)
    statements = []
    def capture(_c, _cu, sql, *_): statements.append(' '.join(sql.lower().split()))
    with model.engine.begin() as connection:
        if connection.dialect.name == 'postgresql': connection.execute(text('SET TRANSACTION READ ONLY'))
        event.listen(connection, 'before_cursor_execute', capture)
        try:
            with Session(bind=connection) as session:
                result = main.wave_report_text_chunk(1, 'tasks', 20, 'error', offset=10, limit=25, session=session)
        finally: event.remove(connection, 'before_cursor_execute', capture)
    assert result['text'] == '😀'*25 and result['next_offset'] == 35
    assert all(sql.startswith('select ') for sql in statements)
    queried = [sql for sql in statements if ' from tasks ' in sql]
    assert len(queried) == 1 and 'substr(tasks.error,' in queried[0] and 'tasks.id =' in queried[0]
    assert 'tasks.wave_id =' in queried[0]
    assert not any(token in sql for sql in statements for token in ('length(', 'count(', 'sum(', 'group by', 'tasks.kind'))
    assert not any('payload_json' in sql for sql in statements if ' from console_read_snapshots ' in sql)


def test_text_owner_publication_and_allowlist_are_enforced(model):
    seed(model)
    with pytest.raises(HTTPException) as error: read(model, identity=30)
    assert error.value.status_code == 404
    with pytest.raises(HTTPException) as error: read(model, field='worker_id')
    assert error.value.status_code == 400
    with model.engine.begin() as connection: connection.execute(delete(rm.routes))
    with pytest.raises(HTTPException) as error: read(model)
    assert error.value.status_code == 503


def test_reapproval_reason_reads_current_unicode_chunks_without_full_wave_or_source(model):
    original = '😀'*10000+'end'
    with model.engine.begin() as connection:
        connection.execute(update(main.Wave).where(main.Wave.id == 1).values(restore_reapproval_reason=original))
    statements, chunks, offset = [], [], 0
    with model.engine.begin() as connection:
        if connection.dialect.name == 'postgresql': connection.execute(text('SET TRANSACTION READ ONLY'))
        def record(_c, _cu, sql, *_a): statements.append(' '.join(sql.lower().split()))
        event.listen(connection, 'before_cursor_execute', record)
        try:
            with Session(bind=connection) as session:
                while offset is not None:
                    body = main.wave_report_text_chunk(1, 'waves', 1, 'restore_reapproval_reason',
                        offset=offset, limit=8192, session=session)
                    assert body['entity_type'] == 'waves' and body['entity_id'] == body['wave_id'] == 1
                    assert body['reference'] == 'CURRENT_OPERATIONAL_TEXT' and len(body['text']) <= 8192
                    chunks.append(body['text']); offset = body['next_offset']
        finally: event.remove(connection, 'before_cursor_execute', record)
    assert ''.join(chunks) == original and len(chunks) == 2
    assert not any(token in sql for sql in statements for token in
        ('length(', 'count(', 'sum(', ' from sources ', 'waves.status', 'waves.name', 'waves.restore_tier'))
    reason_reads = [sql for sql in statements if 'substr(waves.restore_reapproval_reason,' in sql]
    assert len(reason_reads) == 2 and all('where waves.id =' in sql for sql in reason_reads)


def test_wave_text_rejects_other_wave_id_non_allowlisted_fields_and_missing_publication(model):
    with Session(model.engine) as session:
        with pytest.raises(HTTPException) as error:
            main.wave_report_text_chunk(1, 'waves', 2, 'restore_reapproval_reason', offset=0, limit=10, session=session)
        assert error.value.status_code == 404
        with pytest.raises(HTTPException) as error:
            main.wave_report_text_chunk(1, 'waves', 1, 'status', offset=0, limit=10, session=session)
        assert error.value.status_code == 400
    with model.engine.begin() as connection: connection.execute(delete(rm.routes))
    with Session(model.engine) as session, pytest.raises(HTTPException) as error:
        main.wave_report_text_chunk(1, 'waves', 1, 'restore_reapproval_reason', offset=0, limit=10, session=session)
    assert error.value.status_code == 503


@pytest.mark.parametrize('options', [dict(offset=-1), dict(offset=True), dict(limit=0), dict(limit=8193),
    dict(identity=0), dict(kind='runtime_settings'), dict(field='password'), dict(kind='waves', field='status')])
def test_invalid_details_fail_before_database_access(options):
    values = dict(wave=1, kind='tasks', identity=1, field='error', offset=0, limit=25) | options
    with pytest.raises(ValueError): details.chunk(None, **values)


@pytest.mark.parametrize('path', ['/api/waves/1/report/text/tasks/20/error',
    '/api/waves/1/report/text/waves/1/restore_reapproval_reason'])
def test_text_route_requires_viewer_authentication(monkeypatch, path):
    assert main.auth_route_requirement(path, 'GET') == ConsoleRole.VIEWER
    monkeypatch.setattr(main, 'web_auth_settings', load_web_auth_settings({'RAIJIN_WEB_AUTH_MODE': 'local',
        'RAIJIN_WEB_BIND_HOST': '127.0.0.1', 'RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED': 'false'}))
    async def request():
        import httpx
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app), base_url='http://testserver') as client:
            return await client.get(path)
    assert asyncio.run(request()).status_code == 401
