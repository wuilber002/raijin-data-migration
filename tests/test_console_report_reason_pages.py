"""HTTP detail pages read persisted evidence only, behind the full-report gate."""

import asyncio
from datetime import timedelta

import pytest
from fastapi import HTTPException
from sqlalchemy import delete,event,insert,select,update
from sqlalchemy.orm import Session,sessionmaker

from app import main,console_read_models as rm,console_read_panels as panels
from app import console_batch_reasons as reasons,console_batch_report as reports
from app.web_auth import ConsoleRole,load_web_auth_settings
from test_restored_transfer_priority import session
from test_console_batch_report import model,finish,page
from test_console_batch_capture import packet
from test_console_batch_driver import isolated_database_advisory_key


def published(model):
    with model.engine.begin() as connection:
        connection.execute(insert(main.RestoreObjectResult),[dict(packet(i),task_status='FAILED',
            error_code='Denied',error_message='reason-'+str(i)) for i in range(100,107)])
    finish(model)
    first=page(model,limit=2)
    with model.engine.begin() as connection:
        current=rm.state(connection)
        # Test-only published fixture. The administrative allowlist deliberately
        # still refuses wave-report until its remaining sections are migrated.
        rm._store(connection,current,'ui/wave-report',1,current['version'],dict(wave_id=1,
            restore_diagnosis=first['diagnosis']))
        rm._upsert(connection,rm.routes,dict(tenant_id=rm.route_owner(current),route='wave-report',scope_id=1,
            enabled=True,verified_version=current['version'],verified_at=rm.now()),('tenant_id','route','scope_id'),
            ('enabled','verified_version','verified_at'))
    return first


def read(model,cursor,*,wave=1,attempt=1):
    with Session(model.engine) as session:
        return main.wave_restore_reason_page(wave,attempt,cursor=cursor,limit=2,session=session)


def test_continuations_are_readonly_bounded_and_do_not_load_the_report_document(model,monkeypatch):
    first=published(model)
    expected=[]
    cursor=first['next']
    statements=[]
    def forbidden(*_args,**_kwargs):pytest.fail('Reader started a builder/fold')
    monkeypatch.setattr(rm,'consume',forbidden)
    monkeypatch.setattr(main,'restore_result_diagnostics',forbidden)
    monkeypatch.setattr(reports,'page',forbidden)
    def record(_c,_cu,sql,*_):statements.append(' '.join(sql.lower().split()))
    event.listen(model.engine,'before_cursor_execute',record)
    try:
        for _ in range(4):
            response=read(model,cursor)
            assert response['attempt_id']==1 and len(response['items'])<=2
            assert set(response['publication'])=={'generation','version','computed_at'}
            expected.extend(response['items'])
            cursor=response['next']
            if cursor is None:break
        else:pytest.fail('Bounded continuation did not finish')
    finally:event.remove(model.engine,'before_cursor_execute',record)
    assert len(expected)==5
    assert all(sql.startswith('select ') for sql in statements)
    assert not any(' from '+name in sql or ' join '+name in sql for sql in statements
        for name in ('objects','transfer_queue_items','restore_object_results'))
    assert not any(token in sql for sql in statements for token in ('count(', 'sum(', 'group by'))
    assert not any('payload_json' in sql for sql in statements if 'from console_read_snapshots ' in sql)
    assert 'wave-report' in panels.READERS and 'wave-report' not in panels.FAMILIES


@pytest.mark.parametrize('missing',['route','publication'])
def test_unpromoted_or_unpublished_report_never_falls_back_or_invents_empty_pages(model,missing):
    first=published(model)
    with model.engine.begin() as connection:
        if missing=='route':connection.execute(delete(rm.routes).where(rm.routes.c.route=='wave-report'))
        else:connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type=='ui/wave-report'))
    with pytest.raises(HTTPException) as error:read(model,first['next'])
    assert error.value.status_code==503 and error.value.headers['Retry-After']=='5'


def test_tampered_cursor_is_bad_request_and_changed_evidence_is_conflict(model):
    first=published(model)
    with pytest.raises(HTTPException) as error:read(model,first['next'][:-1]+'z')
    assert error.value.status_code==400
    with model.engine.begin() as connection:
        connection.execute(update(reasons.groups).where(reasons.groups.c.tenant_id==model.tenant).values(samples_json='["corrected"]'))
    with pytest.raises(HTTPException) as error:read(model,first['next'])
    assert error.value.status_code==409


def test_attempt_cannot_be_read_under_another_wave_or_outside_the_cohort(model):
    first=published(model)
    with pytest.raises(HTTPException) as error:read(model,first['next'],wave=2)
    assert error.value.status_code==404
    with model.engine.begin() as connection:
        connection.execute(update(main.Wave).where(main.Wave.id==1).values(source_id=2))
    with pytest.raises(HTTPException) as error:read(model,first['next'])
    assert error.value.status_code==503


def test_epoch_changes_during_a_read_do_not_return_a_mixed_page(model,monkeypatch):
    first=published(model)
    original=reasons.page
    def changed(connection,*args,**kwargs):
        result=original(connection,*args,**kwargs)
        # Derived-only test mutation in the same transaction simulates the
        # before/after fence. Production readers themselves never do this.
        connection.execute(update(reasons.groups).where(reasons.groups.c.tenant_id==model.tenant).values(samples_json='["changed"]'))
        return result
    monkeypatch.setattr(reasons,'page',changed)
    with pytest.raises(HTTPException) as error:read(model,first['next'])
    assert error.value.status_code==409


@pytest.mark.parametrize('field',['version','generation','contract_version'])
def test_incompatible_publication_is_not_used_as_a_reader_gate(model,field):
    first=published(model)
    with model.engine.begin() as connection:
        value={'version':rm.state(connection)['version']+1,'generation':'different','contract_version':999}[field]
        connection.execute(update(rm.snapshots).where(rm.snapshots.c.scope_type=='ui/wave-report').values(**{field:value}))
    with pytest.raises(HTTPException) as error:read(model,first['next'])
    assert error.value.status_code==503


def test_invalid_persisted_evidence_is_unavailable_not_an_empty_or_bad_cursor_page(model,monkeypatch):
    first=published(model)
    def invalid(*_args,**_kwargs):raise ValueError('invalid persisted evidence')
    monkeypatch.setattr(reasons,'page',invalid)
    with pytest.raises(HTTPException) as error:read(model,first['next'])
    assert error.value.status_code==503 and 'recálculo' in error.value.detail


def test_reason_continuation_is_a_viewer_read_but_still_requires_authentication(monkeypatch):
    path='/api/waves/1/restore-attempts/1/reasons'
    assert main.auth_route_requirement(path,'GET')==ConsoleRole.VIEWER
    monkeypatch.setattr(main,'web_auth_settings',load_web_auth_settings({'RAIJIN_WEB_AUTH_MODE':'local',
        'RAIJIN_WEB_BIND_HOST':'127.0.0.1','RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED':'false'}))
    async def request():
        import httpx
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app),base_url='http://testserver') as client:
            return await client.get(path,params={'cursor':'x','limit':2})
    response=asyncio.run(request())
    assert response.status_code==401


def test_authenticated_viewer_reads_bounded_pages_over_http_with_normal_parameter_validation(model,monkeypatch):
    if model.engine.dialect.name!='postgresql':pytest.skip('ASGI sync worker uses isolated PostgreSQL connections')
    first=published(model)
    monkeypatch.setattr(main,'web_auth_settings',load_web_auth_settings({'RAIJIN_WEB_AUTH_MODE':'local',
        'RAIJIN_WEB_BIND_HOST':'127.0.0.1','RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED':'false'}))
    monkeypatch.setattr(main,'SessionLocal',sessionmaker(bind=model.engine))
    with Session(model.engine) as session:
        viewer=main.ConsoleUser(username='viewer',password_hash='unused-session-fixture',role=ConsoleRole.VIEWER)
        session.add(viewer);session.flush()
        now=main.utcnow()
        session.add(main.ConsoleSession(user_id=viewer.id,token_hash=main.hash_opaque_token('viewer-test-token'),
            csrf_hash=main.hash_opaque_token('csrf'),last_seen_at=now,idle_expires_at=now+timedelta(minutes=5),
            expires_at=now+timedelta(hours=1)))
        session.commit()
    def request_session():
        with Session(model.engine) as session:yield session
    previous=dict(main.app.dependency_overrides)
    main.app.dependency_overrides[main.get_session]=request_session
    async def requests():
        import httpx
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app),base_url='http://testserver') as client:
            client.cookies.set(main.CONSOLE_SESSION_COOKIE,'viewer-test-token')
            path='/api/waves/1/restore-attempts/1/reasons'
            valid=await client.get(path,params={'cursor':first['next'],'limit':2})
            from report_page_contention import resume_page
            resumed = await resume_page(client, model.engine, path, {'cursor': first['next'], 'limit': 2})
            assert resumed.json()['items'] == valid.json()['items']
            import os
            if os.getenv('RAIJIN_TEST_BROWSER') == '1':
                from report_page_contention import check_reason_browser
                await check_reason_browser(client, model.engine, first, valid.json()['items'])
            large=await client.get(path,params={'cursor':first['next'],'limit':101})
            return valid,large
    try:valid,large=asyncio.run(requests())
    finally:
        main.app.dependency_overrides.clear();main.app.dependency_overrides.update(previous)
    assert valid.status_code==200 and len(valid.json()['items'])==2
    assert large.status_code==422 and valid.headers['Cache-Control']=='no-store'
