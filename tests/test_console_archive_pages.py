"""Signed continuations bind frozen evidence; a cursor is never authorization."""

import base64
import asyncio
from datetime import timedelta
import json

import pytest
from fastapi import HTTPException
from sqlalchemy import event, select, text, update
from sqlalchemy.orm import Session,sessionmaker

from app import main,console_read_models as rm,console_read_panels as panels
from app import console_archive_pages as pages,console_archive_reads as reads
from app import console_archive_report as report,console_archive_index as index
from app import console_recovery_fragments as source,console_report_page_tokens as tokens
from test_console_archive_index import captured,indexed,finish,session
from test_console_archive_report import compose
from test_console_batch_driver import isolated_database_advisory_key


@pytest.fixture
def paged(indexed):
    body=json.loads(indexed.bodies['report_json'])
    original=body['tasks'][0]['error']
    body['tasks']=[dict(id=identity,kind='POLL_RESTORE',state='FAILED',attempts=1,
        error=original if identity==1 else 'saved-'+str(identity))for identity in range(1,26)]
    bodies=dict(indexed.bodies,report_json=json.dumps(body,ensure_ascii=False))
    with indexed.engine.begin()as connection:
        connection.execute(update(main.WaveRecoverySnapshot).values(**bodies))
        source.record(connection,1,bodies,rm.now())
    finish(indexed)
    indexed.saved=body
    indexed.preview=compose(indexed)
    return indexed


def collection(value):
    return next(item for item in value.preview['archive_pages']['collections']if item['path']==['tasks'])


def publish_for_test(value):
    """Synthetic gate only: this does not register/accept the full family."""
    with value.engine.begin()as connection:
        current=rm.state(connection)
        rm._store(connection,current,'ui/wave-report',1,current['version'],dict(wave_id=1))
        rm._upsert(connection,rm.routes,dict(tenant_id=rm.route_owner(current),route='wave-report',scope_id=1,
            enabled=True,verified_version=current['version'],verified_at=rm.now()),('tenant_id','route','scope_id'),
            ('enabled','verified_version','verified_at'))


def test_all_saved_task_rows_are_available_through_signed_keyset_pages(paged):
    marker=collection(paged)
    items=list(paged.preview['tasks']);cursor=marker['cursor']
    with paged.engine.begin()as connection:
        current=rm.state(connection)
        while cursor is not None:
            result=pages.continuation(connection,current,1,cursor)
            assert result['kind']=='children'and result['total']==25 and result['returned']<=pages.MAX_PAGE
            items.extend(item['value']for item in result['items']);cursor=result['next']
    # First row intentionally retains a preview; its text continuation is
    # checked independently, never silently substituted with the live task.
    assert items[1:]==paged.saved['tasks'][1:]
    assert [item['id']for item in items]==list(range(1,26))


def test_signed_text_pages_recover_all_original_characters(paged):
    marker=next(item for item in paged.preview['archive_pages']['texts']if item['path']==['tasks',0,'error'])
    values=[paged.preview['tasks'][0]['error']];cursor=marker['cursor']
    with paged.engine.begin()as connection:
        current=rm.state(connection)
        while cursor is not None:
            result=pages.continuation(connection,current,1,cursor)
            assert result['kind']=='text'and len(result['text'])<=reads.MAX_RAW
            values.append(result['text']);cursor=result['next']
    assert ''.join(values)==paged.saved['tasks'][0]['error']


def test_all_nested_rows_and_long_texts_reconstruct_the_saved_evidence_not_live_rows(paged):
    original=paged.saved
    original['tasks'][21]['error']=original['tasks'][0]['error']
    original['tasks'][21]['details']=[dict(number=n,notes='saved-'+str(n))for n in range(17)]
    original['restore_attempts']=[dict(id=identity,reasons=[dict(code=str(n),sample_keys=['key-'+str(k)for k in range(8)])
        for n in range(7)])for identity in range(1,14)]
    template=json.loads(paged.bodies['objects_json'])[0]
    objects=[dict(template,id=identity,key='saved-object-'+str(identity))for identity in range(1,26)]
    objects[0]['key']=original['tasks'][0]['error']
    original['objects']=len(objects);original['bytes']=sum(item['size_bytes']for item in objects)
    bodies=dict(paged.bodies,report_json=json.dumps(original,ensure_ascii=False),objects_json=json.dumps(objects,ensure_ascii=False))
    with paged.engine.begin()as connection:
        connection.execute(update(main.WaveRecoverySnapshot).values(**bodies))
        source.record(connection,1,bodies,rm.now())
    finish(paged)
    preview=compose(paged)
    def slot(owner,path):
        for name in path[:-1]:owner=owner[name]
        return owner,path[-1]
    def expand(connection,current,owner,details):
        # Deepest paths first: expanding a tail never discards expansions
        # already applied to the first page's nested values.
        entries=[dict(item,type='children')for item in details['collections']]+[dict(item,type='text')for item in details['texts']]
        for marker in sorted(entries,key=lambda value:len(value['path']),reverse=True):
            parent,name=slot(owner,marker['path']);cursor=marker['cursor']
            while cursor is not None:
                result=pages.continuation(connection,current,1,cursor)
                if marker['type']=='text':parent[name]+=result['text']
                else:
                    expand(connection,current,result,result['details'])
                    parent[name].extend(item['value']for item in result['items'])
                cursor=result['next']
    with paged.engine.begin()as connection:
        expand(connection,rm.state(connection),preview,preview['archive_pages'])
    assert preview['tasks']==original['tasks']
    assert preview['restore_attempts']==original['restore_attempts']
    assert preview['object_sample']['items']==objects


def test_unrelated_root_progress_does_not_expire_frozen_collection(paged):
    with paged.engine.begin()as connection:
        current=rm.state(connection)
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(version=current['version']+100))
        result=pages.continuation(connection,rm.state(connection),1,collection(paged)['cursor'])
        assert result['items'][0]['value']['id']==11


def test_changed_index_or_signing_generation_rejects_old_cursor(paged):
    cursor=collection(paged)['cursor']
    with paged.engine.begin()as connection:
        current=rm.state(connection)
        head=connection.scalar(select(index.heads.c.source_version))
        connection.execute(update(index.heads).values(source_version=head+1))
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(version=current['version']+10))
        with pytest.raises(pages.PageChanged):pages.continuation(connection,rm.state(connection),1,cursor)
        connection.execute(update(index.heads).values(source_version=head))
        connection.execute(update(tokens.control).values(generation='f'*32))
        with pytest.raises(pages.PageChanged):pages.continuation(connection,rm.state(connection),1,cursor)


def test_tampered_wrong_domain_and_malformed_positions_never_authorize_a_page(paged):
    cursor=collection(paged)['cursor']
    with paged.engine.begin()as connection:
        current=rm.state(connection)
        for invalid in ('x'*2049,'',cursor[:-1]+('0'if cursor[-1]!='0'else'1')):
            with pytest.raises(ValueError):pages.continuation(connection,current,1,invalid)
        with reads.View(connection,current,1)as view:
            signer=pages.Signer(view)
            for kind,field,node,after,seen in (('children','manifest_csv',1,0,1),
                    ('text','report_json',1,None,None),('children','objects_json',1,1,1),
                    ('children','objects_json',1,True,1)):
                with pytest.raises(ValueError):signer.issue(kind,field,node,after=after,seen=seen)
            payload,signature=cursor.split('.')
            body=json.loads(base64.urlsafe_b64decode(payload+'='*((-len(payload))%4)))
            assert 'signing_key'not in body and 'key'not in body
            body['domain']='different-protocol'
            payload=base64.urlsafe_b64encode(json.dumps(body,separators=(',',':')).encode()).decode().rstrip('=')
            forged=payload+'.'+tokens._sign(payload,signer.signer['signing_key'])
            with pytest.raises(pages.PageChanged):signer.resume(forged)


def test_route_requires_parent_fence_and_reads_no_parent_body_original_blob_or_inventory(paged,monkeypatch):
    with Session(paged.engine)as session:
        with pytest.raises(HTTPException)as missing:main.wave_archived_report_page(1,collection(paged)['cursor'],None,session)
        assert missing.value.status_code==503
    publish_for_test(paged)
    def forbidden(*_,**__):pytest.fail('Read attempted to compose the full report or consolidate')
    monkeypatch.setattr(report,'compose',forbidden);monkeypatch.setattr(rm,'consume',forbidden)
    statements=[]
    with paged.engine.begin()as connection:
        if connection.dialect.name=='postgresql':connection.execute(text('SET TRANSACTION READ ONLY'))
        def record(_c,_cu,sql,*_):statements.append(' '.join(sql.lower().split()))
        event.listen(connection,'before_cursor_execute',record)
        try:
            with Session(bind=connection)as session:
                result=main.wave_archived_report_page(1,collection(paged)['cursor'],10,session)
                assert not session.new and not session.dirty
        finally:event.remove(connection,'before_cursor_execute',record)
    assert result['returned']==10 and result['report_publication']['generation']
    assert all(sql.startswith(('select ','pragma main.table_info(','pragma temp.table_info('))for sql in statements)
    assert not any('payload_json'in sql for sql in statements if ' from console_read_snapshots 'in sql)
    assert not any(' from '+table+' 'in sql or ' join '+table+' 'in sql for sql in statements
        for table in ('objects','transfer_queue_items','tasks','restore_attempts'))
    original=[sql for sql in statements if ' from wave_recovery_snapshots 'in sql]
    assert original and not any(field in sql for sql in original for field in source.FIELDS)
    assert 'wave-report' in panels.READERS and 'wave-report' not in panels.FAMILIES


def test_route_distinguishes_malformed_changed_missing_and_oversized_identity(paged):
    publish_for_test(paged)
    cursor=collection(paged)['cursor']
    with Session(paged.engine)as session:
        with pytest.raises(HTTPException)as error:main.wave_archived_report_page(1,'not-a-cursor',None,session)
        assert error.value.status_code==400
        with pytest.raises(HTTPException)as error:main.wave_archived_report_page(999,cursor,None,session)
        assert error.value.status_code==404
    with paged.engine.begin()as connection:
        current=rm.state(connection)
        old=connection.scalar(select(index.heads.c.source_version))
        connection.execute(update(index.heads).values(source_version=old+1))
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(version=current['version']+10))
    with Session(paged.engine)as session:
        with pytest.raises(HTTPException)as error:main.wave_archived_report_page(1,cursor,None,session)
        assert error.value.status_code==409
        for invalid in (True,0,2**100):
            statements=[]
            def record(_c,_cu,sql,*_):statements.append(sql)
            event.listen(paged.engine,'before_cursor_execute',record)
            try:
                with pytest.raises(HTTPException)as error:main.wave_archived_report_page(invalid,cursor,None,session)
                assert error.value.status_code==404 and not statements
            finally:event.remove(paged.engine,'before_cursor_execute',record)


def test_signer_change_during_read_and_unknown_protocol_close_without_repair(paged):
    with paged.engine.begin()as connection,reads.View(connection,rm.state(connection),1)as view:
        signer=pages.Signer(view)
        connection.execute(update(tokens.control).values(generation='e'*32))
        with pytest.raises(pages.PageChanged):signer.finish()
        connection.execute(update(tokens.control).values(protocol=999))
        with pytest.raises(rm.ArchivePending):pages.Signer(view)
        assert connection.scalar(select(tokens.control.c.protocol))==999


def test_signed_envelope_rejects_cross_scope_types_duplicate_fields_and_untrusted_positions(paged):
    with paged.engine.begin()as connection,reads.View(connection,rm.state(connection),1)as view:
        signer=pages.Signer(view)
        cursor=collection(paged)['cursor']
        payload,_=cursor.split('.')
        original=json.loads(base64.urlsafe_b64decode(payload+'='*((-len(payload))%4)))
        def signed(body):
            raw=body if isinstance(body,str)else json.dumps(body,separators=(',',':'))
            encoded=base64.urlsafe_b64encode(raw.encode()).decode().rstrip('=')
            return encoded+'.'+tokens._sign(encoded,signer.signer['signing_key'])
        assert signer.resume(cursor)['wave']==1
        for key,replacement in (('v',True),('owner','1'),('wave',2),('tenant','other'),
                ('generation','b'*32),('bundle','0'*64),('policy',999),('signing','a'*32)):
            value=dict(original,**{key:replacement})
            if value[key]!=original[key]or type(value[key])is not type(original[key]):
                with pytest.raises(pages.PageChanged):signer.resume(signed(value))
        for body in (dict(original,extra=0),dict(original,kind=[]),dict(original,field={}),
                dict(original,node=True),dict(original,seen=True),dict(original,after=-1),
                '{"v":1,'+json.dumps(original,separators=(',',':'))[1:]):
            with pytest.raises(ValueError):signer.resume(signed(body))


def test_authenticated_viewer_can_read_frozen_pages_without_write_privilege(paged,monkeypatch):
    if paged.engine.dialect.name!='postgresql':pytest.skip('ASGI sync isolated PostgreSQL')
    from app.web_auth import load_web_auth_settings,ConsoleRole
    publish_for_test(paged)
    monkeypatch.setattr(main,'web_auth_settings',load_web_auth_settings({'RAIJIN_WEB_AUTH_MODE':'local',
        'RAIJIN_WEB_BIND_HOST':'127.0.0.1','RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED':'false'}))
    monkeypatch.setattr(main,'SessionLocal',sessionmaker(bind=paged.engine))
    with Session(paged.engine)as session:
        viewer=main.ConsoleUser(username='saved-viewer',password_hash='fixture',role=ConsoleRole.VIEWER)
        session.add(viewer);session.flush();now=main.utcnow()
        session.add(main.ConsoleSession(user_id=viewer.id,token_hash=main.hash_opaque_token('saved-viewer-token'),
            csrf_hash=main.hash_opaque_token('csrf'),last_seen_at=now,idle_expires_at=now+timedelta(minutes=5),
            expires_at=now+timedelta(hours=1)))
        session.commit()
    def request_session():
        with Session(paged.engine)as session:yield session
    previous=dict(main.app.dependency_overrides)
    main.app.dependency_overrides[main.get_session]=request_session
    async def requests():
        import httpx
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app),base_url='http://testserver')as client:
            path='/api/waves/1/report/archive/page'
            params=dict(cursor=collection(paged)['cursor'])
            anonymous=await client.get(path,params=params)
            file_path='/api/waves/1/report/archive/file'
            file_params=dict(cursor=paged.preview['archive_pages']['files'][0]['cursor'])
            anonymous_file=await client.get(file_path,params=file_params)
            client.cookies.set(main.CONSOLE_SESSION_COOKIE,'saved-viewer-token')
            from report_page_contention import resume_page
            resumed = await resume_page(client, paged.engine, path, params)
            assert resumed.json()['returned'] == 10
            assert resumed.json()['items'] == (await client.get(path, params=params)).json()['items']
            return anonymous,await client.get(path,params=params),await client.get('/api/waves/999/report/archive/page',params=params),anonymous_file,await client.get(file_path,params=file_params)
    try:anonymous,valid,missing,anonymous_file,valid_file=asyncio.run(requests())
    finally:
        main.app.dependency_overrides.clear();main.app.dependency_overrides.update(previous)
    assert anonymous.status_code==401 and missing.status_code==404
    assert anonymous_file.status_code==401
    assert valid.status_code==200 and valid.json()['returned']==10
    assert valid.headers['Cache-Control']=='no-store'
    assert valid_file.status_code==200 and valid_file.content==json.dumps(paged.saved,ensure_ascii=False).encode('utf-8')
    assert valid_file.headers['Content-Length']==str(len(valid_file.content))
    assert valid_file.headers['Content-Disposition']=='attachment; filename="wave-1-saved-report.json"'
