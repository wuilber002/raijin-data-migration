"""Complete immutable evidence is streamed from bounded parts, never rebuilt."""

import asyncio
from dataclasses import replace
import json
import time

import pytest
from fastapi import HTTPException
from sqlalchemy import event,update,text
from sqlalchemy.exc import DBAPIError
from sqlalchemy.orm import Session

from app import main,console_archive_files as files,console_archive_pages as pages
from app import console_read_models as rm,console_recovery_fragments as source
from test_console_archive_pages import paged,publish_for_test,collection
from test_console_archive_index import captured,indexed,finish,session
from test_console_batch_driver import isolated_database_advisory_key


def expected(value,field):
    return (json.dumps(value.saved,ensure_ascii=False)if field=='report_json'else value.bodies[field]).encode('utf-8')


def prepare(value,field):
    marker=next(item for item in value.preview['archive_pages']['files']if item['field']==field)
    with value.engine.connect()as connection:
        return files.prepare(connection,rm.state(connection),1,marker['cursor'])


def test_complete_json_objects_and_manifest_are_exact_with_only_bounded_read_queries(paged):
    statements=[]
    def record(_c,_cu,sql,*_):statements.append(' '.join(sql.lower().split()))
    event.listen(paged.engine,'before_cursor_execute',record)
    try:
        for field in source.FIELDS:
            resource=prepare(paged,field)
            chunks=list(resource.chunks(paged.engine))
            assert all(isinstance(chunk,bytes)and len(chunk)<=source.PART_CHARS*4 for chunk in chunks)
            assert b''.join(chunks)==expected(paged,field)
            assert int(resource.headers['Content-Length'])==len(expected(paged,field))
            assert resource.headers['X-Raijin-Artifact-Chain-SHA256']==resource.document['checksum']
            assert 'attachment;'in resource.headers['Content-Disposition']
    finally:event.remove(paged.engine,'before_cursor_execute',record)
    controls={'set transaction read only',"set local statement_timeout='2000ms'","set local lock_timeout='250ms'"}
    assert all(sql in controls or sql.startswith(('select ','pragma main.table_info(','pragma temp.table_info('))for sql in statements)
    assert not any(' from '+table+' 'in sql or ' join '+table+' 'in sql for sql in statements
        for table in ('objects','tasks','transfer_queue_items','restore_attempts'))
    original=[sql for sql in statements if ' from wave_recovery_snapshots 'in sql]
    assert original and not any(field in sql for sql in original for field in source.FIELDS)
    parts=[sql for sql in statements if ' from console_recovery_fragments 'in sql]
    assert parts and all('substr('in sql and 'part_id ='in sql and 'artifact_id ='in sql for sql in parts)


def test_last_part_is_withheld_when_whole_file_integrity_fails_and_no_connection_is_held_at_yield(paged):
    resource=prepare(paged,'report_json')
    bad=replace(resource,document=dict(resource.document,checksum='0'*64))
    stream=bad.chunks(paged.engine);delivered=[]
    pool=paged.engine.pool
    baseline=pool.checkedout()if hasattr(pool,'checkedout')else None
    with pytest.raises(rm.ArchivePending):
        while True:
            delivered.append(next(stream))
            if baseline is not None:assert pool.checkedout()==baseline
    assert sum(map(len,delivered))<int(resource.headers['Content-Length'])
    stream.close()
    if baseline is not None:assert pool.checkedout()==baseline


def test_admitted_immutable_file_keeps_its_identity_when_root_advances(paged):
    resource=prepare(paged,'report_json')
    with paged.engine.begin()as connection:
        current=rm.state(connection)
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(version=current['version']+100,generation='d'*32))
    assert b''.join(resource.chunks(paged.engine))==expected(paged,'report_json')
    assert resource.headers['X-Raijin-Archive-Generation']!='d'*32


def test_empty_saved_file_has_zero_length_and_needs_no_part_query():
    class NoDatabase:
        def connect(self):pytest.fail('Empty immutable file opened a database connection')
    resource=files.File(wave=1,field='manifest_csv',generation='a'*32,source_version=1,
        document=dict(artifact_id='b'*32,chars=0,bytes=0,parts=0,checksum=source.INITIAL_CHAIN))
    assert list(resource.chunks(NoDatabase()))==[] and resource.headers['Content-Length']=='0'


def test_stream_and_metadata_lock_waits_are_bounded_without_connection_leaks(paged):
    if paged.engine.dialect.name!='postgresql':pytest.skip('PostgreSQL relation locks')
    resource=prepare(paged,'report_json');publish_for_test(paged)
    with paged.engine.begin()as blocker:
        blocker.execute(text('LOCK TABLE console_recovery_fragments IN ACCESS EXCLUSIVE MODE'))
        baseline=paged.engine.pool.checkedout();started=time.monotonic()
        with pytest.raises(DBAPIError)as error:next(resource.chunks(paged.engine))
        assert error.value.orig.sqlstate=='55P03'and time.monotonic()-started<3
        assert paged.engine.pool.checkedout()==baseline
    marker=paged.preview['archive_pages']['files'][0]
    with paged.engine.begin()as blocker:
        blocker.execute(text('LOCK TABLE waves IN ACCESS EXCLUSIVE MODE'))
        started=time.monotonic()
        with Session(paged.engine)as session:
            with pytest.raises(HTTPException)as error:main.wave_archived_report_file(1,marker['cursor'],session)
        assert error.value.status_code==503 and time.monotonic()-started<3


def test_route_requires_parent_publication_file_token_and_never_recalculates(paged,monkeypatch):
    marker=paged.preview['archive_pages']['files'][0]
    with Session(paged.engine)as session:
        with pytest.raises(HTTPException)as missing:main.wave_archived_report_file(1,marker['cursor'],session)
        assert missing.value.status_code==503
    publish_for_test(paged)
    def forbidden(*_,**__):pytest.fail('Download recalculated report or consolidated')
    monkeypatch.setattr(main,'_calculate_wave_report',forbidden);monkeypatch.setattr(rm,'consume',forbidden)
    with Session(paged.engine)as session:
        for token in ('invalid',collection(paged)['cursor']):
            with pytest.raises(HTTPException)as invalid:main.wave_archived_report_file(1,token,session)
            assert invalid.value.status_code==400
        response=main.wave_archived_report_file(1,marker['cursor'],session)
        assert not session.in_transaction()  # Metadata uses its own short session.
    # SingletonThreadPool :memory: is confined to the fixture's thread. Real
    # ASGI streaming is exercised on PostgreSQL, as are the HTTP VIEWER checks;
    # synchronous bounded chunks are tested on both databases above.
    if paged.engine.dialect.name=='postgresql':
        async def consume():return b''.join([chunk async for chunk in response.body_iterator])
        assert asyncio.run(consume())==expected(paged,'report_json')
    assert response.headers['Content-Length']==marker['size_bytes']
    with paged.engine.connect()as connection:
        with pytest.raises(ValueError):pages.continuation(connection,rm.state(connection),1,marker['cursor'])
