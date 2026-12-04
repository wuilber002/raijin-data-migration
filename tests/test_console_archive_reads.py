"""Published recovery reads and the real private waves serializer, no cloud."""

import json
import random
from types import SimpleNamespace

import pytest
from sqlalchemy import delete, event, select, text, update
from sqlalchemy.orm import Session

from app import main, console_read_models as rm, console_read_panels as panels
from app import console_archive_reads as reads, console_archive_index as index
from app import console_recovery_fragments as source
from test_console_archive_index import captured, indexed, head, finish, session
from test_console_batch_driver import isolated_database_advisory_key


def test_summary_is_exact_with_large_unrelated_text_and_readonly_storage(indexed):
    statements=[]
    with indexed.engine.begin() as connection:
        if connection.dialect.name=='postgresql':connection.execute(text('SET TRANSACTION READ ONLY'))
        def record(_c,_cu,sql,*_):statements.append(' '.join(sql.lower().split()))
        event.listen(connection,'before_cursor_execute',record)
        try:
            view=reads.View(connection,rm.state(connection),1)
            summary=view.summary()
            view.finish()
            assert summary=={key:json.loads(indexed.bodies['report_json'])[key]for key in ('objects','bytes','summary')}
        finally:event.remove(connection,'before_cursor_execute',record)
    assert all(sql.startswith(('select ','pragma main.table_info(','pragma temp.table_info('))for sql in statements)
    originals=[sql for sql in statements if ' from wave_recovery_snapshots 'in sql]
    assert originals and not any(field in sql for sql in originals for field in source.FIELDS)
    assert not any(token in sql for sql in statements for token in ('count(', 'sum(', 'group by'))
    fragments=[sql for sql in statements if ' from console_recovery_fragments 'in sql]
    assert len(fragments)==1  # Repeated scalar reads share one bounded part.


def test_children_continue_to_all_rows_without_decoding_array(indexed):
    with indexed.engine.begin() as connection:
        view=reads.View(connection,rm.state(connection),1)
        after,ids=None,[]
        for _ in range(10):
            page=view.children('objects_json',after=after,limit=3)
            assert page['total']==12 and len(page['items'])<=3
            ids.extend(value['node_id']for value in page['items'])
            after=page['next']
            if after is None:break
        assert len(ids)==len(set(ids))==12
        for identity in ids:
            node=view.node('objects_json',identity)
            assert node['kind']=='object'
            child=view.field('objects_json',identity,'id')
            assert view.scalar('objects_json',child['node_id'])==len([value for value in ids if value<=identity])
        view.finish()


def test_raw_pages_preserve_unicode_and_csv_without_full_blob_or_scalar(indexed):
    with indexed.engine.begin() as connection:
        view=reads.View(connection,rm.state(connection),1)
        for field in source.FIELDS:
            chunks=[]
            for start in range(0,view.document(field)['chars'],7001):
                chunks.append(view.raw(field,start,limit=7001))
                assert len(view._parts)<=reads.PART_CACHE
            assert ''.join(chunks)==indexed.bodies[field]
            assert view.raw(field,view.document(field)['chars'])==''
        tasks=view.field('report_json',1,'tasks')
        task=view.children('report_json',tasks['node_id'],limit=1)['items'][0]
        error=view.field('report_json',task['node_id'],'error')
        assert error['chars']==len(json.loads(indexed.bodies['report_json'])['tasks'][0]['error'])
        with pytest.raises(reads.ValueTooLarge):view.scalar('report_json',error['node_id'])
        with pytest.raises(ValueError,match='Containers'):view.scalar('report_json',1)
        view.finish()


def test_original_change_during_view_discards_result_instead_of_mixing(indexed):
    with indexed.engine.begin() as connection:
        view=reads.View(connection,rm.state(connection),1)
        assert view.summary()['objects']==12
        connection.execute(update(main.WaveRecoverySnapshot).where(main.WaveRecoverySnapshot.wave_id==1).values(report_json='{}'))
        with pytest.raises(rm.ArchivePending):view.finish()
        with pytest.raises(rm.ArchivePending):reads.View(connection,rm.state(connection),1)


def test_missing_or_future_index_never_reads_original_body(indexed):
    with indexed.engine.begin() as connection:
        current=rm.state(connection)
        connection.execute(update(index.heads).values(protocol=999))
        with pytest.raises(rm.ArchivePending):reads.View(connection,current,1)
        connection.execute(delete(index.heads))
        with pytest.raises(rm.ArchivePending):reads.View(connection,current,1)


def test_invalid_limits_and_missing_nodes_are_explicit_not_empty_pages(indexed):
    with indexed.engine.begin() as connection:
        view=reads.View(connection,rm.state(connection),1)
        for limit in (True,0,reads.MAX_PAGE+1):
            with pytest.raises(ValueError):view.children('objects_json',limit=limit)
        for start,limit in ((-1,1),(True,1),(0,reads.MAX_RAW+1)):
            with pytest.raises(ValueError):view.raw('report_json',start,limit=limit)
        with pytest.raises(rm.ArchivePending):view.node('report_json',999999)


def test_private_waves_serializer_uses_archive_summary_not_original_texts(indexed):
    with Session(indexed.engine) as session:
        expected=main.list_waves(1,session=session)
    statements=[]
    with indexed.engine.begin() as connection, panels.building(connection,rm.state(connection)['tenant_id']) as view:
        def record(_c,_cu,sql,*_):statements.append(' '.join(sql.lower().split()))
        event.listen(connection,'before_cursor_execute',record)
        try:actual=main.list_waves(1,session=view.session)
        finally:event.remove(connection,'before_cursor_execute',record)
        assert not view.session.dirty and not view.session.new
    assert actual==expected
    queries=[sql for sql in statements if ' from wave_recovery_snapshots 'in sql]
    assert queries and not any(field in sql for sql in queries for field in source.FIELDS)
    assert actual[0]['status']=='SUPERSEDED' and actual[0]['objects']==12
    assert actual[0]['can_delete']is False


def test_pending_legacy_archive_preserves_published_waves_instead_of_zero(indexed):
    for _ in range(80):
        rm.consume(indexed.engine,batch_size=40,budget_seconds=30)
        with indexed.engine.connect() as connection:
            current=rm.state(connection)
            before=connection.scalar(select(rm.snapshots.c.payload_json).where(rm.snapshots.c.tenant_id==current['tenant_id'],
                rm.snapshots.c.scope_type=='ui/waves',rm.snapshots.c.scope_id==1))
            if before is not None:break
    assert before is not None
    with indexed.engine.begin() as connection:
        connection.execute(update(main.WaveRecoverySnapshot).values(report_json='{}'))
    for _ in range(60):
        rm.consume(indexed.engine,batch_size=30,budget_seconds=30)
        with indexed.engine.connect() as connection:
            job=connection.execute(select(rm.facts.panel_jobs).where(rm.facts.panel_jobs.c.family=='waves',
                rm.facts.panel_jobs.c.scope_id==1)).mappings().first()
            if job and job['error_code']=='ARCHIVE_PENDING':break
    else:pytest.fail('Legacy recovery was not held explicitly pending')
    with indexed.engine.connect() as connection:
        assert connection.scalar(select(rm.snapshots.c.payload_json).where(rm.snapshots.c.tenant_id==current['tenant_id'],
            rm.snapshots.c.scope_type=='ui/waves',rm.snapshots.c.scope_id==1))==before
        assert job['attempts']==0


def test_missing_derived_child_cannot_look_like_a_complete_page(indexed):
    with indexed.engine.begin() as connection:
        current=rm.state(connection)
        artifact=json.loads(head(indexed)['bundle_json'])['fields']['objects_json']['artifact_id']
        connection.execute(delete(index.nodes).where(index.nodes.c.tenant_id==current['tenant_id'],
            index.nodes.c.artifact_id==artifact,index.nodes.c.parent_id==1,index.nodes.c.member_index==11))
        view=reads.View(connection,current,1)
        with pytest.raises(rm.ArchivePending,match='cobertura'):view.children('objects_json',limit=20)


def test_object_pagination_keeps_duplicate_fields_but_lookup_uses_last_occurrence(indexed):
    bodies=dict(indexed.bodies,report_json='{"wave_id":1,"objects":1,"objects":12,"bytes":42,"summary":{"transferred_files":5,"transferred_bytes":9}}')
    with indexed.engine.begin() as connection:
        connection.execute(update(main.WaveRecoverySnapshot).values(**bodies))
        source.record(connection,1,bodies,rm.now())
    finish(indexed)
    with indexed.engine.begin() as connection:
        view=reads.View(connection,rm.state(connection),1)
        after,seen,keys=None,None,[]
        for _ in range(10):
            page=view.children('report_json',after=after,seen=seen,limit=2)
            keys.extend(json.loads(row['key_json'])for row in page['items'])
            after,seen=page['next'],page['seen']
            if after is None:break
        assert keys==['wave_id','objects','objects','bytes','summary']
        assert view.summary()==dict(objects=12,bytes=42,summary=dict(transferred_files=5,transferred_bytes=9))
        view.finish()


def test_generation_or_capture_change_during_read_is_not_a_valid_result(indexed):
    with indexed.engine.begin() as connection:
        current=rm.state(connection)
        for field,value in (('state','SUSPENDED'),('capture_enabled',False),('baseline_complete',False)):
            with pytest.raises(rm.ArchivePending):reads.View(connection,dict(current,**{field:value}),1)
        view=reads.View(connection,current,1)
        view.summary()
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(state='SUSPENDED'))
        with pytest.raises(rm.ArchivePending):view.finish()
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(state='SHADOW',generation='f'*32))
        with pytest.raises(rm.ArchivePending):view.finish()


def test_publication_replacement_inside_context_discards_values(indexed):
    with indexed.engine.begin() as connection:
        current=rm.state(connection)
        with pytest.raises(rm.ArchivePending):
            with reads.View(connection,current,1) as view:
                assert view.summary()['objects']==12
                connection.execute(update(index.heads).values(source_version=current['version']+20))


def test_corrupt_scalar_type_is_not_silently_reinterpreted(indexed):
    with indexed.engine.begin() as connection:
        view=reads.View(connection,rm.state(connection),1)
        count=view.field('report_json',1,'objects')
        connection.execute(update(index.nodes).where(index.nodes.c.tenant_id==view.current['tenant_id'],
            index.nodes.c.artifact_id==view.document('report_json')['artifact_id'],index.nodes.c.node_id==count['node_id'])
            .values(kind='string',chars=2))
        with pytest.raises(rm.ArchivePending):view.scalar('report_json',count['node_id'])


def test_actual_child_and_member_queries_stay_indexed_under_large_surrounding_history(indexed):
    if indexed.engine.dialect.name!='postgresql':pytest.skip('PostgreSQL storage/index proof')
    with indexed.engine.begin() as connection:
        current=rm.state(connection)
        bundle=json.loads(connection.scalar(select(index.heads.c.bundle_json)))
        for field in ('report_json','objects_json'):
            connection.execute(text('INSERT INTO console_archive_nodes '
                '(tenant_id,artifact_id,node_id,parent_id,key_json,member_index,kind,start,"end",items,chars) '
                "SELECT :tenant,:artifact,100000+id,50000,:key,CASE WHEN :array THEN id ELSE NULL END,"
                "'number',0,1,NULL,NULL FROM generate_series(1,20000) id"),dict(tenant=current['tenant_id'],
                    artifact=bundle['fields'][field]['artifact_id'],key=None if field=='objects_json' else '"extra"',
                    array=field=='objects_json'))
        connection.execute(text('ANALYZE console_archive_nodes'))
    with indexed.engine.begin() as connection:
        connection.execute(text('SET TRANSACTION READ ONLY'))
        queries=[]
        def record(_c,_cu,sql,parameters,*_):
            normalized=' '.join(sql.lower().split())
            if ' from console_archive_nodes 'in normalized and 'parent_id ='in normalized and 'order by'in normalized:
                queries.append((sql,parameters))
        event.listen(connection,'before_cursor_execute',record)
        try:
            with reads.View(connection,rm.state(connection),1) as view:
                assert len(view.children('objects_json',limit=3)['items'])==3
                assert len(view.children('report_json',limit=3)['items'])==3
                assert view.field('report_json',1,'objects')['kind']=='number'
        finally:event.remove(connection,'before_cursor_execute',record)
        assert len(queries)==3
        for sql,parameters in queries:
            plan=connection.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+sql,parameters).scalar()[0]['Plan']
            assert sum(plan.get(kind+' '+action+' Blocks',0)for kind in ('Shared','Local')for action in ('Hit','Read'))<30
            while plan['Node Type']=='Limit':plan=plan['Plans'][0]
            assert plan['Node Type']in{'Index Scan','Index Only Scan'},json.dumps(dict(sql=sql,plan=plan))
            assert plan['Actual Rows']<=4 and plan.get('Rows Removed by Filter',0)==0


def test_promoted_waves_get_uses_only_final_snapshot_not_even_archive_tree(indexed,monkeypatch):
    for _ in range(80):
        rm.consume(indexed.engine,batch_size=50,budget_seconds=30)
        with indexed.engine.connect() as connection:
            current=rm.state(connection)
            pending=connection.execute(select(rm.facts.panel_jobs.c.family).where(
                rm.facts.panel_jobs.c.tenant_id==current['tenant_id'],rm.facts.panel_jobs.c.family=='waves',
                rm.facts.panel_jobs.c.scope_id==1)).first()
            if pending is None:break
    else:pytest.fail('Waves publication did not settle')
    assert panels.configure_reader(indexed.engine,'waves',1,promote=True)['matches']
    def forbidden(*_,**__):pytest.fail('GET attempted archive composition')
    monkeypatch.setattr(reads,'View',forbidden)
    statements=[]
    with indexed.engine.begin() as connection:
        if connection.dialect.name=='postgresql':connection.execute(text('SET TRANSACTION READ ONLY'))
        def record(_c,_cu,sql,*_):statements.append(' '.join(sql.lower().split()))
        event.listen(connection,'before_cursor_execute',record)
        try:
            with Session(bind=connection) as session:
                body=main.list_waves(1,session=session)
                assert not session.new and not session.dirty
                assert body[0]['status']=='SUPERSEDED'and body[0]['objects']==12
        finally:event.remove(connection,'before_cursor_execute',record)
    assert all(sql.startswith(('select ','pragma main.table_info(','pragma temp.table_info('))for sql in statements)
    assert not any(' from '+table+' 'in sql or ' join '+table+' 'in sql for sql in statements
        for table in ('wave_recovery_snapshots','objects','transfer_queue_items','console_archive_nodes','console_recovery_fragments'))


@pytest.mark.parametrize('escaped',[False,True])
def test_large_string_pages_decode_all_escapes_without_splitting_surrogate_pairs(indexed,escaped):
    report=json.loads(indexed.bodies['report_json'])
    if escaped:
        bodies=dict(indexed.bodies,report_json=json.dumps(report,ensure_ascii=True))
        with indexed.engine.begin() as connection:
            connection.execute(update(main.WaveRecoverySnapshot).values(**bodies))
            source.record(connection,1,bodies,rm.now())
        finish(indexed)
    with indexed.engine.begin() as connection, reads.View(connection,rm.state(connection),1) as view:
        tasks=view.field('report_json',1,'tasks')
        task=view.children('report_json',tasks['node_id'],limit=1)['items'][0]
        error=view.field('report_json',task['node_id'],'error')
        position,chunks=None,[]
        for _ in range(1000):
            page=view.text('report_json',error['node_id'],after=position,limit=257)
            assert len(page['text'])<=257 and len(view._parts)<=reads.PART_CACHE
            assert not any(0xd800<=ord(char)<=0xdfff for char in page['text'])
            chunks.append(page['text'])
            assert page['read_chars']==sum(map(len,chunks))
            position=page['next']
            if position is None:break
        else:pytest.fail('String paging made no progress')
        assert ''.join(chunks)==report['tasks'][0]['error']
        assert page['total_chars']==page['read_chars']==len(report['tasks'][0]['error'])


def test_string_paging_rejects_invalid_positions_and_incomplete_coverage(indexed):
    with indexed.engine.begin() as connection, reads.View(connection,rm.state(connection),1) as view:
        tasks=view.field('report_json',1,'tasks')
        task=view.children('report_json',tasks['node_id'],limit=1)['items'][0]
        node=view.field('report_json',task['node_id'],'error')
        for position in ([True,0],[-1,0],[0,-1],['1',0],[0]):
            with pytest.raises(ValueError):view.text('report_json',node['node_id'],after=position)
        for limit in (True,0,11,reads.MAX_RAW+1):
            with pytest.raises(ValueError):view.text('report_json',node['node_id'],limit=limit)
        with pytest.raises(ValueError):view.text('report_json',1)
        with pytest.raises(rm.ArchivePending):view.text('report_json',node['node_id'],
            after=[node['end']-node['start']-2,node['chars']-1])


def test_string_page_token_boundaries_match_stdlib_without_database_or_whole_value_state():
    rng=random.Random(2026)
    values=['','😀','a\\"\n\r\t\b\f/','\ud800','\udc00','\ud800\udc00','\ud800x\udc00',
        '\ud800\ud800\udc00','a'*11+'😀'*3+'z'*19]
    alphabet='abc0129\\"/\n\r\t😀é\b\f'
    values += [''.join(rng.choice(alphabet)for _ in range(size))for size in (13,27,100,511)]
    for value in values:
        for escaped in (False,True):
            raw=json.dumps(value,ensure_ascii=escaped)
            expected=json.loads(raw)
            view=SimpleNamespace(node=lambda *_:dict(kind='string',start=0,end=len(raw),chars=len(expected)),
                raw=lambda _field,start=0,limit=reads.MAX_RAW:raw[start:start+limit])
            for limit in range(12,32):
                after,chunks=None,[]
                for _ in range(len(raw)+1):
                    page=reads.View.text(view,'report_json',1,after=after,limit=limit)
                    chunks.append(page['text'])
                    assert len(page['text'])<=limit
                    assert page['read_chars']==sum(map(len,chunks))
                    after=page['next']
                    if after is None:break
                else:pytest.fail('String decoder did not make bounded progress')
                assert ''.join(chunks)==expected
