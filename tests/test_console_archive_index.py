"""Immutable fragment capture + the actual admitted Root journal, no cloud."""

from datetime import datetime, timedelta, timezone
import json
import time
from types import SimpleNamespace

import pytest
from sqlalchemy import delete, event, func, insert, select, text, update
from sqlalchemy.exc import DBAPIError

from app import main, console_read_models as rm, console_archive_index as index
from app import console_recovery_fragments as source, console_generation_cleanup as cleanup
from test_restored_transfer_priority import session
from test_console_batch_driver import isolated_database_advisory_key

AT=datetime(2026,12,3,12,tzinfo=timezone.utc)


@pytest.fixture
def captured(session):
    engine=session.bind
    with engine.begin()as connection:rm.install(connection)
    session.add(main.RuntimeSettings(id=1,cost_estimation_enabled=False))
    session.add(main.Source(id=1,name='archived-source',s3_bucket='bucket',aws_region='us-east-1',destination_bucket='dest'))
    session.flush()
    session.add(main.DynamicPipelineRun(id=1,source_id=1,target_max_bytes=1000000,target_transfer_seconds=3600,max_objects=100,
        restore_days=4,restore_tier='BULK',restore_horizon_waves=2))
    session.add(main.Wave(id=1,source_id=1,name='archived-wave',max_bytes=1000000,restore_days=4,restore_tier='BULK',status='SUPERSEDED'))
    session.flush()
    rows=[dict(id=i,key='a/😀/'+str(i),size_bytes=2**55+i,state='WAVE_ASSIGNED',etag=None,storage_class='DEEP_ARCHIVE')for i in range(1,13)]
    bodies=dict(report_json=json.dumps(dict(wave_id=1,objects=len(rows),bytes=sum(row['size_bytes']for row in rows),
        summary=dict(transferred_files=0,transferred_bytes=0),tasks=[dict(id=1,error='large 😀\\"\n'*2500)]),ensure_ascii=False),
        objects_json=json.dumps(rows,ensure_ascii=False),manifest_csv='bucket,a%2Fkey\n'*900)
    session.add(main.WaveRecoverySnapshot(wave_id=1,successor_run_id=1,created_at=AT,**bodies));session.flush()
    refs=source.record(session.connection(),1,bodies,AT)
    session.commit()
    return SimpleNamespace(engine=engine,bodies=bodies,refs=refs)


def finish(value,size=40):
    used=[]
    for _ in range(350):
        step=rm.consume(value.engine,batch_size=size,budget_seconds=30)
        assert step['processed']+step['inventory_processed']<=size
        assert step['archive_processed']<=size
        used.append(step)
        with value.engine.connect()as connection:
            current=rm.state(connection)
            failed = connection.execute(select(index.jobs).where(
                index.jobs.c.tenant_id == current['tenant_id'], index.jobs.c.failures > 0)).mappings().first()
            if failed and failed['error_code'] != 'ProjectionUnavailable':
                # Surface the original producer traceback instead of spending
                # all fixture iterations waiting on its deliberate backoff.
                index._step(connection, current, dict(failed), rm.now(), size, time.monotonic()+30)
            if current['state']=='SHADOW'and not index.pending(connection,current)and not rm.capture_namespace.pending(connection,current['tenant_id']):
                return used
    with value.engine.connect()as connection:diagnostic=index.diagnostics(connection,rm.state(connection))
    pytest.fail('Archive Root did not settle: '+str(diagnostic))


@pytest.fixture
def indexed(captured):
    rm.start_bootstrap(captured.engine,source_id=1)
    finish(captured)
    return captured


def head(value):
    with value.engine.connect()as connection:
        current=rm.state(connection)
        row=connection.execute(select(index.heads).where(index.heads.c.tenant_id==current['tenant_id'],index.heads.c.wave_id==1)).mappings().one()
        return dict(row)


def test_capture_is_exact_fragmented_and_immutable_without_rewriting_legacy_bodies(captured):
    with captured.engine.begin()as connection:
        bundle=source.bundle(connection,1)
        for kind in source.FIELDS:
            doc=bundle['fields'][kind]
            reconstructed=''.join(source.part(connection,doc,i)[0]for i in range(doc['parts']))
            assert reconstructed==captured.bodies[kind]
            assert doc['bytes']==len(reconstructed.encode('utf-8'))and doc['chars']==len(reconstructed)
            assert connection.scalar(select(main.WaveRecoverySnapshot.__table__.c[kind]).where(main.WaveRecoverySnapshot.wave_id==1))==reconstructed
        for table,mutation in ((source.fragments,dict(body='changed')),(source.documents,dict(chars=0))):
            for operation in ('update','delete'):
                with pytest.raises(DBAPIError):
                    with connection.begin_nested():
                        connection.execute(update(table).values(**mutation)if operation=='update'else delete(table))
        for table in source.metadata.tables.values():
            assert table.name not in cleanup.TABLES
            with pytest.raises(ValueError):cleanup._table(table.name)


def test_source_reads_are_bounded_pk_metadata_not_original_texts_and_allow_readonly_pg(captured):
    statements=[]
    def record(_c,_cu,sql,*_):statements.append(' '.join(sql.lower().split()))
    with captured.engine.begin()as connection:
        if connection.dialect.name=='postgresql':connection.execute(text('SET TRANSACTION READ ONLY'))
        event.listen(connection,'before_cursor_execute',record)
        try:
            body=source.bundle(connection,1)
            source.part(connection,body['fields']['report_json'],0)
        finally:event.remove(connection,'before_cursor_execute',record)
    assert all(sql.startswith(('select ', 'pragma main.table_info(', 'pragma temp.table_info('))
        for sql in statements), statements
    originals=[sql for sql in statements if ' from wave_recovery_snapshots 'in sql]
    assert originals and all(not any(field in sql for field in source.FIELDS)for sql in originals)
    parts=[sql for sql in statements if ' from console_recovery_fragments 'in sql]
    assert len(parts)==1 and 'substr('in parts[0]and'part_id ='in parts[0]
    assert not any(token in sql for sql in statements for token in ('count(', 'sum(', 'group by'))


def test_original_change_and_capture_gap_never_make_old_fragments_current(captured):
    with captured.engine.begin()as connection:
        previous=source.stamp(connection,1)
        connection.execute(update(main.WaveRecoverySnapshot).where(main.WaveRecoverySnapshot.wave_id==1).values(report_json='{}'))
        assert source.stamp(connection,1)!=previous
        with pytest.raises(rm.ProjectionUnavailable):source.bundle(connection,1)
        if connection.dialect.name=='postgresql':
            connection.execute(text('DROP TRIGGER '+source.TRIGGER+' ON wave_recovery_snapshots'))
        else:
            connection.execute(text('DROP TRIGGER '+source.TRIGGER+'_update'))
        assert not source.ready(connection)
        old_tracking=connection.scalar(select(source.control.c.tracking))
        source.install(connection)
        assert connection.scalar(select(source.control.c.tracking))!=old_tracking
        with pytest.raises(rm.ProjectionUnavailable):source.bundle(connection,1)


def test_immutable_guard_gap_rotates_tracking_and_never_silently_trusts_old_artifact(captured):
    with captured.engine.begin() as connection:
        before=source.stamp(connection,1)
        trigger=source.fragments.name+'_immutable'
        if connection.dialect.name=='postgresql':
            connection.execute(text('DROP TRIGGER '+trigger+' ON '+source.fragments.name))
        else:
            connection.execute(text('DROP TRIGGER '+trigger+'_update'))
        assert not source.ready(connection)
        assert source.install(connection)
        assert source.stamp(connection,1)['tracking']!=before['tracking']
        with pytest.raises(rm.ProjectionUnavailable):source.bundle(connection,1)


def test_optional_capture_uninstalled_future_protocol_and_failure_do_not_cancel_recovery(captured,monkeypatch,caplog):
    with captured.engine.begin()as connection:
        connection.execute(update(source.control).values(protocol=999))
        assert source.install(connection)is False
        assert source.maybe_record(connection,1,captured.bodies,AT)is None
        assert connection.scalar(select(source.control.c.protocol))==999
        connection.execute(update(source.control).values(protocol=source.VERSION))
        def broken(*_,**__):raise RuntimeError('private body must not appear in log')
        monkeypatch.setattr(source,'record',broken)
        assert source.maybe_record(connection,1,captured.bodies,AT)is None
        assert connection.scalar(select(main.WaveRecoverySnapshot.wave_id))==1
        assert 'RuntimeError' in caplog.text and 'private body' not in caplog.text


def test_operator_disabled_pg_immutable_guard_stays_disabled_and_closes_capture(captured):
    if captured.engine.dialect.name!='postgresql':pytest.skip('PostgreSQL trigger admission')
    with captured.engine.begin() as connection:
        trigger=source.fragments.name+'_immutable'
        connection.execute(text('ALTER TABLE '+source.fragments.name+' DISABLE TRIGGER '+trigger))
        assert not source.ready(connection)
        assert not source.install(connection)
        assert connection.scalar(text('SELECT tgenabled FROM pg_trigger WHERE tgrelid=to_regclass(:table) AND tgname=:name'),
            dict(table=source.fragments.name,name=trigger))=='D'
        assert source.maybe_record(connection,1,captured.bodies,AT)is None


def test_actual_root_publishes_three_fields_together_with_exact_spans_and_source_checksums(indexed):
    record=head(indexed)
    with indexed.engine.connect()as connection:
        current=rm.state(connection)
        assert record['generation']==current['generation']and record['source_version']<=current['version']
        bundle=json.loads(record['bundle_json'])
        assert set(bundle['fields'])==set(source.FIELDS)
        for kind in ('report_json','objects_json'):
            artifact=bundle['fields'][kind]['artifact_id']
            rows=list(connection.execute(select(index.nodes).where(index.nodes.c.tenant_id==current['tenant_id'],
                index.nodes.c.artifact_id==artifact).order_by(index.nodes.c.node_id)).mappings())
            assert rows and rows[0]['node_id']==1
            assert rows[0]['kind']==('object'if kind=='report_json'else'array')
            for node in rows:
                value=json.loads(indexed.bodies[kind][node['start']:node['end']])
                if node['kind']=='string':assert node['chars']==len(value)
                if node['kind']in{'object','array'}:assert node['items']==len(value)
        assert not index.pending(connection,current)
        assert source.bundle(connection,1)==bundle
        assert 'wave-report' in rm.panels.READERS and 'wave-report' not in rm.panels.FAMILIES


def test_index_commit_rollback_preserves_head_and_queue_without_partial_publication(indexed):
    before=head(indexed)
    with indexed.engine.begin()as connection:index.request(connection,rm.state(connection),1,AT)
    with pytest.raises(RuntimeError,match='crash'):
        with rm.projection_transaction(indexed.engine)as connection:
            current=rm.state(connection)
            assert index.guarded_advance(connection,current,rm.now(),3,deadline=time.monotonic()+30)<=3
            raise RuntimeError('crash')
    assert head(indexed)==before
    with indexed.engine.connect()as connection:
        job=connection.execute(select(index.jobs).where(index.jobs.c.wave_id==1)).mappings().one()
        assert job['processing_version']==0 and job['bundle_json']is None
    finish(indexed,size=3)
    assert head(indexed)['bundle_json']==before['bundle_json']


def test_replacement_retires_only_derived_nodes_and_keeps_original_and_immutable_evidence(indexed):
    before=head(indexed);old=json.loads(before['bundle_json'])
    changed=dict(indexed.bodies,report_json=json.dumps(dict(objects=0,bytes=0,summary=dict(transferred_files=0,transferred_bytes=0))),objects_json='[]')
    with indexed.engine.begin()as connection:
        connection.execute(update(main.WaveRecoverySnapshot).where(main.WaveRecoverySnapshot.wave_id==1).values(**changed))
        new=source.record(connection,1,changed,rm.now())
    finish(indexed,size=12)
    after=json.loads(head(indexed)['bundle_json'])
    assert{field:value['artifact_id']for field,value in after['fields'].items()}==new
    with indexed.engine.connect()as connection:
        current=rm.state(connection)
        for old_artifact in index._ids(old):
            assert not connection.execute(select(index.nodes.c.node_id).where(index.nodes.c.tenant_id==current['tenant_id'],index.nodes.c.artifact_id==old_artifact).limit(1)).first()
            assert connection.execute(select(source.documents.c.artifact_id).where(source.documents.c.artifact_id==old_artifact)).first()
        assert connection.scalar(select(main.WaveRecoverySnapshot.objects_json))=='[]'


def test_legacy_without_fragments_stays_pending_with_last_good_head_not_zero(indexed):
    before=head(indexed)
    with indexed.engine.begin()as connection:
        connection.execute(update(main.WaveRecoverySnapshot).where(main.WaveRecoverySnapshot.wave_id==1).values(report_json='{}'))
    for _ in range(40):
        rm.consume(indexed.engine,batch_size=30,budget_seconds=30)
        with indexed.engine.connect()as connection:
            job=connection.execute(select(index.jobs).where(index.jobs.c.wave_id==1)).mappings().first()
            if job and job['failures']:break
    else:pytest.fail('Missing normalized source was not diagnosed')
    assert job['error_code']=='ProjectionUnavailable'and head(indexed)==before
    with indexed.engine.connect()as connection:assert index.pending(connection,rm.state(connection))


def test_invalid_budget_and_expired_deadline_never_create_work(indexed):
    with indexed.engine.begin()as connection:
        current=rm.state(connection)
        for limit in (-1,True,513):
            with pytest.raises(ValueError):index.guarded_advance(connection,current,AT,limit,deadline=time.monotonic()+30)
        assert index.guarded_advance(connection,current,AT,0,deadline=time.monotonic()+30)==0
        assert index.guarded_advance(connection,current,AT,1,deadline=time.monotonic()-1)==0


def test_future_publication_protocol_is_preserved_not_downgraded(indexed):
    with indexed.engine.begin() as connection:
        connection.execute(update(index.heads).values(protocol=999))
        index.request(connection,rm.state(connection),1,AT)
    before=head(indexed)
    with rm.projection_transaction(indexed.engine) as connection:
        current=rm.state(connection)
        assert index.guarded_advance(connection,current,rm.now(),10,deadline=time.monotonic()+30)==1
        job=connection.execute(select(index.jobs)).mappings().one()
        assert job['failures']==1 and job['error_code']=='ProjectionUnavailable'
    assert head(indexed)==before


def test_future_seed_protocol_is_never_rewritten_or_consumed(indexed):
    with indexed.engine.begin() as connection:
        current=rm.state(connection)
        connection.execute(update(index.bootstrap).values(protocol=999))
        index.request(connection,current,1,AT)
        before=dict(connection.execute(select(index.jobs)).mappings().one())
        assert not index.work_pending(connection,current,rm.now())
        assert index.guarded_advance(connection,current,rm.now(),10,deadline=time.monotonic()+30)==0
        assert dict(connection.execute(select(index.jobs)).mappings().one())==before
        assert connection.scalar(select(index.bootstrap.c.protocol))==999


def test_corrupt_journal_is_quarantined_without_replacing_last_good_head(indexed):
    before=head(indexed)
    with indexed.engine.begin() as connection:
        current=rm.state(connection)
        index.request(connection,current,1,AT)
        connection.execute(update(index.jobs).values(bundle_json=before['bundle_json'],parser_json='{"v":999}'))
    with rm.projection_transaction(indexed.engine) as connection:
        current=rm.state(connection)
        assert index.guarded_advance(connection,current,rm.now(),5,deadline=time.monotonic()+30)==1
        job=connection.execute(select(index.jobs)).mappings().one()
        assert job['failures']==1 and job['parser_json']=='{"v":999}'
    assert head(indexed)==before


def test_maintenance_prevents_archive_progress_and_resume_keeps_pending_work(indexed):
    from app import maintenance
    with indexed.engine.begin() as connection:
        index.request(connection,rm.state(connection),1,AT)
        before=dict(connection.execute(select(index.jobs)).mappings().one())
    paused=maintenance.enter(indexed.engine,actor='test',reason='Local archive maintenance admission')
    assert paused['active']
    assert rm.consume(indexed.engine,batch_size=1,budget_seconds=30)['state']=='PAUSED'
    with indexed.engine.connect() as connection:
        assert dict(connection.execute(select(index.jobs)).mappings().one())==before
    for component in maintenance.COMPONENTS:
        assert maintenance.admit(indexed.engine,component,worker=True)is None
    maintenance.resume(indexed.engine,execution_id=paused['execution_id'])
    finish(indexed,size=3)


def test_optional_capture_readiness_failure_rolls_back_its_savepoint(captured,monkeypatch):
    def broken(connection):
        connection.execute(text('SELECT * FROM deliberately_missing_optional_capture_table'))
    with captured.engine.begin() as connection:
        monkeypatch.setattr(source,'ready',broken)
        assert source.maybe_record(connection,1,captured.bodies,AT)is None
        assert connection.scalar(select(main.Wave.id))==1


def test_capture_failure_after_fragment_writes_rolls_back_whole_optional_version(captured,monkeypatch):
    original=rm._upsert
    def fail_swap(connection,table,*args,**kwargs):
        if table is source.heads:raise RuntimeError('injected pointer swap failure')
        return original(connection,table,*args,**kwargs)
    with captured.engine.begin() as connection:
        before=source.bundle(connection,1)
        documents=list(connection.scalars(select(source.documents.c.artifact_id).order_by(source.documents.c.artifact_id)))
        fragments=list(connection.execute(select(source.fragments.c.artifact_id,source.fragments.c.part_id).order_by(
            source.fragments.c.artifact_id,source.fragments.c.part_id)))
        monkeypatch.setattr(rm,'_upsert',fail_swap)
        assert source.maybe_record(connection,1,captured.bodies,AT)is None
        assert source.bundle(connection,1)==before
        assert list(connection.scalars(select(source.documents.c.artifact_id).order_by(source.documents.c.artifact_id)))==documents
        assert list(connection.execute(select(source.fragments.c.artifact_id,source.fragments.c.part_id).order_by(
            source.fragments.c.artifact_id,source.fragments.c.part_id)))==fragments


def test_one_entity_root_budget_indexes_archive_despite_continuous_object_progress(indexed):
    before=head(indexed)['source_version']
    with indexed.engine.begin() as connection:
        bodies=dict(report_json='{"objects":1,"bytes":10}',objects_json='[{"id":1}]',manifest_csv='bucket,key\n')
        connection.execute(update(main.WaveRecoverySnapshot).where(main.WaveRecoverySnapshot.wave_id==1).values(**bodies))
        artifacts=source.record(connection,1,bodies,rm.now())
        connection.execute(insert(main.ObjectRecord).values(id=100,source_id=1,object_key='live-progress',
            size_bytes=1000000,state=main.ObjectState.DISCOVERED))
        index.request(connection,rm.state(connection),1,AT)
    for progress in range(512):
        with indexed.engine.begin() as connection:
            connection.execute(update(main.ObjectRecord).where(main.ObjectRecord.id==100)
                .values(transfer_progress_bytes=progress+1))
        step=rm.consume(indexed.engine,batch_size=1,budget_seconds=30)
        assert step['processed']+step['inventory_processed']<=1
        if head(indexed)['source_version']>before:
            break
    else:pytest.fail('Continuous object progress starved the archive Root lane')
    assert json.loads(head(indexed)['bundle_json'])['fields']['report_json']['artifact_id']==artifacts['report_json']


def test_fresh_job_is_not_delayed_by_producer_clock_skew_and_retry_is_not_early(indexed):
    with indexed.engine.begin() as connection:
        current=rm.state(connection)
        index.request(connection,current,1,AT+timedelta(days=30))
        assert index.work_pending(connection,current,AT)
        assert index._next(connection,current,AT)['wave_id']==1
        connection.execute(update(index.jobs).values(failures=1,retry_at=AT+timedelta(seconds=15)))
        assert index._next(connection,current,AT)is None
        assert index._next(connection,current,AT+timedelta(seconds=15))['wave_id']==1


def test_idle_late_seed_does_not_wait_for_a_revision_that_only_its_work_can_advance(indexed):
    with indexed.engine.begin() as connection:
        current=dict(rm.state(connection),version=1)
        connection.execute(update(index.bootstrap).values(cursor_id=0,done=False))
        assert connection.execute(select(index.jobs).limit(1)).first()is None
        assert index.guarded_advance(connection,current,rm.now(),1,deadline=time.monotonic()+30)==1
        assert connection.scalar(select(index.jobs.c.wave_id))==1
        assert connection.scalar(select(index.bootstrap.c.cursor_id))==1


def test_fragment_size_is_enforced_by_storage_not_only_reader_substring(captured):
    with captured.engine.begin() as connection:
        with pytest.raises(DBAPIError):
            with connection.begin_nested():
                connection.execute(insert(source.fragments).values(artifact_id='f'*32,part_id=0,
                    body='x'*(source.PART_CHARS+1),checksum='0'*64))
        assert source.ready(connection)


def test_reparent_outside_capture_retires_derived_head_but_not_saved_evidence(indexed):
    with indexed.engine.begin() as connection:
        original=source.bundle(connection,1)
        connection.execute(insert(main.Source).values(id=2,name='outside-pilot',s3_bucket='outside',
            aws_region='us-east-1',destination_bucket='dest'))
        connection.execute(update(main.Wave).where(main.Wave.id==1).values(source_id=2))
    finish(indexed,size=10)
    with indexed.engine.connect() as connection:
        assert connection.execute(select(index.heads).where(index.heads.c.wave_id==1)).first()is None
        assert source.bundle(connection,1)==original
        for artifact in index._ids(original):
            assert connection.scalar(select(source.documents.c.artifact_id).where(source.documents.c.artifact_id==artifact))==artifact


def test_namespace_cleanup_pages_remove_only_private_indexes_not_canonical_fragments(indexed):
    private='archive-cleanup-private'
    with indexed.engine.begin() as connection:
        current=rm.state(connection)
        before=source.bundle(connection,1)
        expected={}
        for table in index.metadata.tables.values():
            rows=[dict(row)for row in connection.execute(select(table).where(
                table.c.tenant_id==current['tenant_id'])).mappings()]
            expected[table.name]=rows
            if rows:
                connection.execute(insert(table),[dict(row,tenant_id=private)for row in rows])
        index.request(connection,dict(current,tenant_id=private),1,AT)
        connection.execute(insert(index.retired).values(tenant_id=private,artifact_id='f'*32,wave_id=1,cursor_id=0,queued_at=AT))
        for table in index.metadata.tables.values():
            assert cleanup._table(table.name)is table
            cursor=[]
            for _ in range(200):
                page,cursor=cleanup._page(connection,table,private,cursor,3)
                assert len(page)<=3
                cursor=json.loads(json.dumps(cursor))
                if len(page)<3:break
            else:pytest.fail('Bounded private namespace cleanup did not finish')
            assert [dict(row)for row in connection.execute(select(table).where(
                table.c.tenant_id==current['tenant_id'])).mappings()]==expected[table.name]
        assert source.bundle(connection,1)==before
        for field,document in before['fields'].items():
            assert ''.join(source.part(connection,document,part)[0]for part in range(document['parts']))==indexed.bodies[field]


def test_actual_storage_and_queue_probes_use_natural_bounded_indexes(indexed):
    if indexed.engine.dialect.name!='postgresql':
        pytest.skip('PostgreSQL storage/buffer proof')
    with indexed.engine.begin() as connection:
        current=rm.state(connection)
        connection.execute(text("INSERT INTO console_recovery_fragments(artifact_id,part_id,body,checksum) "
            "SELECT repeat('f',32),id,repeat('x',8192),repeat('0',64) FROM generate_series(1,20000) id"))
        connection.execute(text("INSERT INTO console_recovery_documents "
            "(artifact_id,wave_id,kind,protocol,stamp_json,chars,bytes,parts,checksum,created_at) "
            "SELECT md5('unused-doc-'||id::text),id+100,'report_json',1,'{}',0,0,0,repeat('0',64),CURRENT_TIMESTAMP "
            "FROM generate_series(1,20000) id"))
        connection.execute(text("INSERT INTO console_archive_jobs "
            "(tenant_id,wave_id,requested_version,processing_version,field_index,parser_json,verified_parts,verified_bytes,"
            "checksum,last_served_version,queued_at,failures,retry_at) "
            "SELECT :tenant,id+100,1,0,0,'{}',0,0,repeat('0',64),id,CURRENT_TIMESTAMP,"
            "CASE WHEN id%2=0 THEN 1 ELSE 0 END,CURRENT_TIMESTAMP FROM generate_series(1,20000) id"),
            dict(tenant=current['tenant_id']))
        for table in (source.fragments,source.documents,index.jobs):
            connection.execute(text('ANALYZE '+table.name))
    with indexed.engine.begin() as connection:
        connection.execute(text('SET TRANSACTION READ ONLY'))
        current=rm.state(connection)
        bundle=source.bundle(connection,1)
        document=bundle['fields']['report_json']
        queries=[select(func.substr(source.fragments.c.body,1,source.PART_CHARS+1),source.fragments.c.checksum).where(
            source.fragments.c.artifact_id==document['artifact_id'],source.fragments.c.part_id==position)
            for position in (0,document['parts']-1)]
        queries += [select(source.documents).where(source.documents.c.artifact_id==document['artifact_id']),
            index._job_query(current,rm.now(),retry=False).with_only_columns(index.jobs.c.wave_id),
            index._job_query(current,rm.now()+timedelta(days=1),retry=True).with_only_columns(index.jobs.c.wave_id),
            select(index.jobs.c.wave_id).where(index.jobs.c.tenant_id==current['tenant_id']).order_by(
                index.jobs.c.queued_at,index.jobs.c.wave_id).limit(21)]
        for query in queries:
            compiled=query.compile(dialect=connection.dialect)
            plan=connection.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+str(compiled),
                compiled.params).scalar()[0]['Plan']
            assert sum(plan.get(kind+' '+action+' Blocks',0)for kind in ('Shared','Local')for action in ('Hit','Read'))<30
            while plan['Node Type']=='Limit':plan=plan['Plans'][0]
            assert plan['Node Type']in{'Index Scan','Index Only Scan'},plan
            assert plan.get('Rows Removed by Filter',0)==0
            assert plan['Actual Rows']<=21
