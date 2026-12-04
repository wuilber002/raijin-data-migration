"""Private saved-report composition retains full evidence through bounded pages."""

import json
import time
from types import SimpleNamespace

import pytest
from sqlalchemy import event, select, text, update
from sqlalchemy.orm import Session

from app import main, console_read_models as rm, console_read_panels as panels
from app import console_archive_reads as reads, console_archive_report as report
from app import console_recovery_fragments as source
from test_console_archive_index import captured, indexed, finish, session
from test_console_batch_driver import isolated_database_advisory_key


def compose(value,**options):
    with value.engine.begin() as connection,panels.building(connection,rm.state(connection)['tenant_id'])as projection:
        return report.compose(projection,1,**options)


def test_saved_preview_retains_counts_sample_recovery_and_complete_text_continuation(indexed):
    body=compose(indexed)
    original=json.loads(indexed.bodies['report_json'])
    for key in ('wave_id','objects','bytes','summary'):assert body[key]==original[key]
    assert body['status']=='SUPERSEDED'and body['recovery']['successor_run_id']==1
    assert body['object_sample']['items']==json.loads(indexed.bodies['objects_json'])
    assert body['object_sample']['reference']=='ARCHIVED_REPORT_SAMPLE'
    texts=body['archive_pages']['texts']
    assert len(texts)==1 and texts[0]['path']==['tasks',0,'error']
    assert texts[0]['total_chars']==len(original['tasks'][0]['error'])
    pieces=[body['tasks'][0]['error']]
    position=texts[0]['after']
    with indexed.engine.begin() as connection,reads.View(connection,rm.state(connection),1)as view:
        while position is not None:
            chunk=view.text(texts[0]['field'],texts[0]['node_id'],after=position)
            pieces.append(chunk['text']);position=chunk['next']
    assert ''.join(pieces)==original['tasks'][0]['error']


def test_private_wave_report_branch_uses_no_original_blob_or_live_object_history(indexed):
    statements=[]
    with indexed.engine.begin() as connection:
        if connection.dialect.name=='postgresql':connection.execute(text('SET TRANSACTION READ ONLY'))
        def capture(_c,_cu,sql,*_):statements.append(' '.join(sql.lower().split()))
        event.listen(connection,'before_cursor_execute',capture)
        try:
            with panels.building(connection,rm.state(connection)['tenant_id'])as projection:
                body=main.wave_report(1,session=projection.session)
                assert not projection.session.new and not projection.session.dirty
        finally:event.remove(connection,'before_cursor_execute',capture)
    assert body['status']=='SUPERSEDED'and body['objects']==12
    assert all(sql.startswith(('select ','pragma main.table_info(','pragma temp.table_info('))for sql in statements)
    assert not any(' from '+table+' 'in sql or ' join '+table+' 'in sql for sql in statements
        for table in ('objects','transfer_queue_items','tasks','restore_attempts'))
    blobs=[sql for sql in statements if ' from wave_recovery_snapshots 'in sql]
    assert blobs and not any(field in sql for sql in blobs for field in source.FIELDS)
    assert not any('waves.restore_reapproval_reason'in sql for sql in statements)


def test_saved_histories_are_paged_and_never_replaced_by_mutable_tasks(indexed):
    original=json.loads(indexed.bodies['report_json'])
    original['tasks']=[dict(id=i,kind='POLL_RESTORE',state='FAILED',attempts=1,error='saved-'+str(i))for i in range(1,81)]
    original['restore_attempts']=[dict(id=i,status='Failed')for i in range(1,16)]
    bodies=dict(indexed.bodies,report_json=json.dumps(original))
    with indexed.engine.begin() as connection:
        connection.execute(update(main.WaveRecoverySnapshot).values(**bodies))
        source.record(connection,1,bodies,rm.now())
    finish(indexed)
    # A later live task has different semantics from the immutable saved row.
    with Session(indexed.engine)as session:
        session.add(main.Task(id=1,wave_id=1,kind='VERIFY_WAVE',state='SUCCEEDED',attempts=7));session.commit()
    body=compose(indexed)
    assert len(body['tasks'])==report.ARRAY_PAGE and body['tasks'][0]['state']=='FAILED'
    marker=next(item for item in body['archive_pages']['collections']if item['path']==['tasks'])
    assert marker['total']==80 and marker['returned']==report.ARRAY_PAGE
    with indexed.engine.begin() as connection,reads.View(connection,rm.state(connection),1)as view:
        items=list(body['tasks']);after,seen=marker['after'],marker['seen']
        for _ in range(20):
            page=view.children(marker['field'],marker['node_id'],after=after,seen=seen,limit=10)
            preview=report.Preview(view)
            items.extend(preview.value(marker['field'],node)for node in page['items'])
            after,seen=page['next'],page['seen']
            if after is None:break
        assert items==original['tasks']


def test_invalid_or_expired_budget_reads_nothing_and_partial_frame_is_not_published(indexed):
    with indexed.engine.begin() as connection,panels.building(connection,rm.state(connection)['tenant_id'])as projection:
        statements=[]
        def capture(_c,_cu,sql,*_):statements.append(sql)
        event.listen(connection,'before_cursor_execute',capture)
        try:
            for count in (True,0,report.MAX_NODES+1):
                with pytest.raises(ValueError):report.compose(projection,1,max_nodes=count)
            for deadline in (True,float('nan'),float('inf'),10**1000):
                with pytest.raises(ValueError):report.compose(projection,1,deadline=deadline)
            with pytest.raises(rm.ArchivePending):report.compose(projection,1,deadline=time.monotonic()-1)
            assert statements==[]
            with pytest.raises(rm.ArchivePending):report.compose(projection,1,max_nodes=1)
        finally:event.remove(connection,'before_cursor_execute',capture)
        assert connection.execute(select(rm.snapshots.c.scope_id).where(rm.snapshots.c.scope_type=='ui/wave-report')).first()is None
        assert 'wave-report' in panels.READERS and 'wave-report' not in panels.FAMILIES


def test_actual_recovery_report_keeps_full_legacy_dto_when_no_preview_is_needed(session):
    engine=session.bind
    with engine.begin()as connection:rm.install(connection)
    session.add_all([main.RuntimeSettings(id=1,cost_estimation_enabled=False),
        main.Source(id=1,name='real-saved',s3_bucket='bucket',aws_region='us-east-1',destination_bucket='dest')])
    session.flush()
    run=main.DynamicPipelineRun(source_id=1,planner_version=main.IMPORT_PIPELINE_PLANNER_VERSION,
        status='NEEDS_ATTENTION',scheduled_restores=True,target_max_bytes=100000,target_transfer_seconds=3600,
        max_objects=100,restore_horizon_waves=2,restore_days=4,restore_tier='BULK',next_sequence=2)
    session.add(run);session.flush()
    wave=main.Wave(source_id=1,pipeline_run_id=run.id,name='actual-saved',max_bytes=100000,
        restore_days=4,restore_tier='BULK',status='PAUSED',planner_mode='IMPORT_PIPELINE')
    session.add(wave);session.flush()
    for sequence in range(1,3):
        obj=main.ObjectRecord(source_id=1,wave_id=wave.id,object_key='actual-'+str(sequence),size_bytes=1000,
            storage_class='GLACIER',state=main.ObjectState.WAVE_ASSIGNED)
        session.add(obj);session.flush()
        session.add(main.ImportPipelineItem(pipeline_run_id=run.id,object_id=obj.id,sequence=sequence,wave_id=wave.id))
    session.add(main.Task(wave_id=wave.id,kind='SUBMIT_BATCH_RESTORE',state='FAILED',attempts=1,
        error='Restore preflight failed: simulated, no cloud submitted'))
    session.commit()
    result=main.recover_import_pipeline(run.id,main.PipelineRecoveryRequest(confirmed=True),session)
    expected=main.wave_report(wave.id,session=session)
    assert result['successor_run_id']>run.id
    session.commit()  # Release the reference read before explicit capture DDL.
    rm.start_bootstrap(engine,source_id=1)
    value=SimpleNamespace(engine=engine)
    finish(value,size=50)
    actual=compose(value)
    from app import console_archive_reference as independent
    with engine.connect()as connection:
        originals=dict(connection.execute(select(*(main.WaveRecoverySnapshot.__table__.c[field]
            for field in source.FIELDS)).where(main.WaveRecoverySnapshot.wave_id==wave.id)).mappings().one())
        view=reads.View(connection,rm.state(connection),wave.id)
        assert independent.compare(view,originals,actual,deadline=time.monotonic()+30)['matches']
    metadata=actual.pop('archive_pages');sample=actual.pop('object_sample')
    # Recovery metadata uses explicit UTC; compare the represented instant,
    # since the SQLite legacy serializer leaves its ISO string naive.
    assert rm.facts.timestamp(actual['recovery']['reassimilated_at'])==rm.facts.timestamp(expected['recovery']['reassimilated_at'])
    actual['recovery']['reassimilated_at']=expected['recovery']['reassimilated_at']
    assert actual==expected
    assert not metadata['collections']and not metadata['texts']
    assert len(sample['items'])==sample['total']==expected['objects']==2


def test_saved_operational_cursor_is_not_reused_or_exposed_as_current_preview(indexed):
    body=json.loads(indexed.bodies['report_json'])
    body['history_pages']=dict(tasks=dict(next='old-operational-cursor-'*100))
    bodies=dict(indexed.bodies,report_json=json.dumps(body))
    with indexed.engine.begin()as connection:
        connection.execute(update(main.WaveRecoverySnapshot).values(**bodies))
        source.record(connection,1,bodies,rm.now())
    finish(indexed)
    preview=compose(indexed)
    assert 'history_pages'not in preview
    assert not any(item['path'][0]=='history_pages'for item in preview['archive_pages']['texts'])
    with indexed.engine.begin()as connection,reads.View(connection,rm.state(connection),1)as view:
        saved=view.field('report_json',1,'history_pages')
        assert saved['kind']=='object'  # The original evidence was not edited.


def test_private_wrapper_honors_shared_root_deadline_and_ignores_pooled_stale_budget(indexed):
    with indexed.engine.begin()as connection:
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()-1)
        statements=[]
        def capture(_c,_cu,sql,*_):statements.append(' '.join(sql.lower().split()))
        event.listen(connection,'before_cursor_execute',capture)
        try:
            with panels.building(connection,rm.state(connection)['tenant_id'])as projection:
                assert projection.deadline<time.monotonic()
                with pytest.raises(rm.ArchivePending):main.wave_report(1,session=projection.session)
        finally:event.remove(connection,'before_cursor_execute',capture)
        assert not any(' from console_recovery_fragments 'in sql or ' from console_archive_nodes 'in sql for sql in statements)
        connection.info['console_projection_budget']=(object(),time.monotonic()-1)
        with panels.building(connection,rm.state(connection)['tenant_id'])as projection:
            assert projection.deadline is None
            assert main.wave_report(1,session=projection.session)['objects']==12
