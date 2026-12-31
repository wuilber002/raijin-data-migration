"""Persistent display acknowledgement, real API authorization, no provider I/O."""
from fastapi.testclient import TestClient
import json
import pytest
from sqlalchemy import MetaData, create_engine, event, select, text

from app import main
from app.production_migrations import MIGRATION_DESCRIPTIONS, PRODUCTION_SCHEMA_VERSION, migrate, migration_checksum
from test_maintenance_http import http_runtime, client_for
from test_maintenance_postgres import postgres
from datetime import timedelta


@pytest.fixture
def samples(http_runtime):
    with main.SessionLocal() as session:
        project=main.MigrationProject(name='monitor-project')
        other=main.MigrationProject(name='another-project')
        session.add_all([project,other]);session.flush()
        source=main.Source(name='all-waves',s3_bucket='dummy',aws_region='us-east-1',destination_bucket='dummy',migration_project_id=project.id)
        second=main.Source(name='other-waves',s3_bucket='other',aws_region='us-east-1',destination_bucket='other',migration_project_id=other.id)
        session.add_all([source,second]);session.flush()
        waves=[]
        for status in ('DRAFT','PLANNED','RESTORE_SCHEDULED','RESTORING','PAUSED','FAILED','SUPERSEDED','COMPLETED'):
            wave=main.Wave(source_id=source.id,name='wave-'+status,status=status,max_bytes=1024,restore_days=3,restore_tier='BULK')
            session.add(wave);session.flush();waves.append(wave.id)
        session.add(main.Wave(source_id=second.id,name='outside',status='COMPLETED',max_bytes=1,restore_days=3,restore_tier='BULK'))
        session.add_all([
            main.ObjectRecord(source_id=source.id,wave_id=waves[-1],object_key='one',size_bytes=722,state=main.ObjectState.TRANSFERRED),
            main.ObjectRecord(source_id=source.id,wave_id=waves[-1],object_key='two',size_bytes=2*1024**4,state=main.ObjectState.VERIFIED),
        ])
        session.commit()
        return {'project':project.id,'other':other.id,'source':source.id,'waves':waves}


def test_only_processable_or_attempted_states_are_present_and_completed_stats_are_preserved(samples):
    result=client_for('VIEWER').get(f"/api/restore-monitor?project_id={samples['project']}")
    assert result.status_code==200,result.text
    rows=result.json()['items']
    assert [row['wave_id'] for row in rows]==[samples['waves'][i] for i in (3,2,7)]
    assert [row['wave_id'] for row in rows if row['can_dismiss']]==samples['waves'][-1:]
    completed=rows[-1]
    assert completed['project_name']=='monitor-project'
    global_rows=client_for('VIEWER').get('/api/restore-monitor').json()['items']
    assert {row['project_name'] for row in global_rows} == {'monitor-project','another-project'}
    assert completed['transferred_files']==completed['total_files']==2
    assert completed['transferred_bytes']==completed['total_bytes']==722+2*1024**4
    assert result.json()['page']==result.json()['total_pages']==1
    assert result.json()['total_items']==3 and result.json()['page_size']==5


def test_monitor_scope_and_membership_do_not_follow_other_project_or_transient_task_reads(samples):
    # Reproduce the observed 55-vs-2 universes. The authoritative endpoint
    # must remain scoped even when queue/project reads alternate in between.
    with main.SessionLocal() as session:
        for wave in session.scalars(select(main.Wave)):
            wave.status='SUPERSEDED'
        other_source=session.scalar(select(main.Source).where(main.Source.migration_project_id==samples['other']))
        for source,count in ((samples['source'],55),(other_source.id,2)):
            for index in range(count):
                session.add(main.Wave(source_id=source,name=f'scope-{source}-{index}',status='RESTORING',
                    max_bytes=1024,restore_days=3,restore_tier='BULK'))
        session.commit()
    client=client_for('VIEWER')
    for project,total in ((samples['project'],55),(samples['other'],2),(samples['project'],55)):
        # No pending task is required for a RESTORING wave to remain visible.
        queue=client.get(f'/api/transfer-queue?project_id={project}&operational=true')
        assert queue.status_code==200,queue.text
        response=client.get(f'/api/restore-monitor?project_id={project}')
        assert response.status_code==200,response.text
        result=response.json()
        assert result['project_id']==project and result['total_items']==total
        assert result['total_pages']==(total+4)//5
        assert len(result['items'])==min(total,5)


def test_removal_is_global_persistent_idempotent_and_does_not_delete_or_reprocess(samples):
    identity=samples['waves'][-1];path=f'/api/waves/{identity}/restore-monitor/dismiss'
    operator=client_for('OPERATOR')
    for _ in range(2):
        response=operator.post(path,json={'confirmed':True})
        assert response.status_code==200,response.text
        assert response.json()=={'wave_id':identity,'dismissed':True,'wave_preserved':True}
    rows=client_for('ADMIN').get('/api/restore-monitor').json()['items']
    assert identity not in [row['wave_id'] for row in rows]
    with main.SessionLocal() as session:
        wave=session.get(main.Wave,identity)
        assert wave.status=='COMPLETED' and wave.restore_monitor_dismissed_at
        assert len(list(session.scalars(select(main.ObjectRecord))))==2
        assert list(session.scalars(select(main.Task)))==[]
        assert list(session.scalars(select(main.RestoreAttempt)))==[]
        assert len(list(session.scalars(select(main.Event).where(main.Event.kind=='WAVE_RESTORE_MONITOR_DISMISSED'))))==1
        assert main.runtime_settings(session).continuous_transfer_drain_requested


def test_completed_is_checked_in_backend_and_confirmation_role_csrf_are_required(samples):
    completed=samples['waves'][-1]
    path=f'/api/waves/{completed}/restore-monitor/dismiss'
    assert TestClient(main.app).post(path,json={'confirmed':True}).status_code==401
    assert client_for('VIEWER').post(path,json={'confirmed':True}).status_code==403
    operator=client_for('OPERATOR')
    assert operator.post(path,json={'confirmed':True},headers={'x-raijin-csrf-token':'wrong'}).status_code==403
    assert operator.post(path,json={'confirmed':False}).status_code==409
    assert operator.post(path,json={'confirmed':'true'}).status_code==422
    assert operator.post(path+f"?project_id={samples['other']}",json={'confirmed':True}).status_code==404
    for identity in samples['waves'][:-1]:
        assert operator.post(f'/api/waves/{identity}/restore-monitor/dismiss',json={'confirmed':True}).status_code==409
    with main.SessionLocal() as session:
        assert all(session.get(main.Wave,identity).restore_monitor_dismissed_at is None for identity in samples['waves'])


def test_pagination_covers_every_wave_without_silent_limit_and_rejects_invalid_cursor(samples):
    client=client_for('VIEWER');page=1;found=[]
    with main.SessionLocal() as session:
        for identity in samples['waves'][:-1]:
            session.add(main.Task(wave_id=identity,kind='SUBMIT_BATCH_RESTORE',state='FAILED',attempts=1))
        session.commit()
    while True:
        response=client.get(f"/api/restore-monitor?project_id={samples['project']}&page={page}")
        assert response.status_code==200,response.text
        data=response.json();found.extend(row['wave_id'] for row in data['items'])
        assert len(data['items'])<=5
        if page==data['total_pages']:break
        page+=1
    assert found==[samples['waves'][i] for i in (3,2,7,0,1,4,5)]
    assert len(set(found))==7
    for query in ('page=-1','page=2147483648','page=0','page=no','limit=25','limit=0'):
        assert client.get('/api/restore-monitor?'+query).status_code==422


def test_reopened_wave_is_visible_even_with_an_old_display_acknowledgement(samples):
    identity=samples['waves'][-1]
    client_for('OPERATOR').post(f'/api/waves/{identity}/restore-monitor/dismiss',json={'confirmed':True})
    with main.SessionLocal() as session:
        session.get(main.Wave,identity).status='TRANSFER_DRAINING';session.commit()
    row=next(row for row in client_for('VIEWER').get('/api/restore-monitor').json()['items'] if row['wave_id']==identity)
    assert row['status']=='TRANSFER_DRAINING' and not row['can_dismiss']
    with main.SessionLocal() as session:
        session.get(main.Wave,identity).status='PAUSED';session.commit()
    # Even if older task receipts have been pruned, the previous completed
    # acknowledgement proves this isn't a never-processed paused draft.
    row=next(row for row in client_for('VIEWER').get('/api/restore-monitor').json()['items'] if row['wave_id']==identity)
    assert row['status']=='PAUSED' and not row['can_dismiss']


def test_transfer_clock_uses_only_the_wave_observation(samples):
    identity=samples['waves'][-1]
    started=main.utcnow()-timedelta(days=4)
    with main.SessionLocal() as session:
        wave=session.get(main.Wave,identity)
        wave.status='TRANSFER_DRAINING'
        wave.transfer_observed_started_at=started
        session.commit()
    client=client_for('VIEWER')
    row=next(row for row in client.get('/api/restore-monitor').json()['items'] if row['wave_id']==identity)
    assert row['operational_state_since'].startswith(started.isoformat()[:19])
    with main.SessionLocal() as session:
        session.get(main.Wave,identity).transfer_observed_started_at=None
        session.commit()
    row=next(row for row in client.get('/api/restore-monitor').json()['items'] if row['wave_id']==identity)
    assert row['operational_state_since'] is None


def test_inactive_states_require_real_attempts_not_merely_created_or_cancelled_tasks(samples):
    with main.SessionLocal() as session:
        # A scheduled task that was never claimed does not make a draft or
        # paused wave into a processed wave.
        session.add(main.Task(wave_id=samples['waves'][0],kind='SUBMIT_BATCH_RESTORE',state='READY'))
        session.add(main.Task(wave_id=samples['waves'][4],kind='SUBMIT_BATCH_RESTORE',state='CANCELLED'))
        session.add(main.Task(wave_id=samples['waves'][5],kind='SUBMIT_BATCH_RESTORE',state='READY',attempts=1))
        session.add(main.RestoreAttempt(wave_id=samples['waves'][6],aws_region='us-east-1',failure_summary='dummy error'))
        session.commit()
    client=client_for('VIEWER')
    result=client.get(f"/api/restore-monitor?project_id={samples['project']}").json()
    assert [row['wave_id'] for row in result['items']]==[samples['waves'][i] for i in (3,2,7,5)]
    with main.SessionLocal() as session:
        session.get(main.Wave,samples['waves'][4]).transfer_observed_started_at=main.utcnow()
        session.commit()
    ids=[]
    for page in (1,2):
        ids.extend(row['wave_id'] for row in client.get(f"/api/restore-monitor?project_id={samples['project']}&page={page}").json()['items'])
    assert samples['waves'][4] in ids and samples['waves'][0] not in ids


def test_superseded_is_excluded_despite_receipts_without_removing_historical_evidence(samples):
    identity=samples['waves'][6]
    saved_report=json.dumps({'objects':4,'bytes':1024,'timeline':[{'stage':'RESTORE','status':'FAILED'}]})
    with main.SessionLocal() as session:
        wave=session.get(main.Wave,identity)
        wave.restore_observed_at=wave.transfer_observed_started_at=wave.restore_monitor_dismissed_at=main.utcnow()
        wave.poll_count=2
        session.add(main.DynamicPipelineRun(id=900,source_id=samples['source']))
        session.flush()
        session.add_all([
            main.Task(wave_id=identity,kind='SUBMIT_BATCH_RESTORE',state='FAILED',attempts=1,error='historical failure'),
            main.RestoreAttempt(wave_id=identity,aws_region='us-east-1',failure_summary='historical failure'),
            main.Event(wave_id=identity,kind='RESTORE_REQUEST_FAILED',message='historical failure'),
            main.WaveRecoverySnapshot(wave_id=identity,successor_run_id=900,report_json=saved_report,
                objects_json='[]',manifest_csv='dummy,historical-key\n'),
        ])
        session.commit()
    client=client_for('VIEWER')
    for query in ('',f"?project_id={samples['project']}"):
        result=client.get('/api/restore-monitor'+query).json()
        assert identity not in [row['wave_id'] for row in result['items']]
        assert result['total_items']==(4 if not query else 3)
    migrations=client.get(f"/api/migration-projects/{samples['project']}/waves?operational=true")
    assert migrations.status_code==200,migrations.text
    assert any(row['id']==identity and row['status']=='SUPERSEDED' for row in migrations.json()['waves'])
    report=client.get(f'/api/waves/{identity}/report')
    assert report.status_code==200,report.text
    assert report.json()['status']=='SUPERSEDED'
    assert report.json()['timeline']==json.loads(saved_report)['timeline']
    assert report.json()['recovery']['successor_run_id']==900
    with main.SessionLocal() as session:
        assert session.get(main.Wave,identity).status=='SUPERSEDED'
        assert session.get(main.WaveRecoverySnapshot,identity).report_json==saved_report
        assert session.scalar(select(main.Task.id).where(main.Task.wave_id==identity)) is not None
        assert session.scalar(select(main.RestoreAttempt.id).where(main.RestoreAttempt.wave_id==identity)) is not None
        assert session.scalar(select(main.Event.id).where(main.Event.wave_id==identity)) is not None


def test_superseded_removal_updates_counts_pages_and_clamps_an_obsolete_page(samples):
    with main.SessionLocal() as session:
        for identity in samples['waves']:
            session.get(main.Wave,identity).status='COMPLETED'
            session.add(main.Task(wave_id=identity,kind='SUBMIT_BATCH_RESTORE',state='FAILED',attempts=1))
        session.commit()
    client=client_for('VIEWER');path=f"/api/restore-monitor?project_id={samples['project']}"
    before=client.get(path+'&page=2').json()
    assert before['total_items']==8 and before['total_pages']==2 and before['page']==2
    with main.SessionLocal() as session:
        for identity in samples['waves'][:6]:session.get(main.Wave,identity).status='SUPERSEDED'
        session.commit()
    after=client.get(path+'&page=2').json()
    assert after['total_items']==2 and after['total_pages']==after['page']==1
    assert [row['wave_id'] for row in after['items']]==samples['waves'][6:]
    assert all(row['can_dismiss'] for row in after['items'])
    with main.SessionLocal() as session:
        for identity in samples['waves'][6:]:session.get(main.Wave,identity).status='SUPERSEDED'
        session.commit()
    empty=client.get(path+'&page=99').json()
    assert empty['items']==[] and empty['total_items']==0
    assert empty['page']==empty['total_pages']==1


def test_priority_is_global_before_pagination_numeric_and_stable_across_refresh(samples):
    with main.SessionLocal() as session:
        extra=[]
        for index in range(30):
            wave=main.Wave(source_id=samples['source'],name=f'finished-{index}',status='COMPLETED',max_bytes=1,restore_days=3,restore_tier='BULK')
            session.add(wave);session.flush();extra.append(wave.id)
        # Newest ID wins by lifecycle priority, NOT latest-ID paging. In the
        # old implementation an older active wave could leave the first page.
        session.get(main.Wave,extra[-1]).status='TRANSFER_DRAINING'
        session.get(main.Wave,extra[-2]).status='TRANSFERRING'
        session.get(main.Wave,extra[-3]).status='RESTORING'
        session.get(main.Wave,extra[-4]).status='RESTORE_SCHEDULED'
        session.commit()
    client=client_for('VIEWER');path=f"/api/restore-monitor?project_id={samples['project']}"
    expected=[extra[-2],extra[-1],samples['waves'][3],extra[-3],samples['waves'][2]]
    first=client.get(path).json()
    assert [row['wave_id'] for row in first['items']]==expected
    assert first['total_items']==33 and first['total_pages']==7
    assert [row['wave_id'] for row in client.get(path).json()['items']]==expected
    with main.SessionLocal() as session:
        session.add(main.ObjectRecord(source_id=samples['source'],wave_id=extra[-3],object_key='progress',size_bytes=900,state=main.ObjectState.RESTORED))
        session.commit()
    assert [row['wave_id'] for row in client.get(path).json()['items']]==expected
    all_ids=[]
    for page in range(1,8):
        result=client.get(path+f'&page={page}').json()
        assert result['page']==page
        assert len(result['items'])==5 if page<7 else len(result['items'])==3
        all_ids.extend(row['wave_id'] for row in result['items'])
    assert len(all_ids)==len(set(all_ids))==33
    assert all_ids[:6]==expected+[extra[-4]]
    with main.SessionLocal() as session:
        session.get(main.Wave,extra[-4]).planner_mode='P0_IMPORT'
        session.commit()
    pinned=client.get(path).json()['items']
    assert pinned[0]['express_p0']
    assert [row['wave_id'] for row in pinned]==[extra[-4], *expected[:4]]
    assert client.get(path+'&page=2').json()['items'][0]['wave_id']==expected[-1]


def test_dismissal_clamps_last_page_and_empty_list_has_one_page(samples):
    with main.SessionLocal() as session:
        for identity in samples['waves']:
            session.get(main.Wave,identity).status='COMPLETED'
        session.commit()
    client=client_for('OPERATOR');path=f"/api/restore-monitor?project_id={samples['project']}"
    for identity in samples['waves'][5:]:
        assert client.post(f'/api/waves/{identity}/restore-monitor/dismiss',json={'confirmed':True}).status_code==200
    result=client.get(path+'&page=2').json()
    assert result['page']==result['total_pages']==1 and len(result['items'])==5
    for identity in samples['waves'][:5]:
        client.post(f'/api/waves/{identity}/restore-monitor/dismiss',json={'confirmed':True})
    result=client.get(path+'&page=99').json()
    assert result['page']==result['total_pages']==1 and result['total_items']==0 and result['items']==[]


def test_postgres_lifecycle_page_query_uses_real_window_order_and_clamps(postgres):
    # The migration fixture starts with minimal task/queue tables; build only
    # an isolated test schema, never a cloud/provider resource.
    with postgres.begin() as connection:
        connection.execute(text('DROP TABLE tasks, transfer_queue_items'))
        # The maintenance fixture creates a minimal settings table.
        connection.execute(text('ALTER TABLE runtime_settings ADD COLUMN dynamic_restore_max_slots INTEGER DEFAULT 3'))
    main.Base.metadata.create_all(postgres)
    from sqlalchemy.orm import Session
    with Session(postgres) as session:
        source=main.Source(name='pg-monitor',s3_bucket='dummy',aws_region='us-east-1',destination_bucket='dummy')
        session.add(source);session.flush()
        for identity,status in enumerate(('COMPLETED','RESTORING','PAUSED','RESTORE_SCHEDULED','TRANSFERRING','RESTORE_DRAINING','COMPLETED','SUPERSEDED'),1):
            session.add(main.Wave(id=identity,source_id=source.id,name=f'pg-{identity}',status=status,max_bytes=1,restore_days=3,restore_tier='BULK'))
        session.flush()
        session.add(main.Task(id=100,wave_id=8,kind='SUBMIT_BATCH_RESTORE',state='FAILED',attempts=1))
        session.commit()
        first=main.restore_monitor(session,page=1)
        assert first['restore_max_slots']==3
        assert [row['wave_id'] for row in first['items']]==[5,6,2,4,1]
        assert first['total_items']==6 and first['total_pages']==2
        assert (first['restoring_waves'], first['available_waves'])==(2,0)
        last=main.restore_monitor(session,page=100)
        assert last['page']==2 and [row['wave_id'] for row in last['items']]==[7]


def test_failure_event_alone_preserves_a_previously_attempted_paused_wave(samples):
    with main.SessionLocal() as session:
        session.add(main.Event(wave_id=samples['waves'][4],kind='CONTINUOUS_TRANSFER_SETUP_FAILED',message='dummy setup failure'))
        session.add(main.Event(wave_id=samples['waves'][0],kind='WAVE_CREATED',message='not processing'))
        session.commit()
    result=client_for('VIEWER').get(f"/api/restore-monitor?project_id={samples['project']}").json()
    assert [row['wave_id'] for row in result['items']]==[samples['waves'][i] for i in (3,2,7,4)]


def test_active_copy_in_restoring_wave_has_transfer_priority(samples):
    with main.SessionLocal() as session:
        # The lifecycle may still be RESTORING while a newly available object
        # is already assigned to a Raiju. The indexed lease is authoritative.
        wave=main.Wave(source_id=samples['source'],name='overlap',status='RESTORING',max_bytes=1,restore_days=3,restore_tier='BULK')
        session.add(wave);session.flush();identity=wave.id
        obj=main.ObjectRecord(source_id=samples['source'],wave_id=identity,object_key='copying',size_bytes=1,state=main.ObjectState.TRANSFERRING)
        session.add(obj);session.flush()
        session.add(main.TransferQueueItem(source_id=samples['source'],wave_id=identity,object_id=obj.id,size_bytes=1,state='LEASED'))
        session.commit()
    result=client_for('VIEWER').get(f"/api/restore-monitor?project_id={samples['project']}").json()
    assert [row['wave_id'] for row in result['items']]==[identity]+[samples['waves'][i] for i in (3,2,7)]


def test_objects_are_only_aggregated_for_the_five_selected_waves(samples,http_runtime):
    with main.SessionLocal() as session:
        for identity in samples['waves']:
            session.get(main.Wave,identity).status='COMPLETED'
        session.commit()
    statements=[]
    def observe(_c,_cur,sql,parameters,*_args):statements.append((sql.lower(),parameters))
    event.listen(http_runtime[0],'before_cursor_execute',observe)
    try:
        response=client_for('VIEWER').get(f"/api/restore-monitor?project_id={samples['project']}")
        assert response.status_code==200
    finally:event.remove(http_runtime[0],'before_cursor_execute',observe)
    aggregates=[(sql,parameters) for sql,parameters in statements if 'from objects' in sql]
    assert len(aggregates)==1
    sql,parameters=aggregates[0]
    assert 'objects.wave_id in (?, ?, ?, ?, ?)' in sql
    assert list(parameters[-5:])==samples['waves'][:5]


def test_promoted_queue_cannot_fall_back_to_the_new_live_monitor_aggregate(samples,http_runtime):
    from app import console_read_models as rm
    engine,_=http_runtime
    with engine.begin() as connection:
        connection.execute(rm.control.insert().values(id=1,tenant_id='monitor-pilot',capture_enabled=True,
            baseline_complete=True,generation='a'*32,version=1,state='SHADOW',updated_at=main.utcnow(),consecutive_failures=0))
        connection.execute(rm.routes.insert().values(tenant_id='monitor-pilot',route='transfer-queue',scope_id=0,
            enabled=True,verified_version=1,verified_at=main.utcnow()))
    statements=[]
    def observe(_c,_cursor,sql,*_args):statements.append(sql.lower())
    event.listen(engine,'before_cursor_execute',observe)
    try:
        response=client_for('VIEWER').get(f"/api/restore-monitor?project_id={samples['project']}")
    finally:event.remove(engine,'before_cursor_execute',observe)
    assert response.status_code==503,response.text
    assert 'persistido' in response.json()['detail']
    assert not any(' from objects' in sql or ' join objects' in sql for sql in statements)


@pytest.mark.parametrize('backend',['sqlite','postgresql'])
def test_upgrade_from_v21_is_additive_idempotent_and_never_reads_objects(backend,request):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('postgres')
    with engine.begin() as connection:
        connection.execute(text('CREATE TABLE waves (id INTEGER PRIMARY KEY,status VARCHAR(32))'))
        connection.execute(text("INSERT INTO waves VALUES (109,'COMPLETED')"))
        connection.execute(text('CREATE TABLE raijin_schema_revisions (version INTEGER PRIMARY KEY,description TEXT NOT NULL,checksum VARCHAR(64))'))
        for version in range(1,22):
            connection.execute(text('INSERT INTO raijin_schema_revisions VALUES (:v,:d,:c)'),
                {'v':version,'d':MIGRATION_DESCRIPTIONS[version],'c':migration_checksum(version,MIGRATION_DESCRIPTIONS[version])})
    statements=[]
    def observe(_c,_cur,sql,*_args):statements.append(sql.lower())
    event.listen(engine,'before_cursor_execute',observe)
    try:
        # migrate() applies every published revision, not only v22. Preserve
        # the original evidence/absence-of-inventory-read checks below.
        assert migrate(engine,MetaData())==PRODUCTION_SCHEMA_VERSION
        assert migrate(engine,MetaData())==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',observe)
    with engine.connect() as connection:
        assert tuple(connection.execute(text('SELECT * FROM waves')).one())==(109,'COMPLETED',None)
    assert not any(' objects ' in sql for sql in statements)
