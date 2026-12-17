"""Paid pipeline inputs: real Root capture, replacement and sparse extrema."""
from datetime import datetime, timedelta, timezone
import json

import pytest
from sqlalchemy import delete, event, select, text, update
from sqlalchemy.orm import sessionmaker

from app import main, console_pipeline_statistics as statistics
from app import console_read_models as rm, console_read_panels as panels
from test_console_read_models import settle
from test_console_read_models_integration import fixture
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.mark.parametrize('status', ['PLANNED','IN_PROGRESS','SUPERSEDED','FAILED','TRANSFERRED_WITH_ERRORS','COMPLETED','VERIFIED','TRANSFERRED'])
def test_wave_counter_packet_is_exact_and_never_contributes_objects_or_bytes(status):
    packet=statistics.encode('waves',dict(pipeline_run_id=7,status=status))
    assert statistics.contributions(packet)=={('global',0,'pipeline-waves:7'):{
        'objects':1,'completed_waves':int(status in {'COMPLETED','VERIFIED','TRANSFERRED'})}}
    assert statistics.encode('objects',dict(pipeline_run_id=7,status=status))=={}


@pytest.mark.parametrize('identity',[None,True,False,0,-1,2**63,'7'])
def test_unassigned_or_invalid_run_is_not_fabricated_into_a_counter(identity):
    packet=statistics.encode('waves',dict(pipeline_run_id=identity,status='COMPLETED'))
    assert statistics.contributions(packet)=={}
    assert packet['pipeline_statistics_invalid'] is (identity is not None)
    assert statistics.encode('waves',dict(status='COMPLETED'))=={}
    assert statistics.contributions({'pipeline_statistics_version':True,'pipeline_run_id':7,
        'pipeline_wave_completed':True})=={}


@pytest.mark.parametrize('status',[None,True,[],{},'', 'X'*65])
def test_invalid_status_is_unknown_not_a_completed_wave(status):
    packet=statistics.encode('waves',dict(pipeline_run_id=7,status=status))
    assert packet['pipeline_statistics_invalid'] is True
    assert packet['pipeline_wave_completed'] is False
    assert statistics.contributions(packet)=={}


def seed(factory,source):
    at=datetime(2026,10,1,1,2,3,456789,tzinfo=timezone.utc)
    with factory() as session:
        first=main.DynamicPipelineRun(source_id=source,status='IN_PROGRESS')
        second=main.DynamicPipelineRun(source_id=source,status='PLANNED')
        session.add_all([first,second]);session.flush()
        a=main.Wave(source_id=source,pipeline_run_id=first.id,name='pipeline-input-a',status='COMPLETED',max_bytes=1,
            restore_days=3,restore_tier='BULK')
        b=main.Wave(source_id=source,pipeline_run_id=first.id,name='pipeline-input-b',status='SUPERSEDED',max_bytes=1,
            restore_days=3,restore_tier='BULK')
        session.add_all([a,b]);session.flush()
        objects=[]
        for key,request,transfer,current in (
            ('early',at,at+timedelta(days=1),False),
            ('late',at+timedelta(hours=1),at+timedelta(days=2),True),
            ('no-request',None,at+timedelta(days=3),True),
        ):
            item=main.ObjectRecord(source_id=source,wave_id=a.id,object_key=key,size_bytes=2**45,
                state='TRANSFERRED',is_current_revision=current,restore_requested_at=request,transferred_at=transfer)
            session.add(item);session.flush();objects.append(item.id)
        session.commit()
        return first.id,second.id,a.id,b.id,objects,at


def inputs(engine,run):
    with engine.begin() as connection:
        current=rm.state(connection)
        with panels.building(connection,current['tenant_id']) as view:
            return statistics.counts(view,run)


def point(engine,identity):
    with engine.connect() as connection:
        return rm.published_payload(connection,statistics.SCOPE,identity)


@pytest.fixture
def pipeline_postgres(pricing_postgres):
    engine=pricing_postgres
    main.Base.metadata.create_all(engine)
    with engine.begin() as connection:rm.install(connection)
    factory=sessionmaker(bind=engine,expire_on_commit=False)
    with factory() as session:
        session.add(main.RuntimeSettings(id=1))
        project=main.MigrationProject(name='pipeline-postgres')
        session.add(project);session.flush()
        source=main.Source(name='pipeline-source',s3_bucket='dummy',aws_region='us-east-1',
            destination_bucket='dummy',migration_project_id=project.id,status='DISCOVERED')
        session.add(source);session.commit();source_id=source.id;project_id=project.id
    rm.start_bootstrap(engine);settle(engine)
    return engine,factory,project_id,source_id


def test_root_publishes_exact_compensable_counts_and_object_times_not_lane_or_source_max(fixture):
    engine,factory,_project,source=fixture
    first,second,a,b,objects,at=seed(factory,source)
    settle(engine)
    assert inputs(engine,first)==dict(waves=2,completed_waves=1)
    assert inputs(engine,second)==dict(waves=0,completed_waves=0)
    value=point(engine,a)
    assert value['protocol']==statistics.VERSION and value['pipeline_run_id']==first
    assert value['wave_id']==a and value['source_id']==source and value['completed'] is True
    assert rm.facts.timestamp(value['started_at'])==at
    assert rm.facts.timestamp(value['last_transfer_at'])==at+timedelta(days=3)
    # Numeric point includes superseded waves because the historical pipeline
    # contract counts them; visibility policy in the monitor is independent.
    assert point(engine,b)['started_at'] is None
    assert point(engine,b)['last_transfer_at'] is None
    assert point(engine,b)['completed'] is False
    with factory() as session:
        session.get(main.ObjectRecord,objects[0]).wave_id=b;session.commit()
    settle(engine)
    assert rm.facts.timestamp(point(engine,a)['started_at'])==at+timedelta(hours=1)
    assert rm.facts.timestamp(point(engine,b)['started_at'])==at
    assert rm.facts.timestamp(point(engine,b)['last_transfer_at'])==at+timedelta(days=1)
    with factory() as session:
        # Same identity reparent/status change compensates rather than adds.
        wave=session.get(main.Wave,a);wave.pipeline_run_id=second;wave.status='TRANSFERRED_WITH_ERRORS'
        session.delete(session.get(main.ObjectRecord,objects[2]));session.commit()
    settle(engine)
    assert inputs(engine,first)==dict(waves=1,completed_waves=0)
    assert inputs(engine,second)==dict(waves=1,completed_waves=0)
    value=point(engine,a)
    assert value['pipeline_run_id']==second and value['completed'] is False
    assert rm.facts.timestamp(value['last_transfer_at'])==at+timedelta(days=2)
    with factory() as session:
        wave=session.get(main.Wave,a);wave.pipeline_run_id=None
        session.delete(session.get(main.Wave,b));session.commit()
    settle(engine)
    assert inputs(engine,first)==inputs(engine,second)==dict(waves=0,completed_waves=0)
    with factory() as session:
        assert session.get(main.ObjectRecord,objects[0]) is not None  # Removing a wave never removes its objects.
    with engine.connect() as connection:
        assert list(connection.scalars(select(rm.snapshots.c.scope_id).where(
            rm.snapshots.c.scope_type==statistics.SCOPE,rm.snapshots.c.scope_id.in_([a,b]))))==[]


@pytest.mark.parametrize('backend',['sqlite','postgres'])
def test_one_wave_builder_seeks_only_applied_points_and_timestamp_indexes(request,backend):
    engine,factory,_project,source=request.getfixturevalue('fixture' if backend=='sqlite' else 'pipeline_postgres')
    first,_second,a,_b,_objects,at=seed(factory,source)
    settle(engine)
    statements=[]
    def observe(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    with engine.begin() as connection:
        if backend=='postgres':connection.exec_driver_sql('SET TRANSACTION READ ONLY')
        current=rm.state(connection)
        event.listen(connection,'before_cursor_execute',observe)
        try:
            with panels.building(connection,current['tenant_id']) as view:
                value=statistics.build_wave(view,a)
                assert statistics.counts(view,first)==dict(waves=2,completed_waves=1)
        finally:event.remove(connection,'before_cursor_execute',observe)
    assert value['started_at']==at and value['last_transfer_at']==at+timedelta(days=3)
    assert not any(marker in sql for sql in statements for marker in (
        'from objects','join objects','from transfer_queue_items','count(','sum(','group by','select *',
        'insert into','update ','delete from'))
    edge_queries=[sql for sql in statements if 'from console_read_facts ' in sql and 'order by' in sql]
    assert len(edge_queries)==2 and all('limit' in sql and 'wave_id =' in sql for sql in edge_queries)
    cell_queries=[sql for sql in statements if 'from console_read_cells ' in sql]
    assert len(cell_queries)==2 and all(all(name in query for name in (
        'tenant_id =','scope_type =','scope_id =','dimension =','substr(')) for query in cell_queries)
    with engine.begin() as connection:
        with pytest.raises(ValueError):statistics.counts(type('NotRoot',(),dict(session=object()))(),first)


def test_postgres_uses_bounded_timestamp_index_plans_with_twenty_thousand_wave_facts(pipeline_postgres,record_testsuite_property):
    engine,factory,_project,source=pipeline_postgres
    _first,_second,a,*_=seed(factory,source);settle(engine)
    with engine.connect() as connection:
        transaction=connection.begin()
        try:
            current=rm.state(connection)
            connection.execute(text("""INSERT INTO console_read_facts
              (tenant_id,entity_type,entity_id,source_id,wave_id,state,attempted,pending,scheduled,expiry_accounted,
               requested_at,completed_at)
              SELECT :tenant,'objects',1000000+n,:source,:wave,'TRANSFERRED',false,false,false,true,
                TIMESTAMPTZ '2026-09-01 00:00:00+00' + n * INTERVAL '1 second',
                TIMESTAMPTZ '2026-11-01 00:00:00+00' + n * INTERVAL '1 second'
              FROM generate_series(1,20000) AS n"""),dict(tenant=current['tenant_id'],source=source,wave=a))
            connection.exec_driver_sql('ANALYZE console_read_facts')
            for field,last in (('requested_at',False),('completed_at',True)):
                column=rm.facts.facts.c[field]
                query=select(column).where(rm.facts.facts.c.tenant_id==current['tenant_id'],
                    rm.facts.facts.c.entity_type=='objects',rm.facts.facts.c.wave_id==a,column.is_not(None))\
                    .order_by(column.desc() if last else column.asc()).limit(1)
                sql=str(query.compile(dialect=connection.dialect,compile_kwargs={'literal_binds':True}))
                plan=connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+sql).scalar_one()[0]['Plan']
                def nodes(value):
                    yield value
                    for child in value.get('Plans',[]):yield from nodes(child)
                assert plan['Node Type']=='Limit' and plan['Actual Rows']==1
                assert not any(node['Node Type']=='Seq Scan' for node in nodes(plan))
                assert any(node.get('Index Name')=='ix_console_facts_wave_'+field for node in nodes(plan))
                assert sum(plan.get(name,0) for name in ('Shared Hit Blocks','Shared Read Blocks'))<64
                record_testsuite_property('pipeline_wave_'+field+'_plan',json.dumps(plan,sort_keys=True))
        finally:transaction.rollback()  # Synthetic derived facts never enter ordinary Root state.


def test_upgrade_rewinds_only_active_wave_metadata_and_publication_cursors(fixture):
    engine,_,_,_=fixture
    with engine.begin() as connection:
        active=dict(rm.state(connection))
        inactive={**active,'id':2,'tenant_id':'inactive-pipeline','capture_enabled':False}
        connection.execute(rm.control.insert().values(**inactive))
        for owner in (active['tenant_id'],inactive['tenant_id'],'retired-pipeline'):
            for kind in ('waves','objects'):
                connection.execute(delete(rm.facts.checkpoint).where(
                    rm.facts.checkpoint.c.tenant_id==owner,rm.facts.checkpoint.c.entity_type==kind))
                connection.execute(rm.facts.checkpoint.insert().values(tenant_id=owner,entity_type=kind,cursor_id=777,done=True))
            connection.execute(delete(rm.facts.panel_bootstrap).where(rm.facts.panel_bootstrap.c.tenant_id==owner))
            connection.execute(rm.facts.panel_bootstrap.insert().values(tenant_id=owner,source_cursor=51,project_cursor=52,
                sources_done=True,projects_done=True,wave_cursor=53,waves_done=True))
        controls=list(connection.execute(select(rm.control)));flags=list(connection.execute(select(rm.routes)))
        statements=[]
        def observe(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
        event.listen(connection,'before_cursor_execute',observe)
        try:statistics.prepare_upgrade(connection)
        finally:event.remove(connection,'before_cursor_execute',observe)
        for row in connection.execute(select(rm.facts.checkpoint)).mappings():
            if row['entity_type'] not in ('waves','objects'):continue
            expected=(0,False) if row['tenant_id']==active['tenant_id'] and row['entity_type']=='waves' else (777,True)
            assert (row['cursor_id'],row['done'])==expected
        for row in connection.execute(select(rm.facts.panel_bootstrap)).mappings():
            assert (row['source_cursor'],row['project_cursor'],row['sources_done'],row['projects_done'])==(51,52,True,True)
            assert (row['wave_cursor'],row['waves_done'])==((0,False) if row['tenant_id']==active['tenant_id'] else (53,True))
        assert list(connection.execute(select(rm.control)))==controls
        assert list(connection.execute(select(rm.routes)))==flags
        assert len(statements)==2 and all(sql.startswith('update console_read_') for sql in statements)


def test_generation_validation_recognizes_all_private_wave_points_without_promoting_them(fixture):
    from app import console_generation_validation as validation
    engine,factory,_project,source=fixture
    _first,_second,a,*_=seed(factory,source);settle(engine)
    with engine.begin() as connection:
        current=rm.state(connection)
        flags=list(connection.execute(select(rm.routes)))
        for family in panels.INTERNAL_FAMILIES:
            expected=rm.published_payload(connection,'ui/'+family,a)
            expected.pop('read_model')
            actual=validation.fresh(connection,current,'ui/'+family,a,rm.now())
            assert actual==expected
            assert family not in panels.READERS
            assert not panels.valid_scope(family,a)
        assert list(connection.execute(select(rm.routes)))==flags


def test_private_input_failure_preserves_old_input_and_cannot_block_the_existing_wave_report(fixture):
    engine,factory,_project,source=fixture
    first,_second,a,*_=seed(factory,source);settle(engine)
    previous=point(engine,a)
    with engine.begin() as connection:
        current=rm.state(connection)
        key=(rm.ledger.c.tenant_id==current['tenant_id'],rm.ledger.c.entity_type=='waves',rm.ledger.c.entity_id==a)
        packet=json.loads(connection.scalar(select(rm.ledger.c.payload_json).where(*key)))
        packet['pipeline_statistics_version']=999
        connection.execute(update(rm.ledger).where(*key).values(payload_json=json.dumps(packet)))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id==current['tenant_id'],
            rm.snapshots.c.scope_type=='ui/source-report-wave',rm.snapshots.c.scope_id==a))
        stamp=rm.now()
        connection.execute(rm.facts.panel_jobs.insert(),[dict(tenant_id=current['tenant_id'],family=family,scope_id=a,
            queued_at=stamp,due_at=stamp,attempts=0,requested_version=current['version'])
            for family in ('pipeline-wave','source-report-wave')])
        assert panels.tick(connection,current,current['version'])==1
        assert panels.tick(connection,current,current['version'])==1
        pending=connection.execute(select(rm.facts.panel_jobs).where(
            rm.facts.panel_jobs.c.tenant_id==current['tenant_id'])).mappings().one()
        assert pending['family']=='pipeline-wave' and pending['attempts']==1
        assert pending['error_code']=='ProjectionUnavailable'
        restored=rm.published_payload(connection,'ui/source-report-wave',a)
        assert restored['wave']['wave_id']==a
        with panels.building(connection,current['tenant_id']) as view:
            with pytest.raises(LookupError):statistics.counts(view,2**62)
    actual=point(engine,a)
    assert actual==previous


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
@pytest.mark.parametrize('pending_type,error_code', [
    (rm.pipeline_history.InputsPending, 'PIPELINE_INPUT_PENDING'),
    (rm.membership.MembershipPending, 'MEMBERSHIP_PENDING'),
    (rm.event_recovery.RecoveryPending, 'EVENT_RECOVERY_PENDING'),
    (rm.ArchivePending, 'ARCHIVE_PENDING'),
])
def test_pending_input_yields_and_coalesces_without_losing_wakeup(backend, pending_type, error_code, request, monkeypatch):
    engine, _factory, project, _source = request.getfixturevalue('fixture' if backend == 'sqlite' else 'pipeline_postgres')
    settle(engine)
    selected = []
    def build(_session, family, identity):
        selected.append((family, identity))
        if family == 'pipeline-run':
            raise pending_type()
        return None
    monkeypatch.setattr(panels, 'build_payload', build)
    with engine.begin() as connection:
        current = rm.state(connection)
        tenant = current['tenant_id']
        connection.execute(delete(rm.facts.panel_jobs).where(rm.facts.panel_jobs.c.tenant_id == tenant))
        stamp = rm.now()
        connection.execute(rm.facts.panel_jobs.insert(), [
            dict(tenant_id=tenant, family='pipeline-run', scope_id=1, queued_at=stamp-timedelta(minutes=2),
                 due_at=stamp-timedelta(minutes=2), attempts=0, requested_version=current['version']),
            dict(tenant_id=tenant, family='source-summary-light', scope_id=2, queued_at=stamp-timedelta(minutes=1),
                 due_at=stamp-timedelta(minutes=1), attempts=0, requested_version=current['version']),
        ])
        assert panels.tick(connection, current, current['version']) == 1
        key = (rm.facts.panel_jobs.c.tenant_id == tenant, rm.facts.panel_jobs.c.family == 'pipeline-run',
               rm.facts.panel_jobs.c.scope_id == 1)
        pending = connection.execute(select(rm.facts.panel_jobs).where(*key)).mappings().one()
        assert pending['error_code'] == error_code and pending['attempts'] == 0
        assert pending['requested_version'] == current['version']
        panels.publish(connection, current, {('project', project), ('pipeline-run', 1)}, current['version'] + 1)
        coalesced = connection.execute(select(rm.facts.panel_jobs).where(*key)).mappings().one()
        assert coalesced['requested_version'] == current['version'] + 1
        assert coalesced['queued_at'] == pending['queued_at']
        if error_code in {'MEMBERSHIP_PENDING', 'EVENT_RECOVERY_PENDING'}:
            assert coalesced['error_code'] is None and coalesced['due_at'] <= pending['due_at']
        else:
            assert (coalesced['due_at'], coalesced['error_code']) == (pending['due_at'], error_code)
        connection.execute(update(rm.facts.panel_jobs).where(*key).values(due_at=stamp-timedelta(seconds=1)))
        assert panels.tick(connection, current, current['version']) == 1
    assert selected == [('pipeline-run', 1), ('source-summary-light', 2)]


def test_pending_input_does_not_erase_concurrent_newer_version(pipeline_postgres, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    engine, _factory, _project, _source = pipeline_postgres
    selected, release = Event(), Event()
    def build(_session, family, _identity):
        assert family == 'pipeline-run'
        selected.set()
        assert release.wait(15)
        raise rm.pipeline_history.InputsPending()
    monkeypatch.setattr(panels, 'build_payload', build)
    with engine.begin() as connection:
        current = rm.state(connection)
        tenant = current['tenant_id']
        connection.execute(delete(rm.facts.panel_jobs).where(rm.facts.panel_jobs.c.tenant_id == tenant))
        stamp = rm.now()
        connection.execute(rm.facts.panel_jobs.insert().values(tenant_id=tenant, family='pipeline-run',
            scope_id=1, queued_at=stamp-timedelta(minutes=1), due_at=stamp-timedelta(minutes=1),
            attempts=0, requested_version=current['version']))
    key = (rm.facts.panel_jobs.c.tenant_id == tenant, rm.facts.panel_jobs.c.family == 'pipeline-run',
           rm.facts.panel_jobs.c.scope_id == 1)
    def consume():
        with engine.begin() as connection:
            return panels.tick(connection, current, current['version'])
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(consume)
        try:
            assert selected.wait(15)
            with engine.begin() as connection:
                connection.execute(update(rm.facts.panel_jobs).where(*key).values(requested_version=current['version']+1))
        finally:
            release.set()
        assert future.result(timeout=15) == 1
    with engine.connect() as connection:
        row = connection.execute(select(rm.facts.panel_jobs).where(*key)).mappings().one()
        assert row['requested_version'] == current['version'] + 1
        # The older attempt must not impose its dependency/backoff on the
        # concurrent request, which may already have different inputs.
        assert row['error_code'] is None and row['attempts'] == 0
        assert row['due_at'] <= rm.now()


def test_invalid_wave_metadata_is_a_compensable_unknown_not_an_empty_pipeline(fixture):
    engine,factory,_project,source=fixture
    first,_second,a,*_=seed(factory,source);settle(engine)
    with engine.begin() as connection:
        current=rm.state(connection)
        key=(rm.ledger.c.tenant_id==current['tenant_id'],rm.ledger.c.entity_type=='waves',rm.ledger.c.entity_id==a)
        original=json.loads(connection.scalar(select(rm.ledger.c.payload_json).where(*key)))
        invalid={**original,**statistics.encode('waves',dict(pipeline_run_id=first,status=[]))}
        rm._apply(connection,current,'waves',a,invalid)
        with panels.building(connection,current['tenant_id']) as view:
            with pytest.raises(rm.ProjectionUnavailable):statistics.counts(view,first)
        # Repair/deletion compensates the unknown signal in the same existing
        # replacement path; no namespace rebuild or inventory count is needed.
        rm._apply(connection,current,'waves',a,original)
        with panels.building(connection,current['tenant_id']) as view:
            assert statistics.counts(view,first)==dict(waves=2,completed_waves=1)


@pytest.mark.parametrize('backend',['sqlite','postgres'])
def test_schema104_upgrade_is_metadata_only_idempotent_and_preserves_native103_receipt(request,backend):
    from app import console_export_pg_attempts as native
    from app.production_migrations import MIGRATION_DESCRIPTIONS,PRODUCTION_SCHEMA_VERSION,migrate,migration_checksum
    engine,_,_,_=request.getfixturevalue('fixture' if backend=='sqlite' else 'pipeline_postgres')
    with engine.begin() as connection:
        native.install(connection)
        connection.execute(text('CREATE TABLE raijin_schema_revisions (version INTEGER PRIMARY KEY, '
            'applied_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,description TEXT NOT NULL,checksum VARCHAR(64))'))
        connection.execute(text('INSERT INTO raijin_schema_revisions(version,description,checksum) VALUES (:v,:d,:c)'),
            [dict(v=version,d=MIGRATION_DESCRIPTIONS[version],c=migration_checksum(version,MIGRATION_DESCRIPTIONS[version]))
                for version in range(1,104)])
        native_receipt=connection.execute(text('SELECT * FROM raijin_schema_revisions WHERE version=103')).one()
        controls=list(connection.execute(select(rm.control)));flags=list(connection.execute(select(rm.routes)))
    statements=[]
    def observe(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',observe)
    try:
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
        with engine.begin() as connection:
            # A repeated startup must not re-request already progressing work.
            connection.execute(update(rm.facts.checkpoint).where(rm.facts.checkpoint.c.entity_type=='waves')
                .values(cursor_id=77,done=True))
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',observe)
    with engine.connect() as connection:
        assert connection.execute(text('SELECT * FROM raijin_schema_revisions WHERE version=103')).one()==native_receipt
        assert list(connection.execute(select(rm.control)))==controls
        assert list(connection.execute(select(rm.routes)))==flags
        assert list(connection.execute(select(rm.facts.checkpoint.c.cursor_id,rm.facts.checkpoint.c.done).where(
            rm.facts.checkpoint.c.entity_type=='waves')))==[(77,True)]
    assert not any(marker in sql for sql in statements for marker in (
        'from objects','join objects','from transfer_queue_items','from tasks','from events',
        'from waves','insert into objects','update objects','delete from objects'))


def test_metadata_replay_is_bounded_and_repairs_old_packet_coverage_without_inventory_replay(fixture):
    engine,factory,_project,source=fixture
    first,_second,a,_b,_objects,_at=seed(factory,source)
    settle(engine)
    with engine.begin() as connection:
        current=rm.state(connection)
        condition=(rm.ledger.c.tenant_id==current['tenant_id'],rm.ledger.c.entity_type=='waves',rm.ledger.c.entity_id==a)
        packet=json.loads(connection.scalar(select(rm.ledger.c.payload_json).where(*condition)))
        for name in ('pipeline_statistics_version','pipeline_run_id','pipeline_statistics_invalid','pipeline_wave_completed'):
            packet.pop(name)
        connection.execute(update(rm.ledger).where(*condition).values(payload_json=json.dumps(packet)))
        connection.execute(delete(rm.cells).where(rm.cells.c.tenant_id==current['tenant_id'],
            rm.cells.c.scope_type=='global',rm.cells.c.scope_id==0,rm.cells.c.dimension==f'pipeline-waves:{first}'))
        # Remove b's old membership too, emulating a pre-feature generation.
        for identity,raw in connection.execute(select(rm.ledger.c.entity_id,rm.ledger.c.payload_json).where(
                rm.ledger.c.tenant_id==current['tenant_id'],rm.ledger.c.entity_type=='waves')):
            value=json.loads(raw)
            for name in ('pipeline_statistics_version','pipeline_run_id','pipeline_statistics_invalid','pipeline_wave_completed'):value.pop(name,None)
            connection.execute(update(rm.ledger).where(rm.ledger.c.tenant_id==current['tenant_id'],
                rm.ledger.c.entity_type=='waves',rm.ledger.c.entity_id==identity).values(payload_json=json.dumps(value)))
        statistics.prepare_upgrade(connection)
        with panels.building(connection,current['tenant_id']) as view:
            with pytest.raises(rm.ProjectionUnavailable):statistics.counts(view,first)
        assert rm.facts.replay(connection,current['tenant_id'],1)==1
        assert len(list(connection.execute(select(rm.changes).where(rm.changes.c.tenant_id==current['tenant_id']))))<=1
    settle(engine)
    assert inputs(engine,first)==dict(waves=2,completed_waves=1)
    assert point(engine,a)['pipeline_run_id']==first


@pytest.mark.parametrize('damage',['oversized','negative','fraction','boolean','impossible','empty'])
def test_malformed_counter_is_unavailable_not_zero(fixture,damage):
    engine,factory,_project,source=fixture
    first,*_=seed(factory,source);settle(engine)
    value={'oversized':' '*2049,'negative':'{"objects":-1}','fraction':'{"objects":1.2}',
        'boolean':'{"objects":true}','impossible':'{"objects":1,"completed_waves":2}','empty':'{}'}[damage]
    with engine.begin() as connection:
        current=rm.state(connection)
        connection.execute(update(rm.cells).where(rm.cells.c.tenant_id==current['tenant_id'],rm.cells.c.scope_type=='global',
            rm.cells.c.scope_id==0,rm.cells.c.dimension==f'pipeline-waves:{first}').values(metrics_json=value))
    with pytest.raises(rm.ProjectionUnavailable):inputs(engine,first)
