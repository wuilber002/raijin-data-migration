"""Real producer + light paged reader, including completed/reopened waves."""
import json
from datetime import timedelta

import pytest
from fastapi import HTTPException
from fastapi.encoders import jsonable_encoder
from sqlalchemy import delete, event, select, text, update
from sqlalchemy.orm import Session, sessionmaker

from app import main, console_read_models as rm, console_read_panels as panels
from app import console_restore_monitor as monitor
from test_console_read_models import settle
from test_console_read_models_integration import fixture
from test_cost_pricing_reads_postgres import pricing_postgres


def seed(factory,source):
    with factory() as session:
        waves=[]
        for state in ('DRAFT','RESTORING','FAILED','PAUSED','SUPERSEDED','COMPLETED'):
            wave=main.Wave(source_id=source,name='monitor-'+state,status=state,max_bytes=2**45,
                restore_days=3,restore_tier='BULK',planned_restore_at=rm.now())
            session.add(wave);session.flush();waves.append(wave.id)
            if state in ('FAILED','PAUSED'):
                session.add(main.Task(wave_id=wave.id,kind='SUBMIT_BATCH_RESTORE',state='FAILED',attempts=1))
        for state,size in (('RESTORED',2**40),('TRANSFERRED',722),('VERIFIED',723),('FAILED',724),('DISCOVERED',725)):
            session.add(main.ObjectRecord(source_id=source,wave_id=waves[-1],object_key='monitor-'+state,
                state=state,size_bytes=size,is_current_revision=state!='FAILED',
                storage_class='GLACIER' if state=='FAILED' else 'STANDARD'))
        session.commit()
        return waves


def promote(engine, project):
    # This subreader inherits the existing queue gate; no new rollout.
    with engine.begin() as connection:
        control=rm.state(connection)
        connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(control),route='transfer-queue',
            scope_id=project,enabled=True,verified_version=control['version'],verified_at=rm.now()))
        connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(control),route=monitor.proof_route(control),
            scope_id=project,enabled=True,verified_version=control['version'],verified_at=rm.now()))


def test_navigation_aliases_never_own_expiry_and_tombstone_nonprocessing_receipts():
    task={'state':'FAILED','fact_expires_at':'2026-12-06T12:00:00Z','expiry_accounted':False,
          **monitor.encode('tasks',{'state':'FAILED'})}
    alias=monitor.aliases('tasks',task)[monitor.NAV_TASKS]
    assert alias['fact_expires_at'] is None and alias['expiry_accounted'] is True
    assert task['fact_expires_at'] is not None and task['expiry_accounted'] is False
    assert monitor.aliases('tasks',monitor.encode('tasks',{'state':'CANCELLED','error':None}))=={monitor.NAV_TASKS:None}
    assert monitor.aliases('tasks',None)=={monitor.NAV_TASKS:None}
    assert monitor.aliases('events',{'monitor_nav_version':1,'kind':'UNRELATED'})=={monitor.NAV_EVENT_FACTS:None}
    assert monitor.aliases('objects',task)=={}


def test_monitor_expiry_uses_only_undelivered_restore_requests(fixture):
    engine,factory,project,source=fixture
    now=rm.now()
    deadline=now+timedelta(hours=6)
    with factory() as session:
        ids=[]
        for name in ('mixed','standard','unknown','intelligent','delivered'):
            wave=main.Wave(source_id=source,name=name,status='TRANSFER_DRAINING',
                max_bytes=100,restore_days=3,restore_tier='BULK')
            session.add(wave)
            session.flush()
            ids.append(wave.id)
        for index,state,request,expires in (
            (0,'VERIFIED',now,now+timedelta(hours=1)),
            (0,'PRESENT_IN_DESTINATION',now,now+timedelta(hours=2)),
            (0,'RESTORED',now,deadline),
            (0,'TRANSFERRING',now,now+timedelta(hours=10)),
            (1,'RESTORED',None,None),
            (2,'RESTORE_REQUESTED',now,None),
            (3,'RESTORED',now,None),
            (4,'VERIFIED',now,deadline),
        ):
            session.add(main.ObjectRecord(source_id=source,wave_id=ids[index],
                object_key=f'expiry-{index}-{state}',size_bytes=1,
                storage_class='INTELLIGENT_TIERING' if index==3 else 'GLACIER' if request else 'STANDARD',
                state=state,restore_requested_at=request,restore_expires_at=expires))
        session.commit()
    settle(engine)
    def clocks(result):
        rows={row['wave_id']:row['expiry_clock'] for row in result['items']}
        return [rows[identity] for identity in ids]
    expected=[monitor.expiry_clock(True,deadline),monitor.expiry_clock(False,None),
              monitor.expiry_clock(True,None),monitor.expiry_clock(True,None),monitor.expiry_clock(True,None)]
    def windows(result):
        rows={row['wave_id']:row['expiry_window'] for row in result['items']}
        return [rows[identity] for identity in ids]
    with factory() as session:
        legacy=main.restore_monitor(session=session,project_id=project)
        assert clocks(legacy)==expected
        assert windows(legacy)[0]==dict(pending_files=2,pending_bytes=2,untimed_files=0,
                                      last_expires_at=(now+timedelta(hours=10)).isoformat())
        assert [(row['pending_files'],row['untimed_files']) for row in windows(legacy)[2:]]==[(1,0),(1,1),(0,0)]
    promote(engine,project)
    with factory() as session:
        current=monitor.read(session,project_id=project)
        assert clocks(current)==expected
        assert windows(current)==windows(legacy)
        obj=session.scalar(select(main.ObjectRecord).where(main.ObjectRecord.object_key=='expiry-0-RESTORED'))
        obj.state='TRANSFERRED'
        session.commit()
    settle(engine)
    with factory() as session:
        assert clocks(monitor.read(session,project_id=project))[0]==monitor.expiry_clock(True,now+timedelta(hours=10))
    with engine.begin() as connection:
        current=rm.state(connection)
        matches=(rm.snapshots.c.tenant_id==current['tenant_id'],
                 rm.snapshots.c.scope_type==monitor.SCOPE,rm.snapshots.c.scope_id==ids[0])
        payload=json.loads(connection.scalar(select(rm.snapshots.c.payload_json).where(*matches)))
        payload.pop('expiry_clock')
        connection.execute(update(rm.snapshots).where(*matches).values(payload_json=json.dumps(payload)))
        assert panels.enqueue_missing_monitor_expiry(connection,current,current['version'])==1
    settle(engine)
    with factory() as session:
        assert clocks(monitor.read(session,project_id=project))[0]==monitor.expiry_clock(True,now+timedelta(hours=10))


def test_persisted_monitor_reads_wave_clock_without_scanning_objects(fixture):
    engine,factory,project,source=fixture
    started=rm.now()-timedelta(days=4)
    with factory() as session:
        wave=main.Wave(source_id=source,name='clock',status='TRANSFER_DRAINING',max_bytes=100,
                       restore_days=3,restore_tier='BULK',transfer_observed_started_at=started)
        session.add(wave);session.commit();identity=wave.id
    settle(engine)
    promote(engine,project)
    with factory() as session:
        result=monitor.read(session,project_id=project)
    row=next(row for row in result['items'] if row['wave_id']==identity)
    assert row['operational_state_since'].replace(tzinfo=None)==started.replace(tzinfo=None)
    with factory() as session:
        session.get(main.Wave,identity).transfer_observed_started_at=None
        session.commit()
    with factory() as session:
        result=monitor.read(session,project_id=project)
    row=next(row for row in result['items'] if row['wave_id']==identity)
    assert row['operational_state_since'] is None


def test_navigation_upgrade_only_rewinds_active_task_event_checkpoints(fixture):
    engine,_,_,_=fixture
    with engine.begin() as connection:
        active=dict(rm.state(connection))
        inactive={**active,'id':2,'tenant_id':'inactive-navigation','capture_enabled':False}
        connection.execute(rm.control.insert().values(**inactive))
        for owner in (active['tenant_id'],inactive['tenant_id'],'retired-navigation'):
            for kind in ('tasks','events','objects'):
                connection.execute(delete(rm.facts.checkpoint).where(
                    rm.facts.checkpoint.c.tenant_id==owner,rm.facts.checkpoint.c.entity_type==kind))
                connection.execute(rm.facts.checkpoint.insert().values(
                    tenant_id=owner,entity_type=kind,cursor_id=777,done=True))
        flags=list(connection.execute(select(rm.routes)))
        controls=list(connection.execute(select(rm.control)))
        statements=[]
        def observe(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
        event.listen(connection,'before_cursor_execute',observe)
        try:monitor.prepare_upgrade(connection)
        finally:event.remove(connection,'before_cursor_execute',observe)
        for row in connection.execute(select(rm.facts.checkpoint)).mappings():
            if row['entity_type'] not in ('tasks','events','objects'):continue
            rewound=row['tenant_id']==active['tenant_id'] and row['entity_type'] in ('tasks','events')
            assert (row['cursor_id'],row['done'])==((0,False) if rewound else (777,True))
        assert list(connection.execute(select(rm.routes)))==flags
        assert list(connection.execute(select(rm.control)))==controls
        assert len(statements)==1 and statements[0].startswith('update console_read_facts_bootstrap ')
        assert not any(' from '+name in statements[0] for name in ('tasks','events','objects','transfer_queue_items'))


@pytest.mark.parametrize('scoped',[False,True])
def test_all_states_exact_integer_counts_and_bytes_pages_without_live_inventory_or_request_writes(fixture,scoped):
    engine,factory,project,source=fixture
    waves=seed(factory,source)
    with factory() as session:
        expected=jsonable_encoder(main.restore_monitor(session=session,project_id=project if scoped else None))
    settle(engine)
    promote(engine,project if scoped else 0)
    statements=[]
    def observe(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',observe)
    try:
        ids=[];page=1
        while True:
            with factory() as session:
                result=jsonable_encoder(main.restore_monitor(session=session,project_id=project if scoped else None,
                    page=page,limit=5))
            assert result['read_model']['availability']=='AVAILABLE',result['read_model']
            ids.extend(row['wave_id'] for row in result['items'])
            for row in result['items']:
                original=next(item for item in expected['items'] if item['wave_id']==row['wave_id'])
                if row['wave_id']==waves[-1]:
                    assert row['storage_classes']==['GLACIER','STANDARD']
                    assert row['tier_totals']=={'GLACIER':dict(objects=1,bytes=724),
                                                'STANDARD':dict(objects=4,bytes=2**40+722+723+725)}
                assert row==original
            if result['page']==result['total_pages']:break
            page+=1
    finally:event.remove(engine,'before_cursor_execute',observe)
    assert ids==[waves[i] for i in (1,5,2,3)]
    assert not any(token in sql for sql in statements for token in ('from objects','join objects',
        'from transfer_queue_items','from console_read_cells','from console_read_contributions','sum(',
        'from tasks','from events','from restore_attempts','from transfer_lane_segments'))
    counts=[sql for sql in statements if 'count(' in sql]
    assert counts and all('count(*) over' in sql and 'from waves' in sql for sql in counts)
    assert not any(sql.startswith(('insert ','update ','delete ','create ','alter ')) for sql in statements)


@pytest.mark.parametrize('damage',['missing','future-contract','wrong-generation','wrong-owner','oversized','negative','bool','invalid-json','missing-proof','future-proof','legacy-proof'])
def test_bad_numeric_point_never_falls_back_or_fabricates_zero(fixture,damage):
    engine,factory,project,source=fixture
    wave=seed(factory,source)[-1];settle(engine);promote(engine,project)
    with engine.begin() as connection:
        predicate=(rm.snapshots.c.scope_type==monitor.SCOPE,rm.snapshots.c.scope_id==wave)
        value=json.loads(connection.scalar(select(rm.snapshots.c.payload_json).where(*predicate)))
        if damage in {'missing-proof','future-proof','legacy-proof'}:
            control=rm.state(connection)
            key=(rm.routes.c.route==monitor.proof_route(control),rm.routes.c.scope_id==project)
            if damage=='missing-proof':connection.execute(delete(rm.routes).where(*key))
            elif damage=='legacy-proof':connection.execute(update(rm.routes).where(*key).values(
                route=monitor.proof_route(control).replace('rm2:','rm1:')))
            else:connection.execute(update(rm.routes).where(*key).values(verified_version=control['version']+1))
        elif damage=='missing':connection.execute(delete(rm.snapshots).where(*predicate))
        elif damage=='future-contract':connection.execute(update(rm.snapshots).where(*predicate).values(contract_version=999))
        elif damage=='wrong-generation':connection.execute(update(rm.snapshots).where(*predicate).values(generation='f'*32))
        else:
            if damage=='wrong-owner':value['source_id']=source+1000
            if damage=='negative':value['failed_bytes']=-1
            if damage=='bool':value['total_files']=True
            raw='x'*5000 if damage=='oversized' else '{' if damage=='invalid-json' else json.dumps(value)
            connection.execute(update(rm.snapshots).where(*predicate).values(payload_json=raw))
    with factory() as session,pytest.raises(HTTPException) as failure:
        main.restore_monitor(session=session,project_id=project)
    assert failure.value.status_code==503


def test_dismiss_reopen_and_progress_publication_preserve_actual_action_guards(fixture):
    engine,factory,project,source=fixture
    wave=seed(factory,source)[-1];settle(engine);promote(engine,project)
    with factory() as session:
        assert main.dismiss_restore_monitor_wave(wave,main.RestoreMonitorDismiss(confirmed=True),session,project)['wave_preserved']
    # Navigation applies the acknowledgement immediately, before Root catches up.
    with factory() as session:
        assert wave not in [row['wave_id'] for row in main.restore_monitor(session=session,project_id=project)['items']]
        row=session.get(main.Wave,wave);row.status='TRANSFERRING';session.commit()
    with factory() as session:
        response=main.restore_monitor(session=session,project_id=project)
        assert response['items'][0]['wave_id']==wave and not response['items'][0]['can_dismiss']
        assert response['read_model']['availability']=='STALE'
        assert 'WAVE_METADATA_PENDING' in response['read_model']['reason_codes']
        with pytest.raises(HTTPException):main.dismiss_restore_monitor_wave(wave,main.RestoreMonitorDismiss(confirmed=True),session,project)
    settle(engine)
    with factory() as session:
        obj=session.scalar(select(main.ObjectRecord).where(main.ObjectRecord.wave_id==wave,main.ObjectRecord.state=='DISCOVERED'))
        obj.state='TRANSFERRED';session.commit()
    settle(engine)
    with factory() as session:
        row=main.restore_monitor(session=session,project_id=project)['items'][0]
        assert row['transferred_files']==3 and row['transferred_bytes']==722+723+725


def test_lifecycle_pages_use_indexed_receipts_and_compensate_error_only_corrections(fixture):
    engine,factory,project,source=fixture
    with factory() as session:
        waves=[]
        for index,status in enumerate(['PAUSED']*9+['SUPERSEDED','RESTORING','RESTORE_SCHEDULED','TRANSFERRING','COMPLETED']):
            wave=main.Wave(source_id=source,name='navigation-'+str(index),status=status,max_bytes=1000,restore_days=3,restore_tier='BULK')
            session.add(wave);session.flush();waves.append(wave.id)
        empty_error=main.Task(wave_id=waves[2],kind='SUBMIT_BATCH_RESTORE',state='CANCELLED',error='')
        session.add_all([
            main.Task(wave_id=waves[0],kind='SUBMIT_BATCH_RESTORE',state='CANCELLED',attempts=1),
            main.Task(wave_id=waves[1],kind='SUBMIT_BATCH_RESTORE',state='READY',failure_count=1),empty_error,
            main.Task(wave_id=waves[3],kind='SUBMIT_BATCH_RESTORE',state='FAILED'),
            main.Event(wave_id=waves[4],kind='CONTINUOUS_TRANSFER_SETUP_FAILED',message='local evidence'),
            main.RestoreAttempt(wave_id=waves[5],aws_region='us-east-1'),
            main.Task(wave_id=waves[7],kind='SUBMIT_BATCH_RESTORE',state='CANCELLED'),
            main.Task(wave_id=waves[9],kind='SUBMIT_BATCH_RESTORE',state='FAILED',attempts=1),
        ])
        obj=main.ObjectRecord(source_id=source,wave_id=waves[10],object_key='leased',size_bytes=1,state='TRANSFERRING')
        session.add(obj);session.flush()
        session.add(main.TransferQueueItem(source_id=source,wave_id=waves[10],object_id=obj.id,size_bytes=1,state='LEASED'))
        lane_obj=main.ObjectRecord(source_id=source,wave_id=waves[6],object_key='past-lane',size_bytes=1,state='DISCOVERED')
        session.add(lane_obj);session.flush()
        lane_item=main.TransferQueueItem(source_id=source,wave_id=waves[6],object_id=lane_obj.id,size_bytes=1,state='READY')
        session.add(lane_item);session.flush()
        session.add(main.TransferLaneSegment(wave_id=waves[6],source_id=source,queue_item_id=lane_item.id,
            started_at=rm.now(),bytes_transferred=0,object_count=0))
        session.commit();task_id=empty_error.id
        expected=[waves[10],waves[12],waves[11],waves[13],*waves[:7]]
    settle(engine)
    with engine.connect() as connection:
        assert monitor.compare(connection,rm.state(connection),project)['matches']
    promote(engine,project)
    found=[]
    for page in (1,2,3):
        with factory() as session:
            result=main.restore_monitor(session=session,project_id=project,page=page)
        assert result['total_items']==11 and result['total_pages']==3 and result['page']==page
        found.extend(row['wave_id'] for row in result['items'])
    assert found==expected
    with factory() as session:
        session.get(main.Task,task_id).error=None;session.commit()
    settle(engine)
    with engine.connect() as connection:
        assert monitor.compare(connection,rm.state(connection),project)['matches']
        rows=monitor.page_rows(connection,project,rm.state(connection)['tenant_id'],99,5)
    assert [row['id'] for row in rows]==[identity for identity in expected if identity!=waves[2]][5:]
    assert all(row['total']==10 for row in rows)


def test_queue_promotion_checks_navigation_even_when_all_numeric_points_match(fixture):
    engine,factory,project,source=fixture
    waves=seed(factory,source);settle(engine)
    with engine.begin() as connection:
        control=rm.state(connection)
        assert monitor.compare(connection,control,project)['matches']
        connection.execute(delete(rm.facts.facts).where(rm.facts.facts.c.tenant_id==control['tenant_id'],
            rm.facts.facts.c.entity_type==monitor.NAV_TASKS,rm.facts.facts.c.wave_id==waves[2]))
        assert not monitor.compare(connection,control,project)['matches']
    with pytest.raises(rm.ProjectionUnavailable,match='Divergência'):
        panels.configure_reader(engine,'transfer-queue',project,promote=True)


def test_explicit_rollback_keeps_legacy_and_project_scopes_do_not_leak(fixture):
    engine,factory,project,source=fixture
    seed(factory,source);settle(engine);promote(engine,0)
    with factory() as session:
        other=main.MigrationProject(name='outside-monitor');session.add(other);session.commit();identity=other.id
    with factory() as session:
        assert main.restore_monitor(session=session,project_id=identity)['items']==[]
    # An inherited global flag must be overridden even if no exact project
    # flag has ever existed; updating a missing row would silently do nothing.
    panels.configure_reader(engine,'transfer-queue',project,demote=True)
    with factory() as session:
        assert 'read_model' not in main.restore_monitor(session=session,project_id=project)


def test_invalid_applied_cell_does_not_replace_last_good_point_and_transfer_only_work_enqueues_monitor(fixture):
    engine,factory,project,source=fixture
    wave=seed(factory,source)[-1];settle(engine);promote(engine,project)
    statements=[]
    def observe(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    with engine.begin() as connection:
        control=rm.state(connection)
        key=(rm.snapshots.c.scope_type==monitor.SCOPE,rm.snapshots.c.scope_id==wave)
        before=connection.scalar(select(rm.snapshots.c.payload_json).where(*key))
        # Use the exact applied storage-class key, not a fixture assumption.
        dimension,raw=connection.execute(select(rm.cells.c.dimension,rm.cells.c.metrics_json).where(
            rm.cells.c.tenant_id==control['tenant_id'],rm.cells.c.scope_type=='wave',
            rm.cells.c.scope_id==wave,rm.cells.c.dimension.like('all:FAILED:%'))).one()
        value=json.loads(raw);value['failed_bytes']=-1
        connection.execute(update(rm.cells).where(rm.cells.c.tenant_id==control['tenant_id'],
            rm.cells.c.scope_type=='wave',rm.cells.c.scope_id==wave,rm.cells.c.dimension==dimension).values(metrics_json=json.dumps(value)))
        panels.publish(connection,control,{('source',source),('wave',wave)},control['version'],
            families=panels.PROGRESS_FAMILIES['transfer'])
        # Inspect the new per-wave phase alone, independent of queue work.
        from app import console_read_facts as facts
        connection.execute(delete(facts.panel_jobs).where(facts.panel_jobs.c.tenant_id==control['tenant_id'],
            facts.panel_jobs.c.family!=monitor.FAMILY))
        event.listen(connection,'before_cursor_execute',observe)
        try:assert panels.tick(connection,control,control['version']+1)==1
        finally:event.remove(connection,'before_cursor_execute',observe)
        assert connection.scalar(select(rm.snapshots.c.payload_json).where(*key))==before
        assert connection.scalar(select(facts.panel_jobs.c.error_code).where(
            facts.panel_jobs.c.family==monitor.FAMILY,facts.panel_jobs.c.scope_id==wave))=='ProjectionUnavailable'
    assert not any(token in sql for sql in statements for token in ('from objects','from transfer_queue_items'))
    with factory() as session:
        response=main.restore_monitor(session=session,project_id=project)
        assert next(row for row in response['items'] if row['wave_id']==wave)['failed_bytes']==724
        assert response['read_model']['availability']=='STALE'
        assert 'PANEL_PUBLICATION_PENDING' in response['read_model']['reason_codes']


def test_publication_bounds_old_snapshot_body_before_repairing_a_corrupt_point(fixture):
    engine,factory,project,source=fixture
    wave=seed(factory,source)[-1];settle(engine)
    statements=[]
    def observe(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    with engine.begin() as connection:
        control=rm.state(connection)
        key=(rm.snapshots.c.scope_type==monitor.SCOPE,rm.snapshots.c.scope_id==wave)
        connection.execute(update(rm.snapshots).where(*key).values(payload_json='unrecognized'*10000))
        panels.publish(connection,control,{('source',source),('wave',wave)},control['version'],families={monitor.FAMILY})
        event.listen(connection,'before_cursor_execute',observe)
        try:assert panels.tick(connection,control,control['version'])==1
        finally:event.remove(connection,'before_cursor_execute',observe)
        body=connection.scalar(select(rm.snapshots.c.payload_json).where(*key))
        assert len(body)<=monitor.MAX_ROW and json.loads(body)['failed_bytes']==724
    reads=[sql for sql in statements if sql.startswith('select ') and 'from console_read_snapshots' in sql]
    assert reads and all('substr(console_read_snapshots.payload_json' in sql for sql in reads)


def test_global_wave_counts_are_independent_of_page_and_match_projection(fixture):
    engine,factory,project,source=fixture
    with factory() as session:
        session.merge(main.RuntimeSettings(id=1,dynamic_restore_max_slots=4))
        for i,(status,states) in enumerate([
            ('RESTORE_DRAINING',['READY','AVAILABLE']),('RESTORING',[]),
            ('TRANSFER_DRAINING',['MULTIPART_RESUME']),('TRANSFER_DRAINING',['RETRY_WAIT']),
            ('TRANSFERRING',['LEASED']),('RESTORE_SCHEDULED',[]),('PAUSED',['READY']),
            ('RESTORE_REQUEST_ACCEPTED',[]),('RESTORED',['READY'])]):
            wave=main.Wave(source_id=source,name=f'count-{i}',status=status,max_bytes=100,
                restore_days=3,restore_tier='BULK')
            session.add(wave);session.flush()
            for state in states:
                obj=main.ObjectRecord(source_id=source,wave_id=wave.id,object_key=f'count-{i}-{state}',
                    size_bytes=1,state='RESTORED')
                session.add(obj);session.flush()
                session.add(main.TransferQueueItem(source_id=source,wave_id=wave.id,
                    object_id=obj.id,size_bytes=1,state=state))
        session.commit()
    for projected in (False,True):
        if projected:
            settle(engine,max_turns=300)
            promote(engine,0)
        with factory() as session:
            overview=main.restore_monitor(session=session,overview=True)
            assert overview['page_size']==(128 if projected else 5)
            assert overview['total_pages']==1 and overview['total_items']==4
            rows=[]
            for page in (1,2):
                result=main.restore_monitor(session=session,page=page)
                rows.extend(result['items'])
                assert result['page']==page
                assert (result['restoring_waves'],result['available_waves'])==(3,3)
                assert result['restore_max_slots']==4
            assert overview['items']==rows[:4]
            assert [row['wave_name'] for row in overview['items']]==['count-0','count-2','count-4','count-8']


def test_transfer_deadlines_and_overview_filter_precede_pagination(fixture):
    engine,factory,project,source=fixture
    now=rm.now()
    with factory() as session:
        for name,status,items in [
            ('standard','TRANSFER_DRAINING',[('READY',None)]),
            ('paused','PAUSED',[('READY',1)]),
            ('failed','RESTORE_REQUEST_FAILED',[('AVAILABLE',1)]),
            ('complete','COMPLETED',[]),('verified','VERIFIED',[]),
            ('scheduled','RESTORE_SCHEDULED',[]),('waiting','RESTORING',[]),
            ('retry','TRANSFER_DRAINING',[('RETRY_WAIT',1)]),
            ('partial','RESTORING',[('AVAILABLE',8)]),
            ('resume','TRANSFER_DRAINING',[('MULTIPART_RESUME',8)]),
            ('copy','TRANSFERRING',[('LEASED',4)]),
            ('mixed','RESTORE_DRAINING',[('READY',12),('RETRY_WAIT',2)]),
            ('untimed','RESTORED',[('READY',None)]),
            ('partial-failure','TRANSFER_DRAINING',[('READY',None),('FAILED',None)])]:
            wave=main.Wave(source_id=source,name=name,status=status,max_bytes=100,
                restore_days=3,restore_tier='BULK',poll_count=1)
            session.add(wave);session.flush()
            for state,hours in items:
                expiry=now+timedelta(hours=hours) if hours else None
                obj=main.ObjectRecord(source_id=source,wave_id=wave.id,object_key=f'{name}-{state}',
                    size_bytes=1,state='FAILED' if state=='FAILED' else 'RESTORED',
                    storage_class='GLACIER' if hours else 'STANDARD',
                    restore_requested_at=now if hours else None,restore_expires_at=expiry)
                session.add(obj);session.flush()
                session.add(main.TransferQueueItem(source_id=source,wave_id=wave.id,object_id=obj.id,
                    size_bytes=1,state=state,restore_expires_at=expiry))
        session.commit()
    available=['mixed','copy','partial','resume','standard','untimed']
    others=['partial-failure','retry','waiting','scheduled','complete','verified','paused','failed']
    for projected in (False,True):
        if projected:
            settle(engine,max_turns=300)
            promote(engine,0)
        with factory() as session:
            for overview,expected in [(True,available),(False,available+others)]:
                def page(number):
                    return main.restore_monitor(session=session,page=number,overview=overview)
                first=page(1)
                assert first['total_items']==len(expected)
                pages=[first]+[page(n) for n in range(2,first['total_pages']+1)]
                assert [row['wave_name'] for p in pages for row in p['items']]==expected


def test_tier_reference_rejects_swapped_bytes_even_when_wave_total_matches(fixture):
    engine,factory,project,source=fixture
    identity=seed(factory,source)[-1]
    settle(engine)
    with engine.begin() as connection:
        key=(rm.snapshots.c.scope_type==monitor.SCOPE,rm.snapshots.c.scope_id==identity)
        value=json.loads(connection.scalar(select(rm.snapshots.c.payload_json).where(*key)))
        value['tier_totals']['GLACIER']['bytes']+=1
        value['tier_totals']['STANDARD']['bytes']-=1
        connection.execute(update(rm.snapshots).where(*key).values(payload_json=json.dumps(value)))
    assert not panels.configure_reader(engine,'transfer-queue',project)['matches']


def test_queue_gate_compares_every_historical_page_and_cannot_promote_a_matching_prefix(fixture):
    engine,factory,project,source=fixture
    with factory() as session:
        waves=[main.Wave(source_id=source,name='historical-'+str(index),status='COMPLETED',
            max_bytes=1000,restore_days=3,restore_tier='BULK') for index in range(29)]
        session.add_all(waves);session.flush();ids=[wave.id for wave in waves]
        session.get(main.Wave,ids[-1]).restore_monitor_dismissed_at=rm.now()
        session.commit()
    # 29 historical waves enqueue several independent publication families.
    # The old 100-turn helper also fails with the reference writer, after the
    # inbox drains, while valid wave publications are still queued. Preserve
    # every pending check and the real ten-entity quantum; allow finite drain.
    settle(engine, max_turns=300)
    gate=panels.configure_reader(engine,'transfer-queue',project)
    assert gate['matches'] and gate['monitor_waves_checked']==29
    with engine.begin() as connection:
        key=(rm.snapshots.c.scope_type==monitor.SCOPE,rm.snapshots.c.scope_id==ids[-1])
        value=json.loads(connection.scalar(select(rm.snapshots.c.payload_json).where(*key)))
        value.update(total_files=1,total_bytes=722)  # Shape-valid, wrong original reference.
        connection.execute(update(rm.snapshots).where(*key).values(payload_json=json.dumps(value)))
    assert not panels.configure_reader(engine,'transfer-queue',project)['matches']
    with pytest.raises(rm.ProjectionUnavailable,match='Divergência'):
        panels.configure_reader(engine,'transfer-queue',project,promote=True)
    with engine.connect() as connection:
        assert not rm.route_enabled(connection,'transfer-queue',project)
        control=rm.state(connection)
        for options in (dict(budget_seconds=1e-9),dict(max_bytes=1024)):
            with pytest.raises(rm.ProjectionUnavailable,match='promoção parcial'):
                monitor.compare(connection,control,project,**options)


@pytest.mark.parametrize('failure',['maintenance','reference'])
def test_history_comparison_participates_in_maintenance_and_never_leaves_a_partial_proof(fixture,monkeypatch,failure):
    from app import maintenance
    engine,factory,project,source=fixture
    seed(factory,source);settle(engine)
    if failure=='maintenance':
        maintenance.enter(engine,actor='local-test',reason='reference barrier')
        expected=rm.ProjectionUnavailable
    else:
        def fail(*_args,**_kwargs):
            with engine.connect() as connection:
                assert connection.execute(select(maintenance.operations.c.id)).first() is not None
            raise RuntimeError('reference interrupted')
        monkeypatch.setattr(monitor,'compare',fail);expected=RuntimeError
    with pytest.raises(expected):panels.configure_reader(engine,'transfer-queue',project,promote=True)
    with engine.connect() as connection:
        assert connection.execute(select(maintenance.operations)).first() is None
        assert not rm.route_enabled(connection,'transfer-queue',project)
        assert not monitor.approved(connection,rm.state(connection),project)


def test_real_postgres_publication_and_readonly_reader_use_the_same_numeric_contract(pricing_postgres, monkeypatch):
    from app import maintenance
    from types import SimpleNamespace
    engine=pricing_postgres;factory=sessionmaker(bind=engine,expire_on_commit=False)
    main.Base.metadata.create_all(engine)
    with engine.begin() as connection:
        maintenance.locked_control(connection);rm.install(connection)
    with factory() as session:
        session.add(main.RuntimeSettings(id=1))
        project=main.MigrationProject(name='pg-monitor');session.add(project);session.flush();identity=project.id
        source=main.Source(name='pg-source',s3_bucket='dummy',aws_region='us-east-1',destination_bucket='dummy',migration_project_id=identity)
        session.add(source);session.commit();source_id=source.id
    waves=seed(factory,source_id)
    monkeypatch.setattr(monitor, 'REFERENCE_OBJECT_PAGE', 2)
    with factory() as session:
        expected=jsonable_encoder(main.restore_monitor(session=session,project_id=identity))['items']
    rm.start_bootstrap(engine);settle(engine)
    with engine.begin() as connection:
        statement = """EXPLAIN (COSTS OFF) SELECT id, storage_class, state, size_bytes
            FROM objects WHERE wave_id = %s AND id > %s ORDER BY id LIMIT 2"""
        # Make the index path observable despite the deliberately tiny fixture.
        connection.exec_driver_sql('SET LOCAL enable_seqscan=off')
        plan = '\n'.join(connection.exec_driver_sql(statement, (waves[-1], 1)).scalars())
        assert 'Index Scan using ix_objects_monitor_wave_id' in plan
    with engine.begin() as connection:
        connection.exec_driver_sql('ALTER INDEX ix_objects_monitor_wave_id RENAME TO hidden_monitor_wave_index')
    try:
        with pytest.raises(rm.ProjectionUnavailable, match='create-monitor-wave-index.sh'):
            panels.configure_reader(engine, 'transfer-queue', identity, promote=True)
        with engine.connect() as connection:
            assert not rm.route_enabled(connection, 'transfer-queue', identity)
    finally:
        with engine.begin() as connection:
            connection.exec_driver_sql('ALTER INDEX hidden_monitor_wave_index RENAME TO ix_objects_monitor_wave_id')
    gate=panels.configure_reader(engine,'transfer-queue',identity,promote=True)
    assert gate['matches'] and gate['monitor_waves_checked']==len(waves)
    with engine.connect() as connection:
        transaction=connection.begin();connection.execute(text('SET TRANSACTION READ ONLY'))
        with Session(bind=connection,join_transaction_mode='rollback_only') as session:
            result=jsonable_encoder(main.restore_monitor(session=session,project_id=identity))
            assert result['items']==expected
            assert result['items'][0]['wave_id']==waves[1]
            assert result['read_model']['availability']=='AVAILABLE'
            assert not session.new and not session.dirty
        assert transaction.is_active;transaction.rollback()
    with engine.connect().execution_options(isolation_level='AUTOCOMMIT') as listener:
        listener.exec_driver_sql('LISTEN raijin_console_change')
        driver=listener.connection.driver_connection
        with engine.connect() as connection:
            transaction=connection.begin()
            rm._notify_publication(connection,monitor.SCOPE,waves[-1],result['read_model']['version'])
            transaction.rollback()
        assert list(driver.notifies(timeout=.1))==[]
        with engine.begin() as connection:
            rm._notify_publication(connection,monitor.SCOPE,waves[-1],result['read_model']['version'])
        notifications=[json.loads(item.payload) for item in driver.notifies(timeout=.1)]
        assert len(notifications)==1
        assert notifications[0]['family']=='transfer-queue' and notifications[0]['migration_project_id']==identity
        assert notifications[0]['topics']==['queue']
        waits, reasons = [], []
        with engine.connect() as blocker:
            assert rm._lock(blocker)
            def release(delay):
                waits.append(delay)
                with engine.connect() as probe:
                    assert probe.execute(select(maintenance.operations.c.id)).first() is None
                    assert not rm.route_enabled(probe, 'transfer-queue', 0)
                blocker.rollback()
            with monkeypatch.context() as patch:
                patch.setattr(panels, 'time', SimpleNamespace(monotonic=lambda: sum(waits), sleep=release))
                promotion = panels.configure_reader(engine, 'transfer-queue', 0, promote=True,
                    wait_seconds=2, on_wait=reasons.append)
        assert waits == [0.5] and 'consolidador' in reasons[0]
        assert promotion['matches'] and promotion['promoted'] and promotion['monitor_waves_checked'] == len(waves)
        def publish_global():
            with engine.begin() as connection:
                rm._notify_publication(connection, monitor.SCOPE, waves[-1], result['read_model']['version'])
            return [(message['family'], message['migration_project_id'])
                    for message in (json.loads(item.payload) for item in driver.notifies(timeout=.15))]
        assert sorted(publish_global()) == [('restore-monitor', None), ('transfer-queue', identity)]
        panels.configure_reader(engine, monitor.READER, 0, demote=True)
        assert ('restore-monitor', None) not in publish_global()
        listener.exec_driver_sql('UNLISTEN raijin_console_change')
