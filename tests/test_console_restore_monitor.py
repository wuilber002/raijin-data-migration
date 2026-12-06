"""Real producer + light paged reader, including completed/reopened waves."""
import json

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
        for state,size in (('RESTORED',2**40),('TRANSFERRED',722),('VERIFIED',723),('FAILED',724),('DISCOVERED',725)):
            session.add(main.ObjectRecord(source_id=source,wave_id=waves[-1],object_key='monitor-'+state,
                state=state,size_bytes=size,is_current_revision=state!='FAILED'))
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
        ids=[];after=0
        while True:
            with factory() as session:
                result=jsonable_encoder(main.restore_monitor(session=session,project_id=project if scoped else None,
                    after_id=after,limit=2))
            assert result['read_model']['availability']=='AVAILABLE',result['read_model']
            ids.extend(row['wave_id'] for row in result['items'])
            for row in result['items']:
                original=next(item for item in expected['items'] if item['wave_id']==row['wave_id'])
                assert row==original
            if result['next_after_id'] is None:break
            after=result['next_after_id']
    finally:event.remove(engine,'before_cursor_execute',observe)
    assert ids==list(reversed(waves))
    assert not any(token in sql for sql in statements for token in ('from objects','join objects',
        'from transfer_queue_items','from console_read_cells','from console_read_contributions','count(','sum('))
    assert not any(sql.startswith(('insert ','update ','delete ','create ','alter ')) for sql in statements)


@pytest.mark.parametrize('damage',['missing','future-contract','wrong-generation','wrong-owner','oversized','negative','bool','invalid-json','missing-proof','future-proof'])
def test_bad_numeric_point_never_falls_back_or_fabricates_zero(fixture,damage):
    engine,factory,project,source=fixture
    wave=seed(factory,source)[-1];settle(engine);promote(engine,project)
    with engine.begin() as connection:
        predicate=(rm.snapshots.c.scope_type==monitor.SCOPE,rm.snapshots.c.scope_id==wave)
        value=json.loads(connection.scalar(select(rm.snapshots.c.payload_json).where(*predicate)))
        if damage in {'missing-proof','future-proof'}:
            control=rm.state(connection)
            key=(rm.routes.c.route==monitor.proof_route(control),rm.routes.c.scope_id==project)
            if damage=='missing-proof':connection.execute(delete(rm.routes).where(*key))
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
        assert response['items'][0]['failed_bytes']==724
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


def test_queue_gate_compares_every_historical_page_and_cannot_promote_a_matching_prefix(fixture):
    engine,factory,project,source=fixture
    with factory() as session:
        waves=[main.Wave(source_id=source,name='historical-'+str(index),status='COMPLETED',
            max_bytes=1000,restore_days=3,restore_tier='BULK') for index in range(29)]
        session.add_all(waves);session.flush();ids=[wave.id for wave in waves]
        session.get(main.Wave,ids[-1]).restore_monitor_dismissed_at=rm.now()
        session.commit()
    settle(engine)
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


def test_real_postgres_publication_and_readonly_reader_use_the_same_numeric_contract(pricing_postgres):
    from app import maintenance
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
    with factory() as session:
        expected=jsonable_encoder(main.restore_monitor(session=session,project_id=identity))['items']
    rm.start_bootstrap(engine);settle(engine)
    gate=panels.configure_reader(engine,'transfer-queue',identity,promote=True)
    assert gate['matches'] and gate['monitor_waves_checked']==len(waves)
    with engine.connect() as connection:
        transaction=connection.begin();connection.execute(text('SET TRANSACTION READ ONLY'))
        with Session(bind=connection,join_transaction_mode='rollback_only') as session:
            result=jsonable_encoder(main.restore_monitor(session=session,project_id=identity))
            assert result['items']==expected
            assert result['items'][0]['wave_id']==waves[-1]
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
        listener.exec_driver_sql('UNLISTEN raijin_console_change')
