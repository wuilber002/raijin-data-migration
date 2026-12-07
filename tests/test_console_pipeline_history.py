"""Run-owned time points and dirty guards in the real admitted Root."""
from datetime import timedelta

import pytest
from sqlalchemy import event,select,delete,update,text
from sqlalchemy.orm import Session
from fastapi import HTTPException
from fastapi.encoders import jsonable_encoder

from app import main,console_read_models as rm,console_read_panels as panels
from app import console_pipeline_history as history
from test_console_pipeline_statistics import seed,fixture,settle,pipeline_postgres,pricing_postgres


def point(engine,identity):
    with engine.connect() as connection:return rm.published_payload(connection,history.SCOPE,identity)


def test_run_point_is_exact_and_keeps_old_and_new_run_dirty_until_wave_commits(fixture):
    engine,factory,_project,source=fixture
    first,second,a,b,objects,at=seed(factory,source);settle(engine)
    value=point(engine,first)
    assert value['waves']==2 and value['completed_waves']==1
    assert rm.facts.timestamp(value['started_at'])==at
    assert rm.facts.timestamp(value['last_transfer_at'])==at+timedelta(days=3)
    assert point(engine,second)['waves']==0
    with factory() as session:
        session.get(main.Wave,a).pipeline_run_id=second
        session.delete(session.get(main.ObjectRecord,objects[2]));session.commit()
    settle(engine)
    assert point(engine,first)['waves']==1 and point(engine,first)['last_transfer_at'] is None
    assert point(engine,second)['waves']==1 and point(engine,second)['completed_waves']==1
    assert rm.facts.timestamp(point(engine,second)['last_transfer_at'])==at+timedelta(days=2)
    with engine.connect() as connection:
        assert not any(row['pending'] for row in connection.execute(select(history.edges)).mappings())
        assert not list(connection.execute(select(rm.cells).where(rm.cells.c.scope_type=='global',
            rm.cells.c.dimension.like('pipeline-dirty:%'))))


def test_promoted_history_preserves_full_rows_without_inventory_aggregates_or_writes(fixture):
    engine,factory,_project,source=fixture
    seed(factory,source);settle(engine)
    with factory() as session:expected=jsonable_encoder(main.source_pipeline_history(source,session))
    result=panels.configure_reader(engine,'pipeline-history',source,promote=True)
    assert result['matches'] and result['runs_checked']==2
    statements=[]
    def observe(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',observe)
    try:
        with factory() as session:
            def no_commit(_session):raise AssertionError('History GET committed')
            event.listen(session,'before_commit',no_commit)
            actual=jsonable_encoder(main.source_pipeline_history(source,session,limit=20))
            compat=jsonable_encoder(main.source_pipeline_history(source,session))
            assert not session.new and not session.dirty
    finally:event.remove(engine,'before_cursor_execute',observe)
    assert actual['items']==compat
    assert panels._canonical(actual['items'])==panels._canonical(expected)
    assert actual['total_runs']==2 and not actual['has_more'] and actual['next_cursor'] is None
    assert actual['read_model']['availability']=='AVAILABLE'
    assert not any(marker in sql for sql in statements for marker in (
        'from objects','join objects','from transfer_queue_items','from console_read_cells',
        'from console_pipeline_wave_edges','count(','sum(','min(','max(','group by',
        'insert into','update ','delete from'))


def test_process_lifecycle_moves_to_worker_and_attention_never_implicitly_releases(fixture):
    from app import real_worker
    engine,factory,_project,source=fixture
    first,second,a,b,_objects,_at=seed(factory,source)
    with factory() as session:
        session.get(main.DynamicPipelineRun,first).status='PLANNED'
        session.get(main.Wave,a).status='TRANSFERRING'
        session.get(main.DynamicPipelineRun,second).status='NEEDS_ATTENTION'
        session.commit()
    with factory() as session:
        main.source_pipeline_history(source,session,limit=20)
        assert session.get(main.DynamicPipelineRun,first).status=='PLANNED'
        assert not session.dirty
        real_worker.refresh_pipeline_lifecycles(session,session.get(main.Source,source))
        assert session.get(main.DynamicPipelineRun,first).status=='IN_PROGRESS'
        assert session.get(main.DynamicPipelineRun,second).status=='NEEDS_ATTENTION'
        assert not list(session.scalars(select(main.Task)))


def test_keyset_pages_preserve_all_runs_and_reject_cross_source_cursor(fixture):
    engine,factory,_project,source=fixture
    with factory() as session:
        for number in range(43):session.add(main.DynamicPipelineRun(source_id=source,planner_version=f'page-{number}'))
        session.commit()
    settle(engine)
    panels.configure_reader(engine,history.FAMILY,source,promote=True)
    after='';found=[]
    for count in (20,20,3):
        with factory() as session:data=main.source_pipeline_history(source,session,after=after,limit=20)
        assert len(data['items'])==count and data['total_runs']==43
        found.extend(item['id'] for item in data['items']);after=data['next_cursor']
    assert len(set(found))==43 and found==sorted(found,reverse=True)
    with factory() as session:
        _rows,cursor=history.metadata_page(session,source,limit=20)
        for invalid in (dict(after=cursor,limit=20),dict(after='broken',limit=20),dict(limit=21)):
            with pytest.raises(HTTPException) as error:history.metadata_page(session,source+1,**invalid)
            assert error.value.status_code==422


@pytest.mark.parametrize('damage',['missing','generation','oversized','source','counter','metadata'])
def test_promoted_missing_or_malformed_point_is_unavailable_without_fallback(fixture,damage):
    import json
    engine,factory,_project,source=fixture
    first,*_=seed(factory,source);settle(engine)
    panels.configure_reader(engine,history.FAMILY,source,promote=True)
    with engine.begin() as connection:
        condition=(rm.snapshots.c.scope_type==history.SCOPE,rm.snapshots.c.scope_id==first)
        if damage=='missing':connection.execute(delete(rm.snapshots).where(*condition))
        elif damage=='generation':connection.execute(update(rm.snapshots).where(*condition).values(generation='f'*32))
        elif damage=='oversized':connection.execute(update(rm.snapshots).where(*condition).values(payload_json=' '*3000))
        else:
            value=json.loads(connection.scalar(select(rm.snapshots.c.payload_json).where(*condition)))
            if damage=='metadata':value['metadata_revision']='invalid'
            else:value['source_id' if damage=='source' else 'completed_waves']=source+1 if damage=='source' else 999
            connection.execute(update(rm.snapshots).where(*condition).values(payload_json=json.dumps(value)))
    with factory() as session:
        with pytest.raises(HTTPException) as error:main.source_pipeline_history(source,session,limit=20)
        assert error.value.status_code==503


def test_comparison_cannot_promote_corrupt_run_counts(fixture):
    import json
    engine,factory,_project,source=fixture
    first,*_=seed(factory,source);settle(engine)
    with engine.begin() as connection:
        condition=(rm.snapshots.c.scope_type==history.SCOPE,rm.snapshots.c.scope_id==first)
        value=json.loads(connection.scalar(select(rm.snapshots.c.payload_json).where(*condition)))
        value['waves']=999
        connection.execute(update(rm.snapshots).where(*condition).values(payload_json=json.dumps(value)))
    with pytest.raises(rm.ProjectionUnavailable):panels.configure_reader(engine,history.FAMILY,source,promote=True)
    with engine.connect() as connection:assert not rm.route_enabled(connection,history.FAMILY,source)


def test_real_postgres_history_read_is_readonly_and_does_not_touch_raw_or_derived_aggregates(pipeline_postgres):
    engine,factory,_project,source=pipeline_postgres
    seed(factory,source);settle(engine)
    assert panels.configure_reader(engine,history.FAMILY,source,promote=True)['matches']
    statements=[]
    def observe(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    with engine.connect() as connection:
        transaction=connection.begin();connection.exec_driver_sql('SET TRANSACTION READ ONLY')
        event.listen(connection,'before_cursor_execute',observe)
        try:
            with Session(bind=connection,join_transaction_mode='rollback_only') as session:
                result=main.source_pipeline_history(source,session,limit=20)
                assert len(result['items'])==2 and result['total_runs']==2
                assert result['read_model']['availability']=='AVAILABLE'
        finally:event.remove(connection,'before_cursor_execute',observe);transaction.rollback()
    assert not any(marker in sql for sql in statements for marker in ('from objects','join objects',
        'from console_read_cells','from console_pipeline_wave_edges','group by','count(','sum(','min(','max(',
        'insert into','update ','delete from'))
    notifications=[]
    def notified(_c,_cursor,sql,parameters,*_args):
        if 'pg_notify' in sql:notifications.append(history.json.loads(parameters['payload']))
    event.listen(engine,'before_cursor_execute',notified)
    try:
        with factory() as session:
            session.get(main.DynamicPipelineRun,result['items'][0]['id']).restore_days=17;session.commit()
        settle(engine)
    finally:event.remove(engine,'before_cursor_execute',notified)
    assert any(item['kind']=='CONSOLE_PROJECTION_PUBLISHED' and item['family']==history.FAMILY
        and item['source_id']==source and item['migration_project_id']==_project and item['topics']==['waves']
        for item in notifications)


def test_failed_wave_publication_keeps_both_run_points_stale_then_recovers_without_duplicate_dirty_receipts(fixture,monkeypatch):
    engine,factory,_project,source=fixture
    first,second,a,*_=seed(factory,source);settle(engine)
    panels.configure_reader(engine,history.FAMILY,source,promote=True)
    finish=history.complete_wave
    def crash(*args,**kwargs):raise RuntimeError('injected wave publication loss')
    monkeypatch.setattr(history,'complete_wave',crash)
    with factory() as session:session.get(main.Wave,a).pipeline_run_id=second;session.commit()
    for _ in range(30):
        rm.consume(engine,batch_size=10)
        with engine.connect() as connection:
            row=connection.execute(select(history.edges).where(history.edges.c.wave_id==a)).mappings().one()
            job=connection.execute(select(rm.facts.panel_jobs.c.error_code).where(
                rm.facts.panel_jobs.c.family=='pipeline-wave',rm.facts.panel_jobs.c.scope_id==a)).first()
            if row['pending'] and row['desired_run_id']==second and job and job[0]=='RuntimeError':break
    else:pytest.fail('Publication fault was not reached')
    with factory() as session:data=main.source_pipeline_history(source,session,limit=20)
    assert data['read_model']['availability']=='STALE'
    values={item['id']:item['waves'] for item in data['items']}
    assert values[first]==2 and values[second]==0  # Complete last-good parents, never half a move.
    monkeypatch.setattr(history,'complete_wave',finish)
    with engine.begin() as connection:
        connection.execute(update(rm.facts.panel_jobs).where(rm.facts.panel_jobs.c.family=='pipeline-wave')
            .values(due_at=rm.now(),attempts=0,error_code=None))
    settle(engine)
    assert point(engine,first)['waves']==point(engine,second)['waves']==1
    with engine.connect() as connection:
        assert not list(connection.execute(select(rm.cells).where(rm.cells.c.dimension.like('pipeline-dirty:%'))))


def test_scoped_rollback_is_explicit_and_an_unpromoted_read_never_enrolls_a_job(fixture):
    engine,factory,_project,source=fixture
    seed(factory,source);settle(engine)
    with engine.connect() as connection:before=list(connection.execute(select(rm.routes)))
    with factory() as session:assert main.source_pipeline_history(source,session,limit=20)['items']
    with engine.connect() as connection:
        assert list(connection.execute(select(rm.routes)))==before
        assert not list(connection.execute(select(rm.facts.panel_jobs)))
    panels.configure_reader(engine,history.FAMILY,source,promote=True)
    panels.configure_reader(engine,history.FAMILY,source,demote=True)
    with factory() as session:assert 'read_model' not in main.source_pipeline_history(source,session,limit=20)


def test_metadata_only_edit_publishes_run_without_changing_numeric_inputs(fixture,monkeypatch):
    engine,factory,_project,source=fixture
    first,*_=seed(factory,source);settle(engine)
    panels.configure_reader(engine,history.FAMILY,source,promote=True)
    before=point(engine,first);publications=[]
    notify=rm._notify_publication
    def record(connection,scope,identity,version):
        publications.append((scope,identity))
        return notify(connection,scope,identity,version)
    monkeypatch.setattr(rm,'_notify_publication',record)
    with factory() as session:
        run=session.get(main.DynamicPipelineRun,first)
        run.restore_days=11;run.status='NEEDS_ATTENTION';session.commit()
    settle(engine)
    after=point(engine,first)
    assert before['metadata_revision']!=after['metadata_revision']
    assert {key:value for key,value in before.items() if key not in ('read_model','metadata_revision')}=={
        key:value for key,value in after.items() if key not in ('read_model','metadata_revision')}
    assert (history.SCOPE,first) in publications
    with factory() as session:
        data=main.source_pipeline_history(source,session,limit=20)
        row=next(item for item in data['items'] if item['id']==first)
        assert row['restore_days']==11 and row['status']=='NEEDS_ATTENTION'
        assert not row['restore_validation_can_release']


def test_lifecycle_skips_scheduled_owner_and_never_completes_empty_attention_run(fixture,monkeypatch):
    from app import real_worker
    engine,factory,_project,source=fixture
    first,second,*_=seed(factory,source)
    with factory() as session:
        session.get(main.DynamicPipelineRun,first).scheduled_restores=True
        empty=session.get(main.DynamicPipelineRun,second)
        empty.status='NEEDS_ATTENTION';empty.generation_completed_at=main.utcnow();session.commit()
    called=[]
    monkeypatch.setattr(real_worker,'refresh_dynamic_pipeline_run',lambda _session,run:called.append(run.id))
    with factory() as session:
        real_worker.refresh_pipeline_lifecycles(session,session.get(main.Source,source))
        assert not called and session.get(main.DynamicPipelineRun,second).status=='NEEDS_ATTENTION'


def test_validation_enrolls_pipeline_runs_missing_from_both_namespaces(fixture):
    from app import console_generation_validation as validation,console_generation_rebuild as rebuild
    engine,factory,_project,source=fixture
    first,second,*_=seed(factory,source);settle(engine)
    job=rebuild.request(engine)
    with engine.begin() as connection:
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type==history.SCOPE))
        validation.prepare(connection,job['execution_id'])
        connection.execute(delete(validation.checks).where(validation.checks.c.execution_id==job['execution_id']))
        connection.execute(update(validation.control).where(validation.control.c.execution_id==job['execution_id'])
            .values(seed_phase='PIPELINE_RUNS',cursor_id=0))
        assert validation.seed(connection,job,1)==1
        assert validation.seed(connection,job,1)==1
        assert validation.seed(connection,job,1)==1
        assert list(connection.execute(select(validation.checks.c.scope_type,validation.checks.c.scope_id)
            .where(validation.checks.c.execution_id==job['execution_id']).order_by(validation.checks.c.scope_id)))==[
                (history.SCOPE,first),(history.SCOPE,second)]
        assert connection.scalar(select(validation.control.c.seed_phase))=='DONE'


def test_upgrade_reseeds_only_known_active_validation_policy_without_raw_reads(fixture):
    from app import console_generation_validation as validation,console_generation_rebuild as rebuild
    engine,_factory,_project,_source=fixture
    job=rebuild.request(engine)
    with engine.begin() as connection:
        validation.prepare(connection,job['execution_id'])
        connection.execute(update(rebuild.jobs).values(state='READY'))
        connection.execute(update(validation.control).values(policy_version=1,state='READY',seed_phase='DONE',ready_at=rm.now()))
        statements=[]
        def observe(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
        event.listen(connection,'before_cursor_execute',observe)
        try:history.prepare_upgrade(connection)
        finally:event.remove(connection,'before_cursor_execute',observe)
        row=connection.execute(select(validation.control)).mappings().one()
        assert (row['policy_version'],row['state'],row['seed_phase'],row['ready_at'])==(validation.POLICY_VERSION,'SEEDING','SNAPSHOTS',None)
        assert connection.scalar(select(rebuild.jobs.c.state))=='VALIDATING'
        assert not any('from '+table in sql for table in ('objects','waves','dynamic_pipeline_runs','transfer_queue_items') for sql in statements)
        for state,version in (('SUCCEEDED',1),('READY',77)):
            connection.execute(update(rebuild.jobs).values(state=state))
            connection.execute(update(validation.control).values(policy_version=version,state='READY',seed_phase='DONE'))
            history.prepare_upgrade(connection)
            assert connection.scalar(select(validation.control.c.policy_version))==version
            assert connection.scalar(select(rebuild.jobs.c.state))==state


def test_postgres_extrema_and_history_cursor_use_index_seeks_with_twenty_thousand_rows(pipeline_postgres):
    engine,factory,_project,source=pipeline_postgres
    first,_second,_a,_b,_objects,at=seed(factory,source);settle(engine)
    with engine.connect() as connection:
        transaction=connection.begin()
        try:
            tenant=rm.state(connection)['tenant_id']
            connection.execute(history.edges.insert(),[dict(tenant_id=tenant,wave_id=100000+number,
                applied_run_id=first,desired_run_id=first,pending=False,completed=False,
                started_at=at+timedelta(seconds=number),last_transfer_at=at+timedelta(seconds=number))
                for number in range(20000)])
            connection.execute(main.Source.__table__.insert(),dict(id=100000,name='other-plan-source',
                s3_bucket='dummy-other',aws_region='us-east-1',destination_bucket='dummy-other'))
            connection.execute(main.DynamicPipelineRun.__table__.insert(),[
                dict(id=100000+number,source_id=source if number%20==0 else 100000,
                    created_at=at+timedelta(seconds=number)) for number in range(20000)])
            connection.execute(text('ANALYZE console_pipeline_wave_edges'))
            connection.execute(text('ANALYZE dynamic_pipeline_runs'))
            def nodes(plan):
                yield plan
                for child in plan.get('Plans',[]):yield from nodes(child)
            def explained(query):
                sql=str(query.compile(dialect=connection.dialect,compile_kwargs={'literal_binds':True}))
                value=connection.scalar(text('EXPLAIN (ANALYZE,FORMAT JSON) '+sql))
                return list(nodes(value[0]['Plan']))
            for name,last in (('started_at',False),('last_transfer_at',True)):
                column=history.edges.c[name]
                plan=explained(select(column).where(history.edges.c.tenant_id==tenant,
                    history.edges.c.applied_run_id==first,column.is_not(None))
                    .order_by(column.desc() if last else column).limit(1))
                assert any(node.get('Index Name')=='ix_pipeline_edges_'+name for node in plan)
                assert not any(node['Node Type'] in ('Seq Scan','Sort','Aggregate') for node in plan)
                assert max(node.get('Actual Rows',0) for node in plan)<=1
            cursor=history.base64.urlsafe_b64encode(history.json.dumps([
                source,(at+timedelta(seconds=10000)).isoformat(),110000]).encode()).decode().rstrip('=')
            for after in ('',cursor):
                plan=explained(history.metadata_query(source,after,20))
                assert any(node.get('Index Name')=='ix_dynamic_pipeline_source_history' for node in plan),[
                    {key:node[key] for key in ('Node Type','Index Name','Index Cond','Filter','Sort Key','Actual Rows',
                        'Rows Removed by Filter') if key in node} for node in plan]
                assert not any(node['Node Type']=='Seq Scan' for node in plan)
                assert max(node.get('Actual Rows',0) for node in plan)<=21
                assert max(node.get('Rows Removed by Filter',0) for node in plan)<=21
        finally:transaction.rollback()


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_schema105_upgrade_is_metadata_only_idempotent_and_does_not_activate_reader(backend,request):
    from app.production_migrations import migrate
    engine,factory,_project,source=request.getfixturevalue(backend)
    with factory() as session:
        empty=main.Source(name='empty-upgrade-history',s3_bucket='dummy-empty',aws_region='us-east-1',destination_bucket='dummy-empty')
        session.add(empty);session.commit();empty_source=empty.id
    seed(factory,source);settle(engine)
    from app.production_migrations import PRODUCTION_SCHEMA_VERSION
    assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    settle(engine)
    with engine.begin() as connection:
        history.metadata.drop_all(connection)
        index=next(index for index in main.DynamicPipelineRun.__table__.indexes if index.name=='ix_dynamic_pipeline_source_history')
        index.drop(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=105'))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type=='ui/'+history.FAMILY))
        owner=rm.state(connection)['tenant_id']
        connection.execute(update(rm.facts.checkpoint).where(rm.facts.checkpoint.c.tenant_id==owner,
            rm.facts.checkpoint.c.entity_type=='dynamic_pipeline_runs').values(cursor_id=777,done=True))
        controls=list(connection.execute(select(rm.control)))
        flags=list(connection.execute(select(rm.routes)))
        prior_receipts=list(connection.execute(text('SELECT version,checksum FROM raijin_schema_revisions ORDER BY version')))
    statements=[]
    def observe(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',observe)
    try:
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
        with engine.connect() as connection:
            row=connection.execute(select(rm.facts.checkpoint.c.cursor_id,rm.facts.checkpoint.c.done).where(
                rm.facts.checkpoint.c.tenant_id==owner,rm.facts.checkpoint.c.entity_type=='dynamic_pipeline_runs')).one()
            assert tuple(row)==(0,False)
            assert tuple(connection.execute(select(rm.facts.panel_bootstrap.c.source_cursor,
                rm.facts.panel_bootstrap.c.sources_done).where(rm.facts.panel_bootstrap.c.tenant_id==owner)).one())==(0,False)
        with engine.begin() as connection:
            connection.execute(update(rm.facts.checkpoint).where(rm.facts.checkpoint.c.tenant_id==owner,
                rm.facts.checkpoint.c.entity_type=='dynamic_pipeline_runs').values(cursor_id=12,done=False))
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',observe)
    with engine.connect() as connection:
        assert list(connection.execute(select(rm.control)))==controls
        assert list(connection.execute(select(rm.routes)))==flags
        assert list(connection.execute(text('SELECT version,checksum FROM raijin_schema_revisions WHERE version<105 ORDER BY version')))==prior_receipts
        assert connection.execute(select(history.edges)).first() is None
        assert connection.scalar(select(rm.facts.checkpoint.c.cursor_id).where(rm.facts.checkpoint.c.tenant_id==owner,
            rm.facts.checkpoint.c.entity_type=='dynamic_pipeline_runs'))==12
    assert not any(marker in sql for sql in statements for marker in (
        'from objects','join objects','update objects','from waves','join waves','from transfer_queue_items'))
    settle(engine)
    assert panels.configure_reader(engine,history.FAMILY,empty_source,promote=True)['matches']
    with factory() as session:
        result=main.source_pipeline_history(empty_source,session,limit=20)
        assert result['items']==[] and result['total_runs']==0 and result['read_model']['availability']=='AVAILABLE'


def test_continuous_multi_wave_input_advances_parent_without_claiming_freshness(fixture):
    engine,factory,_project,source=fixture
    first,_second,a,b,objects,at=seed(factory,source)
    with factory() as session:
        other=main.ObjectRecord(source_id=source,wave_id=b,object_key='continuous-b',size_bytes=1,
            state='TRANSFERRED',transferred_at=at)
        session.add(other);session.commit();other_id=other.id
    settle(engine);panels.configure_reader(engine,history.FAMILY,source,promote=True)
    before=rm.facts.timestamp(point(engine,first)['last_transfer_at'])
    observed=[]
    for index in range(60):
        with factory() as session:
            session.get(main.ObjectRecord,objects[1]).transferred_at=at+timedelta(days=10,seconds=2*index)
            session.get(main.ObjectRecord,other_id).transferred_at=at+timedelta(days=10,seconds=2*index+1)
            session.commit()
        result=rm.consume(engine,batch_size=10)
        assert result['processed']+result.get('inventory_processed',0)<=10
        published=point(engine,first)
        if rm.facts.timestamp(published['last_transfer_at'])>before:
            with factory() as session:data=main.source_pipeline_history(source,session,limit=20)
            assert data['read_model']['availability']=='STALE'
            observed.append(published['last_transfer_at'])
            if len(set(observed))>=2:break
    assert len(set(observed))>=2,'Busy sibling waves starved the run publication'
    settle(engine)
    assert panels.configure_reader(engine,history.FAMILY,source)['matches']
