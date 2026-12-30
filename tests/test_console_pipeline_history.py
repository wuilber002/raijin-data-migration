"""Run-owned time points and dirty guards in the real admitted Root."""
from datetime import timedelta

import pytest
from sqlalchemy import event,select,delete,insert,update,text
from sqlalchemy.orm import Session
from fastapi import HTTPException
from fastapi.encoders import jsonable_encoder

from app import main,console_read_models as rm,console_read_panels as panels
from app import console_pipeline_history as history
from test_console_pipeline_statistics import seed,fixture,settle,pipeline_postgres,pricing_postgres


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_launch_probe_is_run_scoped_read_only_and_bounded(request, backend, monkeypatch):
    from app import console_batch_indexes
    engine,factory,_project,source=request.getfixturevalue(backend)
    first,second,*_=seed(factory,source)
    sql=[]
    def capture(_conn,_cur,statement,*_args):
        sql.append(' '.join(statement.lower().split()))
    with factory() as session:
        if backend=='pipeline_postgres':
            session.execute(text('SET TRANSACTION READ ONLY'))
        event.listen(session.connection(),'before_cursor_execute',capture)
        assert main.pipeline_launch_status(source,first,session)==dict(
            source_id=source,run_id=first,status='IN_PROGRESS',wave_created=True)
        assert main.pipeline_launch_status(source,second,session)['wave_created'] is False
        with pytest.raises(HTTPException) as missing:
            main.pipeline_launch_status(source+1,first,session)
        assert missing.value.status_code==404
        probes=[q for q in sql if 'from waves' in q]
        assert len(probes)==3 and all('limit' in q and 'waves.pipeline_run_id =' in q for q in probes)
        assert not any('from objects' in q or 'join objects' in q for q in sql)
        monkeypatch.setattr(console_batch_indexes,'matching',lambda *_:None)
        sql.clear()
        assert main.pipeline_launch_status(source,first,session)['wave_created'] is None
        assert not any('from waves' in q for q in sql)


def point(engine,identity):
    with engine.connect() as connection:return rm.published_payload(connection,history.SCOPE,identity)


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_idle_recovery_rebuilds_missing_promoted_run_point(request,backend):
    engine,factory,_project,source=request.getfixturevalue(backend)
    first,second,*_=seed(factory,source);settle(engine)
    with engine.begin() as connection:
        current=rm.state(connection);tenant=current['tenant_id']
        connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(current),route=history.FAMILY,
            scope_id=source,enabled=True,verified_version=current['version'],verified_at=rm.now()))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id==tenant,
            rm.snapshots.c.scope_type==history.SCOPE,rm.snapshots.c.scope_id==first))
        connection.execute(delete(rm.facts.panel_jobs).where(rm.facts.panel_jobs.c.tenant_id==tenant,
            rm.facts.panel_jobs.c.family==history.RUN_FAMILY,rm.facts.panel_jobs.c.scope_id==first))
    with factory() as session:
        if backend=='pipeline_postgres':session.execute(text('SET TRANSACTION READ ONLY'))
        response=main.source_pipeline_history(source,session,limit=20,operational=True)
        assert response['partial'] and response['partial_reason']=='PREPARING'
        assert not session.new and not session.dirty
    statements=[]
    def observe(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',observe)
    try:
        with panels._repair_lock:
            panels._repair_deadlines.pop(engine,None)
            panels._repair_cursors.pop(engine,None)
            panels._global_repair_cursors.pop(engine,None)
        with engine.begin() as connection:
            current=rm.state(connection)
            assert panels._idle_repair(connection,current,current['version']+1)==1
            job=connection.execute(select(rm.facts.panel_jobs).where(rm.facts.panel_jobs.c.tenant_id==tenant,
                rm.facts.panel_jobs.c.family==history.RUN_FAMILY,rm.facts.panel_jobs.c.scope_id==first)).mappings().one()
            assert job['attempts']==0 and job['error_code'] is None
    finally:event.remove(engine,'before_cursor_execute',observe)
    assert not any(marker in sql for sql in statements for marker in ('from objects','join objects','from waves','join waves'))
    if backend=='pipeline_postgres':engine.dispose()
    settle(engine)
    assert point(engine,first)['waves']==2 and point(engine,second)['waves']==0
    with factory() as session:
        result=main.source_pipeline_history(source,session,limit=20,operational=True)
        assert not result.get('partial',False) and len(result['items'])==2


def test_idle_point_repair_respects_opt_out_and_does_not_reset_failed_jobs(fixture):
    engine,factory,_project,source=fixture
    first,second,*_=seed(factory,source);settle(engine)
    with engine.begin() as connection:
        current=rm.state(connection);tenant=current['tenant_id'];owner=rm.route_owner(current)
        for scope,enabled in ((0,True),(source,False)):
            connection.execute(rm.routes.insert().values(tenant_id=owner,route=history.FAMILY,scope_id=scope,
                enabled=enabled,verified_version=current['version'],verified_at=rm.now()))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id==tenant,
            rm.snapshots.c.scope_type==history.SCOPE,rm.snapshots.c.scope_id.in_([first,second])))
        assert panels.enqueue_missing_pipeline_point(connection,current,current['version']+1)==0
        assert connection.execute(select(rm.facts.panel_jobs.c.scope_id).where(rm.facts.panel_jobs.c.tenant_id==tenant,
            rm.facts.panel_jobs.c.family==history.RUN_FAMILY,rm.facts.panel_jobs.c.scope_id.in_([first,second]))).first() is None
        connection.execute(update(rm.routes).where(rm.routes.c.tenant_id==owner,rm.routes.c.route==history.FAMILY,
            rm.routes.c.scope_id==source).values(enabled=True))
        rm._upsert(connection,rm.facts.panel_jobs,dict(tenant_id=tenant,family=history.RUN_FAMILY,scope_id=first,
            queued_at=rm.now(),due_at=rm.now(),attempts=3,error_code='TEST_ERROR',requested_version=current['version']),
            ('tenant_id','family','scope_id'),('attempts','error_code','requested_version'))
        assert panels.enqueue_missing_pipeline_point(connection,current,current['version']+1)==1
        failed=connection.execute(select(rm.facts.panel_jobs).where(rm.facts.panel_jobs.c.tenant_id==tenant,
            rm.facts.panel_jobs.c.family==history.RUN_FAMILY,rm.facts.panel_jobs.c.scope_id==first)).mappings().one()
        assert failed['attempts']==3 and failed['error_code']=='TEST_ERROR'
        assert connection.scalar(select(rm.facts.panel_jobs.c.scope_id).where(rm.facts.panel_jobs.c.tenant_id==tenant,
            rm.facts.panel_jobs.c.family==history.RUN_FAMILY,rm.facts.panel_jobs.c.scope_id==second))==second


def test_idle_point_repair_pages_past_unapproved_sources_without_per_run_queries(fixture,monkeypatch):
    engine,factory,project,source=fixture
    with factory() as session:
        eligible=main.Source(name='history-approved',s3_bucket='test-approved',aws_region='us-east-1',
            destination_bucket='test-approved',migration_project_id=project,status='DISCOVERED')
        session.add(eligible);session.flush()
        session.add_all([main.DynamicPipelineRun(source_id=source,status='PLANNED') for _ in range(64)])
        target=main.DynamicPipelineRun(source_id=eligible.id,status='PLANNED');session.add(target);session.flush()
        eligible_id,target_id=eligible.id,target.id;session.commit()
    monkeypatch.setattr(panels,'_repair_source_ready',lambda *_args:True)  # Isolate bounded route selection.
    with engine.begin() as connection:
        current=rm.state(connection)
        connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(current),route=history.FAMILY,
            scope_id=eligible_id,enabled=True,verified_version=current['version'],verified_at=rm.now()))
    statements=[]
    def observe(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',observe)
    try:
        with panels._repair_lock:panels._global_repair_cursors.pop(engine,None)
        with engine.begin() as connection:
            current=rm.state(connection)
            assert panels.enqueue_missing_pipeline_point(connection,current,current['version']+1)==0
            assert panels.enqueue_missing_pipeline_point(connection,current,current['version']+1)==0
            assert panels.enqueue_missing_pipeline_point(connection,current,current['version']+1)==1
            assert connection.scalar(select(rm.facts.panel_jobs.c.scope_id).where(
                rm.facts.panel_jobs.c.tenant_id==current['tenant_id'],rm.facts.panel_jobs.c.family==history.RUN_FAMILY,
                rm.facts.panel_jobs.c.scope_id==target_id))==target_id
    finally:event.remove(engine,'before_cursor_execute',observe)
    candidate_queries=[sql for sql in statements if 'from (select dynamic_pipeline_runs.id' in sql]
    assert len(candidate_queries)==3 and all('limit' in sql for sql in candidate_queries)
    # One route-presence and one global-route lookup per page, not one per run.
    route_only=[sql for sql in statements if 'from console_read_routes' in sql and 'dynamic_pipeline_runs' not in sql]
    assert len(route_only)<=6


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_idle_point_repair_rollback_eventually_revisits_skipped_run(request,backend):
    engine,factory,_project,source=request.getfixturevalue(backend)
    first,second,*_=seed(factory,source);settle(engine)
    with engine.begin() as connection:
        current=rm.state(connection);tenant=current['tenant_id']
        connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(current),route=history.FAMILY,
            scope_id=source,enabled=True,verified_version=current['version'],verified_at=rm.now()))
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.tenant_id==tenant,
            rm.snapshots.c.scope_type==history.SCOPE,rm.snapshots.c.scope_id.in_([first,second])))
    with panels._repair_lock:panels._global_repair_cursors.pop(engine,None)
    with engine.connect() as connection:
        transaction=connection.begin();current=rm.state(connection)
        assert panels.enqueue_missing_pipeline_point(connection,current,current['version']+1)==1
        assert connection.scalar(select(rm.facts.panel_jobs.c.scope_id).where(rm.facts.panel_jobs.c.tenant_id==tenant,
            rm.facts.panel_jobs.c.family==history.RUN_FAMILY,rm.facts.panel_jobs.c.scope_id==first))==first
        transaction.rollback()
    with engine.begin() as connection:
        current=rm.state(connection)
        assert connection.scalar(select(rm.facts.panel_jobs.c.scope_id).where(rm.facts.panel_jobs.c.tenant_id==tenant,
            rm.facts.panel_jobs.c.family==history.RUN_FAMILY,rm.facts.panel_jobs.c.scope_id==first)) is None
        assert panels.enqueue_missing_pipeline_point(connection,current,current['version']+1)==1
        assert connection.scalar(select(rm.facts.panel_jobs.c.scope_id).where(rm.facts.panel_jobs.c.tenant_id==tenant,
            rm.facts.panel_jobs.c.family==history.RUN_FAMILY,rm.facts.panel_jobs.c.scope_id==first))==first
        assert panels.enqueue_missing_pipeline_point(connection,current,current['version']+1)==1
        assert set(connection.scalars(select(rm.facts.panel_jobs.c.scope_id).where(rm.facts.panel_jobs.c.tenant_id==tenant,
            rm.facts.panel_jobs.c.family==history.RUN_FAMILY,rm.facts.panel_jobs.c.scope_id.in_([first,second]))))=={first,second}


def test_idle_point_repair_skips_pending_source_without_starving_others(fixture,monkeypatch):
    engine,factory,project,source=fixture
    with factory() as session:
        other=main.Source(name='ready-source',s3_bucket='ready-source',aws_region='us-east-1',
            destination_bucket='ready-source',migration_project_id=project,status='DISCOVERED')
        session.add(other);session.flush()
        session.add(main.DynamicPipelineRun(source_id=source,status='PLANNED'))
        target=main.DynamicPipelineRun(source_id=other.id,status='PLANNED');session.add(target);session.flush()
        target_id=target.id;session.commit()
    monkeypatch.setattr(panels,'_repair_source_ready',lambda _c,_control,identity:identity!=source)
    with panels._repair_lock:panels._global_repair_cursors.pop(engine,None)
    with engine.begin() as connection:
        current=rm.state(connection);tenant=current['tenant_id']
        connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(current),route=history.FAMILY,
            scope_id=0,enabled=True,verified_version=current['version'],verified_at=rm.now()))
        assert panels.enqueue_missing_pipeline_point(connection,current,current['version']+1)==0
        assert panels.enqueue_missing_pipeline_point(connection,current,current['version']+1)==1
        assert connection.scalar(select(rm.facts.panel_jobs.c.scope_id).where(rm.facts.panel_jobs.c.tenant_id==tenant,
            rm.facts.panel_jobs.c.family==history.RUN_FAMILY,rm.facts.panel_jobs.c.scope_id==target_id))==target_id


def test_postgres_idle_point_candidate_page_uses_bounded_primary_key_scan(pipeline_postgres):
    engine,_factory,_project,source=pipeline_postgres
    with engine.begin() as connection:
        current=rm.state(connection)
        connection.execute(rm.routes.insert().values(tenant_id=rm.route_owner(current),route=history.FAMILY,
            scope_id=source,enabled=True,verified_version=current['version'],verified_at=rm.now()))
        # Synthetic load only: avoid creating 10,000 background capture jobs;
        # production triggers and data are never changed by this test.
        connection.execute(text("SET LOCAL session_replication_role='replica'"))
        connection.execute(insert(main.DynamicPipelineRun),[{'source_id':source} for _ in range(10000)])
        connection.execute(text("SET LOCAL session_replication_role='origin'"))
        connection.execute(text('ANALYZE dynamic_pipeline_runs'))
    captured=[]
    def observe(_c,_cursor,sql,params,*_args):
        normalized=' '.join(sql.lower().split())
        if 'from (select dynamic_pipeline_runs.id' in normalized and 'limit' in normalized:
            captured.append((sql,params))
    event.listen(engine,'before_cursor_execute',observe)
    try:
        with engine.begin() as connection:
            current=rm.state(connection)
            assert panels.enqueue_missing_pipeline_point(connection,current,current['version']+1)==1
    finally:event.remove(engine,'before_cursor_execute',observe)
    assert len(captured)==1
    sql,params=captured[0]
    with engine.connect() as connection:
        plan=connection.exec_driver_sql('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+sql,params).scalar_one()[0]['Plan']
    def nodes(node):
        yield node
        for child in node.get('Plans',[]):yield from nodes(child)
    all_nodes=list(nodes(plan))
    assert any(node['Node Type']=='Limit' and node['Actual Rows']<=32 for node in all_nodes)
    scans=[node for node in all_nodes if node.get('Relation Name')=='dynamic_pipeline_runs']
    assert scans and all(node['Node Type'] in ('Index Scan','Index Only Scan') and node['Actual Rows']<=32 for node in scans)
    assert not any(node.get('Relation Name') in ('objects','waves') for node in all_nodes)


@pytest.mark.parametrize('backend', ['sqlite', 'postgres'])
def test_operational_history_without_promoted_projection_is_partial_and_never_aggregates_objects(request,backend):
    engine,factory,_project,source=request.getfixturevalue('fixture' if backend=='sqlite' else 'pipeline_postgres')
    first,second,*_=seed(factory,source)
    statements=[]
    def observe(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',observe)
    try:
        with factory() as session:
            result=main.source_pipeline_history(source,session,limit=20,operational=True)
            implicit_limit=main.source_pipeline_history(source,session,operational=True)
            assert not session.new and not session.dirty
    finally:
        event.remove(engine,'before_cursor_execute',observe)
    assert result['partial'] is True
    assert implicit_limit['partial'] is True and implicit_limit['page_size']==20
    assert {row['id'] for row in result['items']} == {first,second}
    by_id={row['id']:row for row in result['items']}
    assert (by_id[first]['waves'],by_id[first]['completed_waves'])==(2,1)
    assert (by_id[second]['waves'],by_id[second]['completed_waves'])==(0,0)
    assert result['partial_counts']=='CURRENT'
    assert all(row['started_at'] is None and row['last_transfer_at'] is None for row in result['items'])
    # PostgreSQL's index-inspection catalog query may itself contain GROUP BY;
    # forbid aggregation over application data, not metadata introspection.
    data_sql=[sql for sql in statements if 'pg_catalog.' not in sql]
    forbidden=('from objects','join objects','count(','sum(','group by','insert into','update ','delete from')
    assert not [sql for sql in data_sql if any(marker in sql for marker in forbidden)]
    assert any('waves.pipeline_run_id' in sql and 'limit' in sql for sql in statements)


def test_operational_history_declines_counts_when_wave_cap_is_exceeded(fixture):
    engine,factory,_project,source=fixture
    first,second,*_=seed(factory,source)
    with factory() as session:
        session.add_all([main.Wave(source_id=source,pipeline_run_id=first,name=f'bounded-{index}',
            status='PLANNED',max_bytes=1,restore_days=3,restore_tier='BULK') for index in range(998)])
        session.commit()
    with factory() as session:
        result=main.source_pipeline_history(source,session,limit=20,operational=True)
        assert result['partial_counts']=='CURRENT'
        assert next(row for row in result['items'] if row['id']==first)['waves']==1000
        session.add(main.Wave(source_id=source,pipeline_run_id=first,name='bounded-extra',
            status='PLANNED',max_bytes=1,restore_days=3,restore_tier='BULK'))
        session.commit()
    with factory() as session:
        result=main.source_pipeline_history(source,session,limit=20,operational=True)
    assert result['partial_counts']=='UNAVAILABLE'
    assert all(row['waves'] is None and row['completed_waves'] is None for row in result['items'])


def test_operational_history_without_complete_run_index_does_not_scan_waves(fixture,monkeypatch):
    from app import console_batch_indexes
    engine,factory,_project,source=fixture
    first,second,*_=seed(factory,source)
    original=console_batch_indexes.matching
    monkeypatch.setattr(console_batch_indexes,'matching',lambda connection,table,prefix:
        None if table=='waves' and prefix==('pipeline_run_id',) else original(connection,table,prefix))
    statements=[]
    def observe(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',observe)
    try:
        with factory() as session:
            result=main.source_pipeline_history(source,session,limit=20,operational=True)
    finally:event.remove(engine,'before_cursor_execute',observe)
    assert {row['id'] for row in result['items']}=={first,second}
    assert result['partial_counts']=='UNAVAILABLE'
    assert all(row['waves'] is None and row['completed_waves'] is None for row in result['items'])
    assert not any('from waves' in sql or 'join waves' in sql for sql in statements)


def test_run_index_probe_is_one_read_and_rechecks_catalog(pricing_postgres):
    from app import console_batch_indexes as indexes
    engine=pricing_postgres
    with engine.begin() as connection:
        connection.execute(text('CREATE TABLE waves (id bigint, pipeline_run_id bigint)'))
        connection.execute(text('CREATE INDEX covering ON waves(id) INCLUDE (pipeline_run_id)'))
        connection.execute(text('CREATE INDEX partial_run ON waves(pipeline_run_id) WHERE id>0'))
        connection.execute(text('CREATE INDEX expression_run ON waves((pipeline_run_id+1))'))
        connection.execute(text('CREATE INDEX hashed_run ON waves USING hash(pipeline_run_id)'))
    def probe(expected):
        with engine.begin() as connection:
            connection.execute(text('SET TRANSACTION READ ONLY'))
            statements=[]
            event.listen(connection,'before_cursor_execute',lambda _c,_cur,sql,*_:statements.append(sql))
            assert indexes.matching(connection,'waves',('pipeline_run_id',))==expected
            assert len(statements)==1 and statements[0].strip().lower().startswith('select')
    probe(None)
    with engine.begin() as connection:
        connection.execute(text('CREATE INDEX full_run ON waves(pipeline_run_id DESC,id)'))
    probe('full_run')
    with engine.begin() as connection:
        connection.execute(text('DROP INDEX full_run'))
    probe(None)


def test_postgres_operational_history_uses_run_index_and_restores_planner(pipeline_postgres):
    engine,factory,_project,source=pipeline_postgres
    first,second,*_=seed(factory,source)
    with engine.begin() as connection:
        # Only the local test's unrelated rows bypass capture to keep this a
        # query-plan test instead of generating thousands of Root jobs.
        connection.execute(text("SET LOCAL session_replication_role='replica'"))
        connection.execute(insert(main.Wave),[{'source_id':source,'pipeline_run_id':second,
            'name':f'synthetic-{i}','status':'PLANNED','max_bytes':1,'restore_days':3,'restore_tier':'BULK'} for i in range(5000)])
        connection.execute(text("SET LOCAL session_replication_role='origin'"))
        connection.execute(text('ANALYZE waves'))
    plans=[]
    def explain(_connection,cursor,sql,params,_context,_many):
        normalized=' '.join(sql.lower().split())
        if normalized.startswith('select waves.pipeline_run_id') and ' limit ' in normalized:
            cursor.execute('EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) '+sql,params)
            plans.append(cursor.fetchone()[0][0]['Plan'])
    event.listen(engine,'before_cursor_execute',explain)
    try:
        with factory() as session:
            before=session.execute(text("SELECT current_setting('enable_seqscan'),current_setting('enable_bitmapscan')")).one()
            result=main.source_pipeline_history(source,session,limit=20,operational=True)
            after=session.execute(text("SELECT current_setting('enable_seqscan'),current_setting('enable_bitmapscan')")).one()
    finally:event.remove(engine,'before_cursor_execute',explain)
    assert before==after and result['partial_counts']=='UNAVAILABLE'
    assert len(plans)==1
    def nodes(node):
        yield node
        for child in node.get('Plans',[]):yield from nodes(child)
    scans=[node for node in nodes(plans[0]) if node.get('Relation Name')=='waves']
    assert scans and all(node['Node Type'] in ('Index Scan','Index Only Scan') and node['Actual Rows']<=1001 for node in scans)


def test_postgres_history_refuses_partial_run_index(pipeline_postgres):
    from app import console_batch_indexes
    engine,factory,_project,source=pipeline_postgres
    first,second,*_=seed(factory,source)
    with engine.begin() as connection:
        assert console_batch_indexes.matching(connection,'waves',('pipeline_run_id',))=='ix_waves_pipeline_run_id'
        # The fixture creates an isolated throwaway schema, never production.
        connection.execute(text('DROP INDEX ix_waves_pipeline_run_id'))
        connection.execute(text("CREATE INDEX history_test_partial_run ON waves (pipeline_run_id) WHERE status='PLANNED'"))
        assert console_batch_indexes.matching(connection,'waves',('pipeline_run_id',)) is None
    statements=[]
    def observe(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',observe)
    try:
        with factory() as session:
            result=main.source_pipeline_history(source,session,limit=20,operational=True)
    finally:event.remove(engine,'before_cursor_execute',observe)
    assert {row['id'] for row in result['items']}=={first,second}
    assert result['partial_counts']=='UNAVAILABLE'
    assert all(row['waves'] is None and row['completed_waves'] is None for row in result['items'])
    assert not any('from waves' in sql or 'join waves' in sql for sql in statements)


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


@pytest.mark.parametrize('backend', ['fixture', 'pipeline_postgres'])
def test_validation_actions_share_one_page_query_and_require_ownership(request, backend):
    engine, factory, _project, source = request.getfixturevalue(backend)
    with factory() as session:
        runs = [main.DynamicPipelineRun(source_id=source, status='IN_PROGRESS') for _ in range(20)]
        session.add_all(runs)
        session.flush()
        waves = [main.Wave(source_id=source, pipeline_run_id=run.id, name=f'validation-{i}',
                           max_bytes=1, restore_days=3, restore_tier='BULK',
                           status='RESTORED', batch_job_id=f'accepted-{i}') for i, run in enumerate(runs)]
        session.add_all(waves)
        session.flush()
        for run, wave in zip(runs, waves):
            run.restore_validation_wave_id = wave.id
        runs[0].restore_validation_wave_id = waves[1].id
        runs[2].status = 'NEEDS_ATTENTION'
        waves[3].batch_job_id = ''
        waves[4].status = 'RESTORING'
        session.commit()
        expected = {run.id for i, run in enumerate(runs) if i not in (0, 2, 3, 4)}
    statements = []
    def capture(_conn, _cursor, sql, *_args):
        statements.append(' '.join(sql.lower().split()))
    with factory() as session:
        page, _ = history.metadata_page(session, source, limit=20)
        event.listen(session.connection(), 'before_cursor_execute', capture)
        rows = main.pipeline_history_rows(session, page, {}, unknown_counts=True)
    assert {row['id'] for row in rows if row['restore_validation_can_release']} == expected
    assert len([sql for sql in statements if 'from waves' in sql]) == 1
    assert not any('from objects' in sql for sql in statements)


def test_managed_history_waits_only_for_confirmed_publication_race(pipeline_postgres, monkeypatch):
    engine, factory, _project, source = pipeline_postgres
    first, *_ = seed(factory, source)
    settle(engine)
    panels.configure_reader(engine, history.FAMILY, source, promote=True)
    monkeypatch.setattr(main.console_read_admission, 'try_admit',
                        lambda *_: pytest.fail('History race started a fallback'))

    def read(session, managed=True):
        return main.source_pipeline_history(source, session, limit=20, operational=True, managed_read=managed)

    for scope, identity, managed in [('ui/pipeline-history', source, True),
                                     (history.SCOPE, first, True), (history.SCOPE, first, False)]:
        fired = []
        def publish(_conn, _cursor, sql, params, *_args):
            if fired or 'FROM console_read_snapshots' not in sql or scope not in params.values():
                return
            fired.append(True)
            with engine.begin() as writer:
                current = rm.state(writer)
                version = current['version'] + 1
                writer.execute(update(rm.control).where(rm.control.c.id == 1).values(version=version))
                writer.execute(update(rm.snapshots).where(
                    rm.snapshots.c.tenant_id == current['tenant_id'], rm.snapshots.c.scope_type == scope,
                    rm.snapshots.c.scope_id == identity).values(version=version))

        with factory() as session:
            connection = session.connection()
            connection.execute(text('SET TRANSACTION READ ONLY'))
            event.listen(connection, 'before_cursor_execute', publish)
            try:
                if managed:
                    waiting = read(session)
                    assert waiting.status_code == 202 and waiting.headers['Cache-Control'] == 'no-store'
                else:
                    with pytest.raises(HTTPException) as error:
                        read(session, False)
                    assert error.value.status_code == 503
                assert fired
            finally:
                event.remove(connection, 'before_cursor_execute', publish)
            assert len(read(session)['items']) == 2

    with engine.begin() as writer:
        writer.execute(update(rm.snapshots).where(rm.snapshots.c.scope_type == history.SCOPE,
            rm.snapshots.c.scope_id == first).values(version=rm.state(writer)['version'] + 1))
    with factory() as session, pytest.raises(HTTPException) as error:
        read(session)
    assert error.value.status_code == 503
    assert error.value.headers['X-Raijin-Error-Code'] == 'PROJECTION_PREPARATION_UNAVAILABLE'
    assert 'Retry-After' not in error.value.headers

    # A route rollback after the outer probe is a race, not a corrupt header.
    original = panels.read
    def demote(*args, **kwargs):
        with engine.begin() as writer:
            writer.execute(update(rm.routes).where(
                rm.routes.c.tenant_id == rm.route_owner(rm.state(writer)),
                rm.routes.c.route == history.FAMILY, rm.routes.c.scope_id == source
            ).values(enabled=False))
        return original(*args, **kwargs)
    monkeypatch.setattr(panels, 'read', demote)
    with factory() as session:
        session.execute(text('SET TRANSACTION READ ONLY'))
        waiting = read(session)
        assert waiting.status_code == 202 and waiting.headers['Cache-Control'] == 'no-store'
        assert history.read(session, source, limit=20) is None


def test_history_rollback_after_header_revokes_the_page(pipeline_postgres, monkeypatch):
    engine, factory, _, source = pipeline_postgres
    seed(factory, source)
    settle(engine)
    panels.configure_reader(engine, history.FAMILY, source, promote=True)
    with engine.begin() as writer:
        owner = rm.route_owner(rm.state(writer))
        writer.execute(rm.routes.insert().values(tenant_id=owner, route=history.FAMILY,
            scope_id=0, enabled=True, verified_version=1, verified_at=rm.now()))

    original = main.pipeline_history_rows
    def demote(*args, **kwargs):
        rows = original(*args, **kwargs)
        with engine.begin() as writer:
            writer.execute(update(rm.routes).where(
                rm.routes.c.tenant_id == owner, rm.routes.c.route == history.FAMILY,
                rm.routes.c.scope_id == source).values(enabled=False))
        return rows
    monkeypatch.setattr(main, 'pipeline_history_rows', demote)
    monkeypatch.setattr(main.console_read_admission, 'try_admit',
                        lambda *_: pytest.fail('Rollback started a fallback'))
    with factory() as session:
        session.execute(text('SET TRANSACTION READ ONLY'))
        result = main.source_pipeline_history(source, session, limit=20, operational=True, managed_read=True)
        assert getattr(result, 'status_code', None) == 202
        assert result.headers['Cache-Control'] == 'no-store'
        assert history.read(session, source, limit=20) is None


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
            operational=jsonable_encoder(main.source_pipeline_history(source,session,limit=20,operational=True))
            compat=jsonable_encoder(main.source_pipeline_history(source,session))
            assert not session.new and not session.dirty
    finally:event.remove(engine,'before_cursor_execute',observe)
    assert actual['items']==compat
    assert operational['items']==actual['items'] and 'partial' not in operational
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


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_missing_point_shares_one_metadata_page_per_request(request,backend):
    engine,factory,_project,source=request.getfixturevalue(backend)
    seed(factory,source)
    settle(engine)
    panels.configure_reader(engine,history.FAMILY,source,promote=True)
    with engine.begin() as connection:
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type==history.SCOPE))
    pages=[]
    def observe(_connection,_cursor,sql,*_args):
        if 'WITH pipeline_history_page AS' in sql:
            pages.append(sql)
    with factory() as session:
        connection=session.connection()
        if backend=='pipeline_postgres':
            connection.execute(text('SET TRANSACTION READ ONLY'))
        event.listen(connection,'before_cursor_execute',observe)
        try:
            first=main.source_pipeline_history(source,session,limit=1,operational=True,managed_read=True)
            assert first['partial_reason']=='PREPARING' and first['has_more']
            assert len(pages)==1
            second=main.source_pipeline_history(source,session,after=first['next_cursor'],limit=1,
                                                operational=True,managed_read=True)
            assert second['partial_reason']=='PREPARING' and not second['has_more']
            assert first['items'][0]['id']!=second['items'][0]['id']
            assert len(pages)==2
        finally:
            event.remove(connection,'before_cursor_execute',observe)


def test_history_timeout_is_not_pending_and_preserves_previous_page(pipeline_postgres, monkeypatch):
    engine, factory, _, source = pipeline_postgres
    first, second, *_ = seed(factory, source)
    settle(engine)
    panels.configure_reader(engine, history.FAMILY, source, promote=True)
    jobs = rm.facts.panel_jobs
    def timeout(session, family, identity):
        assert (family, identity) == (history.RUN_FAMILY, first)
        session.execute(text("SET LOCAL statement_timeout = '50ms'"))
        session.execute(text('SELECT pg_sleep(1)'))
    with engine.begin() as connection, monkeypatch.context() as patch:
        current = rm.state(connection)
        stamp = rm.now()
        connection.execute(delete(jobs))
        connection.execute(jobs.insert(), [
            dict(tenant_id=current['tenant_id'], family=history.RUN_FAMILY, scope_id=run,
                 requested_version=current['version'], attempts=0, queued_at=stamp-timedelta(seconds=age),
                 due_at=stamp) for run, age in [(first, 2), (second, 1)]])
        patch.setattr(panels, 'build_payload', timeout)
        assert panels.tick(connection, current, 1) == 1
        job = connection.execute(select(jobs).where(jobs.c.scope_id == first)).mappings().one()
        assert job['attempts'] == 1 and job['error_code'] == 'STATEMENT_CANCELED'
        assert rm.facts.timestamp(job['due_at']) >= stamp + timedelta(seconds=5)
    def read():
        with factory() as session:
            return main.source_pipeline_history(source, session, limit=20, operational=True, managed_read=True)
    page = read()
    assert page['read_model']['availability'] == 'STALE'
    assert 'PANEL_BUILD_ERROR' in page['read_model']['reason_codes']
    assert len(page['items']) == 2
    with engine.begin() as connection:
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type == history.SCOPE,
                                                      rm.snapshots.c.scope_id == first))
    with pytest.raises(HTTPException) as failed:
        read()
    assert failed.value.headers['X-Raijin-Error-Code'] == 'PROJECTION_PREPARATION_UNAVAILABLE'
    with engine.begin() as connection:
        connection.execute(update(jobs).where(jobs.c.scope_id == first).values(due_at=rm.now()))
    settle(engine)
    assert 'PANEL_BUILD_ERROR' not in read()['read_model']['reason_codes']


@pytest.mark.parametrize('damage',['missing','generation','oversized','source','counter','metadata','header'])
def test_promoted_missing_or_malformed_point_is_unavailable_without_fallback(fixture,damage):
    import json
    engine,factory,_project,source=fixture
    first,*_=seed(factory,source);settle(engine)
    panels.configure_reader(engine,history.FAMILY,source,promote=True)
    with engine.begin() as connection:
        condition=(rm.snapshots.c.scope_type==history.SCOPE,rm.snapshots.c.scope_id==first)
        if damage=='missing':connection.execute(delete(rm.snapshots).where(*condition))
        elif damage=='header':
            connection.execute(update(rm.snapshots).where(rm.snapshots.c.scope_type=='ui/pipeline-history',
                rm.snapshots.c.scope_id==source).values(payload_json='{}'))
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
    with factory() as session:
        if damage=='missing':
            result=main.source_pipeline_history(source,session,limit=20,operational=True)
            assert result['partial'] is True and result['partial_reason']=='PREPARING'
            assert result['partial_counts']=='CURRENT'
            assert next(row for row in result['items'] if row['id']==first)['waves']==2
        else:
            with pytest.raises(HTTPException) as error:
                main.source_pipeline_history(source,session,limit=20,operational=True,managed_read=True)
            assert error.value.status_code==503
            assert error.value.headers['X-Raijin-Error-Code']=='PROJECTION_PREPARATION_UNAVAILABLE'


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_history_metadata_mismatch_never_claims_freshness_or_allows_promotion(request,backend,monkeypatch):
    engine,factory,_project,source=request.getfixturevalue(backend)
    first,*_=seed(factory,source)
    settle(engine)
    panels.configure_reader(engine,history.FAMILY,source,promote=True)
    condition=(rm.snapshots.c.scope_type==history.SCOPE,rm.snapshots.c.scope_id==first)
    with engine.begin() as writer:
        original=writer.scalar(select(rm.snapshots.c.payload_json).where(*condition))
        point=history.json.loads(original)
        point['metadata_revision']='0'*64
        writer.execute(update(rm.snapshots).where(*condition).values(payload_json=rm.dumps(point)))
    def read():
        # Only a dashboard fallback is forbidden. Explicit promotion must
        # still acquire a comparison slot through the real admission path.
        with monkeypatch.context() as patch, factory() as session:
            patch.setattr(main.console_read_admission,'try_admit',
                lambda *_:pytest.fail('Unexpected operational fallback'))
            if backend=='pipeline_postgres':
                session.execute(text('SET TRANSACTION READ ONLY'))
            return main.source_pipeline_history(source,session,limit=20,operational=True,managed_read=True)
    data=read()
    assert data['read_model']['availability']=='STALE'
    assert 'PIPELINE_METADATA_CHANGED' in data['read_model']['reason_codes']
    assert next(row for row in data['items'] if row['id']==first)['waves']==point['waves']
    panels.configure_reader(engine,history.FAMILY,source,demote=True)
    with pytest.raises(rm.ProjectionUnavailable):
        panels.configure_reader(engine,history.FAMILY,source,promote=True)
    with engine.begin() as writer:
        assert not rm.route_enabled(writer,history.FAMILY,source)
        writer.execute(update(rm.snapshots).where(*condition).values(payload_json=original))
    assert panels.configure_reader(engine,history.FAMILY,source,promote=True)['matches']
    assert read()['read_model']['availability']=='AVAILABLE'
    if backend=='pipeline_postgres':
        # A second connection commits after the metadata SELECT. The reader
        # must distinguish a real publication race from a stable mismatch.
        published=[]
        def change_status(_connection,_cursor,sql,*_args):
            if published or 'pipeline_history_page' not in sql:
                return
            published.append(True)
            with factory.begin() as writer:
                writer.get(main.DynamicPipelineRun,first).status='NEEDS_ATTENTION'
            settle(engine)
        with factory() as session:
            connection=session.connection()
            connection.execute(text('SET TRANSACTION READ ONLY'))
            event.listen(connection,'after_cursor_execute',change_status)
            try:
                result=main.source_pipeline_history(source,session,limit=20,operational=True,managed_read=True)
                assert published and result.status_code==202
            finally:
                event.remove(connection,'after_cursor_execute',change_status)
        recovered=read()
        assert recovered['read_model']['availability']=='AVAILABLE'
        assert next(row for row in recovered['items'] if row['id']==first)['status']=='NEEDS_ATTENTION'


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_history_promotion_requires_exact_header_and_reference_pages(request,backend,monkeypatch):
    engine,factory,_project,source=request.getfixturevalue(backend)
    seed(factory,source);settle(engine)
    condition=(rm.snapshots.c.scope_type=='ui/'+history.FAMILY,rm.snapshots.c.scope_id==source)
    with engine.connect() as connection:
        header=history.json.loads(connection.scalar(select(rm.snapshots.c.payload_json).where(*condition)))
    def replace_header(value):
        with engine.begin() as writer:
            writer.execute(update(rm.snapshots).where(*condition).values(payload_json=rm.dumps(value)))
    def refuse():
        with pytest.raises(rm.ProjectionUnavailable):
            panels.configure_reader(engine,history.FAMILY,source,promote=True)
        with engine.connect() as connection:
            assert not rm.route_enabled(connection,history.FAMILY,source)
    original=main.source_pipeline_history
    monkeypatch.setattr(main,'source_pipeline_history',lambda *a,**kw:pytest.fail('Unexpected inventory scan'))
    for change in (dict(source_id=source+1),dict(protocol=True),dict(extra=0),dict(total_runs=2.0)):
        replace_header({**header,**change})
        refuse()
    replace_header(header)
    for change in (dict(next_cursor='other'),dict(source_id=source+1),dict(has_more=True),
                   dict(items=[]),dict(partial=True),dict(read_model={})):
        monkeypatch.setattr(main,'source_pipeline_history',lambda *a,**kw:{**original(*a,**kw),**change})
        refuse()
    def wrong_run(*args,**kwargs):
        page=original(*args,**kwargs)
        page['items'][0]['id']=page['items'][1]['id']
        return page
    monkeypatch.setattr(main,'source_pipeline_history',wrong_run)
    refuse()
    monkeypatch.setattr(main,'source_pipeline_history',original)
    assert panels.configure_reader(engine,history.FAMILY,source,promote=True)['matches']


def test_history_comparison_shares_read_slots_and_keeps_diagnostic_off_root(pipeline_postgres,monkeypatch):
    from app import console_read_admission as admission
    engine,factory,_,source=pipeline_postgres
    seed(factory,source)
    settle(engine)
    original=main.source_pipeline_history
    scans=[]
    def reference(identity,session,**options):
        assert session.scalar(text('SHOW transaction_read_only'))=='on'
        assert session.scalar(text('SHOW transaction_isolation'))=='repeatable read'
        with engine.begin() as other:
            assert rm._lock(other)
            assert not admission.try_admit(other,history.FAMILY,identity)
        scans.append(identity)
        return original(identity,session,**options)
    monkeypatch.setattr(main,'source_pipeline_history',reference)
    with engine.begin() as first,engine.begin() as second:
        assert admission.try_admit(first,'operations',1)
        assert admission.try_admit(second,'operations',2)
        for promote in (False,True):
            with pytest.raises(rm.ProjectionUnavailable,match='vaga'):
                panels.configure_reader(engine,history.FAMILY,source,promote=promote)
        assert not scans
        assert not panels.configure_reader(engine,history.FAMILY,source,demote=True)['enabled']
    result=panels.configure_reader(engine,history.FAMILY,source)
    assert result['matches'] and not result['promoted'] and scans==[source]
    with engine.begin() as other:
        assert not rm.route_enabled(other,history.FAMILY,source)
        assert admission.try_admit(other,history.FAMILY,source)
    with engine.begin() as other:
        assert rm._lock(other)
        with pytest.raises(rm.ProjectionUnavailable,match='Consolidador'):
            panels.configure_reader(engine,history.FAMILY,source,promote=True)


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
    with engine.begin() as connection:
        rm.flight_live_inputs.metadata.drop_all(connection)
    assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    settle(engine)
    with engine.begin() as connection:
        # Recreate v104 without v148's derived live-capacity rows.
        rm.flight_live_inputs.metadata.drop_all(connection)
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
