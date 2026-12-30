"""Sparse detail membership uses Root receipts, not request-time history scans."""
from datetime import timedelta
import json

import pytest
from sqlalchemy import delete, event, func, inspect, select, text, update

from app import main, console_read_models as rm
from app import console_observability_navigation as nav
from test_console_read_models import settle
from test_console_read_models_integration import fixture
from queue_migration_checks import database
from test_console_pipeline_statistics import pipeline_postgres
from test_cost_pricing_reads_postgres import pricing_postgres


def seed(factory,source,*,state='FAILED',kind='TRANSFER_CONTINUOUS',failure=3,error='dummy',status='RESTORING'):
    with factory() as session:
        wave=main.Wave(source_id=source,name='evidence-wave',status=status,max_bytes=100,restore_days=3,restore_tier='BULK')
        session.add(wave);session.flush()
        task=main.Task(wave_id=wave.id,kind=kind,state=state,attempts=4,failure_count=failure,error=error)
        session.add(task);session.flush();result=wave.id,task.id
        session.commit();return result


def entries(engine):
    with engine.connect() as connection:
        current=rm.state(connection)
        assert nav.ready(connection,current)
        return list(connection.execute(select(nav.rows).where(nav.rows.c.tenant_id==current['tenant_id'])
            .order_by(nav.rows.c.category,nav.rows.c.origin_id)).mappings())


@pytest.mark.parametrize('state,kind,failure,error,status,expected',[
    ('FAILED','TRANSFER_CONTINUOUS',3,'dummy','RESTORING',{'failed_tasks','repeated_failures'}),
    ('READY','TRANSFER_CONTINUOUS',3,'dummy','RESTORING',{'retrying_tasks','repeated_failures'}),
    ('READY','TRANSFER_CONTINUOUS',1,'dummy','COMPLETED',{'retrying_tasks'}),
    ('FAILED','TRANSFER_CONTINUOUS',3,'dummy','SUPERSEDED',set()),
    ('FAILED','POLL_RESTORE',3,'dummy','RESTORING',{'failed_tasks'}),
    ('READY','POLL_RESTORE',3,'dummy','RESTORING',set()),
    ('READY','TRANSFER_CONTINUOUS',3,'','RESTORING',set()),
    ('FAILED','TRANSFER_CONTINUOUS',0,None,'RESTORING',{'failed_tasks'}),
])
def test_task_categories_preserve_distinct_legacy_predicates_and_counters(fixture,state,kind,failure,error,status,expected):
    engine,factory,_project,source=fixture
    wave,task=seed(factory,source,state=state,kind=kind,failure=failure,error=error,status=status)
    settle(engine)
    rows=entries(engine)
    assert {row['category'] for row in rows}==expected
    assert all(row['entity_id']==task and row['origin_id']==wave and row['visible'] for row in rows)
    assert all(row['attempts']==4 and row['failure_count']==failure for row in rows)
    with engine.connect() as connection:
        assert all('dummy' not in raw for raw in connection.scalars(select(rm.ledger.c.payload_json)
            .where(rm.ledger.c.entity_type=='task_heads')))


def test_latest_task_delete_and_wave_completion_compensate_memberships(fixture):
    engine,factory,_project,source=fixture
    wave,old=seed(factory,source);settle(engine)
    with factory() as session:
        new=main.Task(wave_id=wave,kind='TRANSFER_CONTINUOUS',state='READY',attempts=2,failure_count=1,error='retry')
        session.add(new);session.commit();latest=new.id
    settle(engine)
    assert {(row['category'],row['entity_id']) for row in entries(engine)}=={('retrying_tasks',latest)}
    with factory() as session:
        session.execute(delete(main.Task).where(main.Task.id==latest));session.commit()
    settle(engine)
    assert {(row['category'],row['entity_id']) for row in entries(engine)}=={('failed_tasks',old),('repeated_failures',old)}
    with factory() as session:
        session.get(main.Wave,wave).status='COMPLETED';session.commit()
    settle(engine)
    assert entries(engine)==[]


def test_object_and_event_membership_including_empty_multipart_and_recovered_event(fixture):
    engine,factory,_project,source=fixture
    wave,task=seed(factory,source,state='SUCCEEDED')
    stamp=rm.now()
    with factory() as session:
        session.add_all([
            main.ObjectRecord(source_id=source,wave_id=wave,object_key='never-copy-key',size_bytes=40,
                state='TRANSFERRING',multipart_upload_id='',transfer_progress_bytes=12,
                transfer_progress_at=stamp-timedelta(minutes=20)),
            main.ObjectRecord(source_id=source,wave_id=wave,object_key='no-clock',size_bytes=20,
                state='TRANSFERRING',multipart_upload_id='upload',transfer_progress_at=None),
            main.Event(source_id=source,wave_id=wave,kind='TRANSFER_FAILED',message='never-copy-message',created_at=stamp-timedelta(hours=1)),
            main.Event(kind='OLD_FAILED',message='expired',created_at=stamp-timedelta(days=2)),
        ]);session.commit()
    settle(engine)
    rows=entries(engine)
    assert [row['category'] for row in rows]==['failures_24h','multipart_checkpoints','multipart_checkpoints','stalled_transfers']
    obj=next(row for row in rows if row['category']=='stalled_transfers')
    assert obj['size_bytes']==40 and obj['progress_bytes']==12
    assert not {'message','object_key'} & set(nav.rows.c.keys())


def test_source_archive_reclassifies_only_bounded_sparse_pages_and_keeps_events(fixture):
    engine,factory,_project,source=fixture
    for _ in range(7):seed(factory,source)
    with factory() as session:
        session.add(main.Event(source_id=source,kind='SETUP_FAILED',message='dummy'));session.commit()
    settle(engine)
    assert len(entries(engine))==15
    with factory() as session:
        session.get(main.Source,source).archived_at=rm.now();session.commit()
    for _ in range(300):
        result=rm.consume(engine,batch_size=2)
        assert result['processed']+result.get('inventory_processed',0)<=2
        with engine.connect() as connection:
            if nav.ready(connection,rm.state(connection)):break
    else:pytest.fail('Bounded archive replay did not finish')
    rows=entries(engine)
    assert sum(row['visible'] for row in rows)==1
    assert next(row for row in rows if row['visible'])['category']=='failures_24h'
    with factory() as session:
        session.get(main.Source,source).archived_at=None;session.commit()
    settle(engine)
    assert all(row['visible'] for row in entries(engine))


def test_missing_index_replays_only_compact_packets_and_mirrors_changes_behind_cursor(fixture):
    engine,factory,_project,source=fixture
    wave,task=seed(factory,source);settle(engine)
    with engine.begin() as connection:
        connection.execute(delete(nav.rows));connection.execute(delete(nav.jobs))
        old=json.loads(connection.scalar(select(rm.ledger.c.payload_json).where(
            rm.ledger.c.entity_type=='task_heads',rm.ledger.c.entity_id==wave)))
        old.pop('attempts')  # Existing v105 heads recover the count by task PK.
        connection.execute(update(rm.ledger).where(rm.ledger.c.entity_type=='task_heads',rm.ledger.c.entity_id==wave)
            .values(payload_json=rm.dumps(old)))
    statements=[]
    def capture(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:
        for _ in range(50):
            with engine.begin() as connection:
                current=rm.state(connection)
                if nav.ready(connection,current):break
                assert 0<nav.advance(connection,current,1)<=1
        else:pytest.fail('Index replay did not finish')
    finally:event.remove(engine,'before_cursor_execute',capture)
    assert not any(('from '+table in sql or 'join '+table in sql) for sql in statements
        for table in ('objects','tasks','events'))
    assert len(entries(engine))==2 and all(row['attempts']==4 for row in entries(engine))
    with factory() as session:
        session.get(main.Task,task).state='SUCCEEDED';session.commit()
    settle(engine)
    assert entries(engine)==[]


def test_private_failure_retains_deleted_identity_and_recovers_without_blocking_other_panels(fixture,monkeypatch):
    engine,factory,project,source=fixture
    wave,task=seed(factory,source);settle(engine)
    original=nav._sync
    def failure(*_args):raise ValueError('dummy failure, no secrets in journal')
    monkeypatch.setattr(nav,'_sync',failure)
    with factory() as session:
        session.execute(delete(main.Task).where(main.Task.id==task));session.commit()
    rm.consume(engine,batch_size=100,budget_seconds=4)
    with engine.connect() as connection:
        current=rm.state(connection)
        assert not nav.ready(connection,current)
        assert rm.published_payload(connection,'executive',project)['total_files']==3
        assert connection.scalar(select(nav.jobs.c.done).where(nav.jobs.c.kind=='task_heads',nav.jobs.c.identity_id==wave)) is False
        assert connection.scalar(select(nav.jobs.c.error_code).where(nav.jobs.c.kind=='guard'))=='ValueError'
    monkeypatch.setattr(nav,'_sync',original)
    with engine.begin() as connection:
        connection.execute(update(nav.jobs).values(due_at=rm.now()))
    settle(engine)
    assert entries(engine)==[]


def test_expired_events_leave_sparse_index_via_existing_root_clock(fixture,monkeypatch):
    engine,factory,_project,source=fixture
    stamp=rm.now()
    with factory() as session:
        session.add(main.Event(source_id=source,kind='TRANSFER_FAILED',message='dummy',created_at=stamp));session.commit()
    settle(engine);assert len(entries(engine))==1
    monkeypatch.setattr(rm,'now',lambda:stamp+timedelta(days=2))
    settle(engine)
    assert entries(engine)==[]


def test_gc_v43_known_cursor_translation_does_not_rewrite_done_or_unknown(fixture):
    from app import console_generation_cleanup as cleanup
    engine,*_=fixture;count=len(cleanup.NAMESPACE_TABLES_V43)
    with engine.begin() as connection:
        base=dict(namespace='retired',purpose='RETIRED',not_before=rm.now(),updated_at=rm.now(),created_at=rm.now(),
            state='WORKING',table_index=count+1,cursor_json='[7]',table_contract=cleanup.V43_TABLE_CONTRACT)
        connection.execute(cleanup.checkpoints.insert(),[
            dict(base,execution_id='known'),dict(base,execution_id='done',state='DONE'),
            dict(base,execution_id='unknown',table_contract='unknown')])
        cleanup.migrate_v43_checkpoints(connection)
        rows={row['execution_id']:row for row in connection.execute(select(cleanup.checkpoints)).mappings()}
        assert rows['known']['table_index']==count+3 and rows['known']['table_contract']==cleanup.V44_TABLE_CONTRACT
        assert rows['done']['table_contract']==cleanup.V43_TABLE_CONTRACT
        assert rows['unknown']['table_contract']=='unknown'


@pytest.mark.parametrize('backend',['fixture','pipeline_postgres'])
def test_keyset_visibility_precedes_limit_and_null_dates_follow_all_dated_rows(backend,request):
    engine,factory,_project,source=request.getfixturevalue(backend)
    seed(factory,source);settle(engine)
    at=rm.now()
    with engine.begin() as connection:
        current=rm.state(connection);connection.execute(delete(nav.rows))
        common=dict(tenant_id=current['tenant_id'],category='multipart_checkpoints',source_id=source,
            wave_id=None,record_kind='OBJECT',state='DISCOVERED')
        connection.execute(nav.rows.insert(),[dict(common,origin_id=i,entity_id=i,visible=i>20000,
            observed_at=at if i%2 else None) for i in range(1,20012)])
        if connection.dialect.name=='postgresql':connection.execute(text('ANALYZE console_observability_navigation'))
    statements=[]
    def capture(_c,_cursor,sql,parameters,*_args):statements.append((sql,parameters))
    with engine.connect() as connection:
        transaction=connection.begin()
        if connection.dialect.name=='postgresql':connection.execute(text('SET TRANSACTION READ ONLY'))
        event.listen(connection,'before_cursor_execute',capture)
        try:
            current=rm.state(connection);cursor=None;found=[]
            for _ in range(8):
                result=nav.select_page(connection,current,'multipart_checkpoints',limit=3,cursor=cursor)
                found.extend(row['origin_id'] for row in result['items'])
                assert len(result['items'])<=3
                cursor=result['next_cursor']
                if cursor is None:break
            else:pytest.fail('Keyset did not finish')
            assert found==[20011,20009,20007,20005,20003,20001,20010,20008,20006,20004,20002]
        finally:event.remove(connection,'before_cursor_execute',capture)
        queries=[(sql,parameters) for sql,parameters in statements if 'from console_observability_navigation ' in ' '.join(sql.lower().split())]
        assert not any('from console_read_activation_sources' in sql.lower() for sql,parameters in statements)
        assert len(queries)<=8
        assert not any(word in sql.lower() for sql,params in queries for word in ('count(','join '))
        # SQLite's SQLAlchemy dialect always emits OFFSET 0 for LIMIT; there
        # is no logical offset/prefix walk. PostgreSQL emits a pure keyset.
        if connection.dialect.name=='postgresql':assert all('offset' not in sql.lower() for sql,params in queries)
        if connection.dialect.name=='postgresql':
            plans=[]
            def nodes(plan):
                yield plan
                for child in plan.get('Plans',[]):yield from nodes(child)
            for sql,parameters in queries:
                plan=connection.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+sql,parameters).scalar_one()[0]['Plan']
                plans.append(plan)
                assert plan['Actual Rows']<=4
                assert not any(node['Node Type']=='Seq Scan' for node in nodes(plan))
                assert any(node.get('Index Name')=='ix_obs_navigation_page' for node in nodes(plan))
                assert sum(node.get('Rows Removed by Filter',0) for node in nodes(plan))<=4
        transaction.rollback()
    if engine.dialect.name=='postgresql':
        with engine.begin() as connection:
            current=rm.state(connection)
            future=rm.now()+timedelta(days=1)
            connection.execute(nav.jobs.insert(),[dict(nav._job(current,'objects',i,future),attempts=1)
                for i in range(100000,120000)])
            connection.execute(nav.jobs.insert().values(**nav._job(current,'events',900000,rm.now())))
            connection.execute(text('ANALYZE console_observability_navigation_jobs'))
            query=nav._due(connection,current,rm.now())
            sql=str(query.compile(dialect=connection.dialect,compile_kwargs={'literal_binds':True}))
            plan=connection.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+sql).scalar_one()[0]['Plan']
            assert plan['Actual Rows']==1
            assert any(node.get('Index Name')=='ix_obs_navigation_due' for node in nodes(plan))
            assert not any(node['Node Type']=='Seq Scan' for node in nodes(plan))
            assert sum(node.get('Rows Removed by Filter',0) for node in nodes(plan))<=1


@pytest.mark.parametrize('damage',['category','tenant','generation','malformed','oversize'])
def test_cursor_is_bound_to_category_namespace_and_generation_before_read(fixture,damage):
    engine,factory,_project,source=fixture
    seed(factory,source);settle(engine)
    with engine.connect() as connection:
        current=rm.state(connection)
        row=connection.execute(select(nav.rows)).mappings().first()
        token=nav._cursor(current,'failed_tasks',row)
        if damage=='tenant':current=dict(current,tenant_id='other')
        elif damage=='generation':current=dict(current,generation='other')
        elif damage=='malformed':token='invalid-base64!'
        elif damage=='oversize':token='A'*2049
        with pytest.raises(ValueError):nav._position(current,'retrying_tasks' if damage=='category' else 'failed_tasks',token)


def test_pending_bootstrap_and_visibility_fail_closed_and_never_enroll_from_read(fixture):
    engine,factory,_project,source=fixture
    with engine.begin() as connection:
        connection.execute(delete(nav.jobs))
        current=rm.state(connection)
        with pytest.raises(rm.ProjectionUnavailable):nav.select_page(connection,current,'failed_tasks')
        assert connection.scalar(select(func.count()).select_from(nav.jobs))==0
    settle(engine)
    with engine.begin() as connection:
        current=rm.state(connection)
        nav._enqueue(connection,current,'source',source,rm.now(),visible=False,reset=True)
        with pytest.raises(rm.ProjectionUnavailable):nav.select_page(connection,current,'failed_tasks')
        connection.execute(update(nav.jobs).values(done=True))
        assert nav.ready(connection,current)
        activation=rm.scopes.activation
        rm._upsert(connection,activation,dict(tenant_id=current['tenant_id'],kind='SOURCE',identity=source),
            ('tenant_id',),('kind','identity'))
        with pytest.raises(rm.ProjectionUnavailable):nav.select_page(connection,current,'failed_tasks')


def test_index_replay_has_its_own_fair_turn_and_charges_each_selected_entity(fixture):
    from app import console_read_panels as panels
    engine,*_=fixture
    with engine.begin() as connection:
        current=rm.state(connection);stamp=rm.now()
        nav._enqueue(connection,current,'replay',0,stamp,reset=True)
        connection.execute(rm.facts.panel_jobs.insert().values(tenant_id=current['tenant_id'],family='sources',
            scope_id=0,queued_at=stamp,due_at=stamp,attempts=0,requested_version=current['version']))
        assert panels.tick(connection,current,2,max_units=2)==2
        assert connection.scalar(select(nav.jobs.c.cursor_id).where(nav.jobs.c.kind=='replay',nav.jobs.c.identity_id==0))==2
        assert connection.scalar(select(rm.facts.panel_jobs.c.family))=='sources'
        assert panels.tick(connection,current,3,max_units=2)==1
        assert connection.scalar(select(rm.facts.panel_jobs.c.family)) is None


def test_schema106_upgrade_creates_only_empty_derived_tables_without_replay_or_activation(database):
    from app.production_migrations import migrate,PRODUCTION_SCHEMA_VERSION
    # Bootstrapping Root before rewinding receipts would leave unreceipted
    # live-capacity rows from v148 in what should be a v105 database.
    engine=database
    assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    with engine.begin() as connection:
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=106'))
        nav.metadata.drop_all(connection)
        before=list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        controls=list(connection.execute(select(rm.control)));flags=list(connection.execute(select(rm.routes)))
    statements=[]
    def capture(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',capture)
    with engine.connect() as connection:
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<106 ORDER BY version')))==before
        assert list(connection.execute(select(rm.control)))==controls
        assert list(connection.execute(select(rm.routes)))==flags
        assert connection.execute(select(nav.rows)).first() is None
        assert connection.execute(select(nav.jobs)).first() is None
    assert not any(('from '+table in sql or 'join '+table in sql) for sql in statements
        for table in ('objects','tasks','events','sources','console_read_contributions'))


@pytest.mark.parametrize('damage',['one-table','both-tables','page-index','field'])
def test_receipt106_never_repairs_a_missing_or_incompatible_family(database,damage):
    from app.production_migrations import migrate,ProductionMigrationError
    engine=database
    migrate(engine,main.Base.metadata)
    with engine.begin() as connection:
        if damage=='one-table':nav.rows.drop(connection)
        elif damage=='both-tables':nav.metadata.drop_all(connection)
        elif damage=='page-index':connection.execute(text('DROP INDEX ix_obs_navigation_page'))
        else:connection.execute(text('ALTER TABLE console_observability_navigation RENAME COLUMN visible TO legacy_visible'))
        before=set(inspect(connection).get_table_names())
    with pytest.raises(ProductionMigrationError,match='Evidence navigation schema'):
        migrate(engine,main.Base.metadata)
    with engine.connect() as connection:
        assert set(inspect(connection).get_table_names())==before
