"""Inactive installation and indexed retirement of obsolete proof metadata.

Synthetic journal rows isolate lifecycle/ownership, not graph correctness or
independent arithmetic (those have actual Root/original-data integration).
"""
import json

import pytest
from sqlalchemy import create_engine,delete,event,select,text,update

from app import main,console_read_models as rm
from app import console_source_raw_epochs as raw,console_source_raw_preparation as prep
from app import console_source_raw_replay as replay,console_source_raw_closure as closure
from app import console_generation_cleanup as cleanup,console_generation_rebuild as rebuild
from app.production_migrations import migrate,PRODUCTION_SCHEMA_VERSION
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_source_raw_preparation import model as original_model,root


@pytest.mark.parametrize('backend',['sqlite','postgres'])
def test_v81_installs_only_empty_metadata_and_repeating_it_never_activates_capture(backend,request):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    migrate(engine,main.Base.metadata)
    with engine.begin() as connection:
        for owner in (closure.metadata,prep.metadata,raw.metadata):owner.drop_all(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=83'))
        before=list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        control=list(connection.execute(select(rm.control)))
        flags=list(connection.execute(select(rm.routes)))
    sql=[]
    def record(_connection,_cursor,statement,*_args):sql.append(' '.join(statement.lower().split()))
    event.listen(engine,'before_cursor_execute',record)
    try:
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',record)
    with engine.connect() as connection:
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<83 ORDER BY version')))==before
        assert list(connection.execute(select(rm.control)))==control
        assert list(connection.execute(select(rm.routes)))==flags
        for owner in (raw.metadata,prep.metadata,closure.metadata):
            for table in owner.tables.values():assert connection.execute(select(table).limit(1)).first() is None
        assert not raw.requested(connection)
        assert not replay.one_entity_turn(connection,dict(rm.state(connection),version=7))
        assert prep.status(connection,rm.state(connection))['state']=='NOT_PREPARED'
    from test_console_flight_capacity_inputs_migration import without_runtime_capture_ddl
    assert not any(statement.startswith(('create trigger ','create or replace function ','insert into console_source_',
        'insert into tasks ','update console_read_control ')) for statement in without_runtime_capture_ddl(sql))
    assert not any(' from '+kind+' ' in statement for statement in sql for kind in raw.TRACKED)


def proof(current,source=1,generation='a'*32):
    return dict(source_id=source,protocol=closure.VERSION,raw_protocol=raw.VERSION,tracking='c'*32,
        capture_owner=prep._owner(current),root_generation=generation,execution_id=f'{source:032x}',
        previous_execution_id=None,state='STALE',phase='DRAIN',pass_id=1,kind_index=len(closure.KINDS),
        cursor_id=0,ceilings_json=raw._json(dict.fromkeys(closure.KINDS,0)),
        coverage_json=raw._json({'1':dict.fromkeys(closure.KINDS,dict(seen=0,eof=True)),'2':{}}),
        stamp_json=None,used_first=7,used_second=0,max_members=100,last_served=0,retry_unix=0,failures=0,error_code=None)


@pytest.fixture
def model(original_model):
    engine,_=original_model
    with root(engine) as (connection,current):
        raw.install_metadata(connection)
        raw.prepare(connection)
        raw.enroll(connection,1,[('objects',5)])
        connection.execute(raw.changes.insert().values(source_id=1,kind='objects',identity_id=5,
            protocol=raw.VERSION,tracking=raw._read_control(connection)['tracking'],cookie='d'*32))
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(generation='b'*32))
        current=dict(current,generation='b'*32)
        job=proof(current)
        closure._decode(job,dict(current,generation='a'*32))
        connection.execute(closure.jobs.insert().values(**job))
        connection.execute(closure.jobs.insert().values(**proof(current,2,'b'*32)))
        for identity in range(1,6):
            connection.execute(closure.members.insert().values(source_id=1,execution_id=job['execution_id'],
                pass_id=1,kind='objects',identity_id=identity,protocol=closure.VERSION,tracking=job['tracking'],
                root_generation='a'*32,owner_id=1))
    return engine


def retire(engine,part,cursor=None,limit=2):
    with root(engine) as (connection,current):
        return closure.retire_page(connection,current,'a'*32,part,[] if cursor is None else cursor,limit)


def test_retirement_is_bounded_resumable_and_preserves_current_and_canonical_capture(model):
    engine=model
    with engine.connect() as connection:
        protected={table.name:list(connection.execute(select(table))) for owner in (raw.metadata,prep.metadata) for table in owner.tables.values()}
    with pytest.raises(ValueError,match='before'):retire(engine,'jobs')
    cursor=[];seen=[]
    while True:
        page,cursor=retire(engine,'members',cursor)
        assert len(page)<=2
        seen.extend(page)
        if len(page)<2:break
        engine.dispose()
    assert [key[-1] for key in seen]==list(range(1,6))
    page,_=retire(engine,'jobs');assert page==[(1,)]
    with engine.connect() as connection:
        assert list(connection.scalars(select(closure.jobs.c.source_id)))==[2]
        for owner in (raw.metadata,prep.metadata):
            for table in owner.tables.values():assert list(connection.execute(select(table)))==protected[table.name]


@pytest.mark.parametrize('failure',['member_protocol','member_kind','owner_protocol','owner_capture','owner_missing','index'])
def test_future_or_damaged_retirement_page_is_preserved_atomically(model,failure):
    engine=model
    with engine.begin() as connection:
        if failure=='member_protocol':connection.execute(update(closure.members).where(closure.members.c.identity_id==2).values(protocol=99))
        if failure=='member_kind':connection.execute(update(closure.members).where(closure.members.c.identity_id==2).values(kind='future-kind'))
        if failure=='owner_protocol':connection.execute(update(closure.jobs).where(closure.jobs.c.source_id==1).values(protocol=99))
        if failure=='owner_capture':connection.execute(update(closure.jobs).where(closure.jobs.c.source_id==1).values(capture_owner='foreign'))
        if failure=='owner_missing':connection.execute(delete(closure.jobs).where(closure.jobs.c.source_id==1))
        if failure=='index':connection.execute(text('DROP INDEX ix_raw_closure_retired_members'))
        before=list(connection.execute(select(closure.members).order_by(closure.members.c.identity_id)))
    with pytest.raises(ValueError):retire(engine,'members',limit=10)
    with engine.connect() as connection:assert list(connection.execute(select(closure.members).order_by(closure.members.c.identity_id)))==before


def test_normal_install_does_not_repair_dropped_retirement_indexes(model):
    engine=model
    with engine.begin() as connection:
        before=list(connection.execute(select(closure.members)))
        connection.execute(text('DROP INDEX ix_raw_closure_retired_members'))
        raw.install_metadata(connection)
        assert not raw._physical_ready(connection,target=closure.metadata)
        # Only the explicit schema expansion step adds this known new index.
        raw.install_metadata(connection,upgrade_retirement_indexes=True)
        assert raw._physical_ready(connection,target=closure.metadata)
        assert list(connection.execute(select(closure.members)))==before


@pytest.mark.parametrize('cancel',[False,True])
def test_namespace_tail_retires_only_replaced_generation_and_checkpoint_rolls_back_with_page(model,cancel):
    engine=model
    with engine.begin() as connection:
        cleanup.metadata.create_all(connection)
        old=rm.state(connection)
        if not cancel:
            connection.execute(update(rm.control).where(rm.control.c.id==1).values(
                tenant_id='replacement',capture_tenant_id=prep._owner(old)))
        active=rm.state(connection)
        connection.execute(rebuild.jobs.insert().values(id=1,execution_id='e'*32,
            active_tenant=old['tenant_id'],candidate_tenant='cancelled' if cancel else active['tenant_id'],
            active_generation='b'*32 if cancel else 'a'*32,schema_revision=PRODUCTION_SCHEMA_VERSION,
            state='CANCELLING' if cancel else 'COLLECTING',cohort_cursor=0,source_cursor=0,copied_members=0,
            scheduling_turn=0,candidate_failures=0,created_at=rm.now(),updated_at=rm.now()))
        connection.execute(cleanup.checkpoints.insert().values(execution_id='e'*32,
            namespace='cancelled' if cancel else old['tenant_id'],purpose='CANCEL' if cancel else 'RETIRED',
            state='PENDING',table_index=len(cleanup.TABLES)+3,cursor_json='[]',table_contract=cleanup.TABLE_CONTRACT,
            not_before=rm.now(),created_at=rm.now(),updated_at=rm.now()))
        before=list(connection.execute(select(closure.members).order_by(closure.members.c.identity_id)))
        checkpoint=dict(connection.execute(select(cleanup.checkpoints)).mappings().one())
    with pytest.raises(RuntimeError,match='after proof page'):
        with root(engine) as (connection,current):
            cleanup.advance(connection,current,rebuild.current(connection),2)
            raise RuntimeError('after proof page before commit')
    with engine.connect() as connection:
        assert list(connection.execute(select(closure.members).order_by(closure.members.c.identity_id)))==before
        assert dict(connection.execute(select(cleanup.checkpoints)).mappings().one())==checkpoint
    for _ in range(10):
        with root(engine) as (connection,current):
            assert 0<cleanup.advance(connection,current,rebuild.current(connection),2)<=2
            if cleanup.finished(connection,'e'*32):break
    else:pytest.fail('Proof cleanup tail did not finish')
    with engine.connect() as connection:
        assert list(connection.scalars(select(closure.jobs.c.source_id).order_by(closure.jobs.c.source_id)))==([1,2] if cancel else [2])
        assert bool(connection.execute(select(closure.members)).first()) is cancel
        assert connection.execute(select(raw.changes)).first() is not None
        assert raw.requested(connection)


def test_retirement_uses_natural_generation_prefix_indexes_among_large_unrelated_metadata(model):
    engine=model
    with engine.begin() as connection:
        current=rm.state(connection)
        connection.execute(closure.jobs.insert(),[dict(proof(current,source,'f'*32),protocol=99) for source in range(100,10100)])
        connection.execute(closure.members.insert(),[dict(source_id=100,execution_id='f'*32,pass_id=1,
            kind='objects',identity_id=identity,protocol=99,tracking='f'*32,root_generation='f'*32)
            for identity in range(1,10001)])
        for table in (closure.jobs,closure.members):connection.execute(text('ANALYZE '+table.name))
        for table,names,index in ((closure.jobs,('source_id',),'ix_raw_closure_retired_jobs'),
                (closure.members,('source_id','execution_id','pass_id','kind','identity_id'),'ix_raw_closure_retired_members')):
            query=select(*closure._bounded(table)).where(table.c.root_generation=='a'*32).order_by(
                *(table.c[name] for name in names)).limit(2)
            compiled=str(query.compile(dialect=engine.dialect,compile_kwargs={'literal_binds':True}))
            plan=connection.scalar(text('EXPLAIN (FORMAT JSON,COSTS OFF) '+compiled))
            body=json.dumps(plan)
            assert index in body and 'Seq Scan' not in body and 'Sort' not in body,body
    assert len(retire(engine,'members')[0])==2
    with engine.connect() as connection:
        assert connection.execute(select(closure.jobs.c.source_id).where(closure.jobs.c.protocol==99).limit(1)).first() is not None


def test_gc33_translates_only_known_unfinished_gc32_tail_positions():
    engine=create_engine('sqlite+pysqlite:///:memory:')
    cases=[('namespace','WORKING',0,'[1]',True),('pins','PENDING',len(cleanup.NAMESPACE_TABLES_V32),'[9]',True),
        ('checks','WORKING',len(cleanup.NAMESPACE_TABLES_V32)+1,'["source",1]',True),
        ('summary','WORKING',len(cleanup.NAMESPACE_TABLES_V32)+2,'[]',True),('old-final','WORKING',len(cleanup.NAMESPACE_TABLES_V32)+3,'[]',True),
        ('bad-final','WORKING',len(cleanup.NAMESPACE_TABLES_V32)+3,'[9]',False),('done','DONE',0,'[]',False),
        ('past','WORKING',len(cleanup.NAMESPACE_TABLES_V32)+len(cleanup.TAIL_V32),'[]',False)]
    with engine.begin() as connection:
        cleanup.metadata.create_all(connection)
        for identity,state,index,cursor,_expected in cases:
            connection.execute(cleanup.checkpoints.insert().values(execution_id=identity,namespace='old',purpose='RETIRED',
                state=state,table_index=index,cursor_json=cursor,table_contract=cleanup.V32_TABLE_CONTRACT,
                not_before=rm.now(),created_at=rm.now(),updated_at=rm.now()))
        cleanup.migrate_v32_checkpoints(connection)
        for identity,_state,index,cursor,expected in cases:
            row=connection.execute(select(cleanup.checkpoints).where(cleanup.checkpoints.c.execution_id==identity)).mappings().one()
            assert row['table_index']==index and row['cursor_json']==cursor
            assert row['table_contract']==(cleanup.V33_TABLE_CONTRACT if expected else cleanup.V32_TABLE_CONTRACT)
        before=list(connection.execute(select(cleanup.checkpoints)))
        cleanup.migrate_v32_checkpoints(connection)
        assert list(connection.execute(select(cleanup.checkpoints)))==before
