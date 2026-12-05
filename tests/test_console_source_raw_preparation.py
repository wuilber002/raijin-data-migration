"""Paid preparation pages and guard installation on isolated PostgreSQL."""
from contextlib import contextmanager
from datetime import datetime,timedelta,timezone
import json
import runpy
import time

import pytest
from sqlalchemy import Column,MetaData,Table,event,inspect,select,text,update

from app import main,maintenance,console_read_models as rm
from app import console_source_raw_epochs as raw
from app import console_source_raw_preparation as prep
from app import console_generation_context as context
from test_cost_pricing_reads_postgres import pricing_postgres

AT=datetime(2026,12,5,tzinfo=timezone.utc)


@pytest.fixture
def model(pricing_postgres,monkeypatch):
    engine=pricing_postgres;metadata=MetaData()
    monkeypatch.setattr(rm,'now',lambda:AT)
    for kind,fields in raw.TRACKED.items():
        original=main.Base.metadata.tables[kind]
        Table(kind,metadata,*(Column(name,original.c[name].type,primary_key=name=='id') for name in ('id',*fields)))
    tables=metadata.tables
    with engine.begin() as connection:
        metadata.create_all(connection)
        for name in ('continuous_transfer_drain_requested','deep_audit_queue_paused'):
            connection.execute(text(f'ALTER TABLE runtime_settings ADD COLUMN {name} BOOLEAN NOT NULL DEFAULT false'))
        rm.metadata.create_all(connection);rm.scopes.metadata.create_all(connection)
        rm.generation_rebuild.metadata.create_all(connection);maintenance.metadata.create_all(connection)
        connection.execute(tables['sources'].insert(),[dict(id=1,status='DISCOVERED'),dict(id=2,status='DISCOVERED')])
        connection.execute(tables['runtime_settings'].insert().values(id=1,max_throughput_mbps=1500,
            continuous_transfer_min_marginal_gain_mbps=5))
        connection.execute(tables['waves'].insert(),[dict(id=11,source_id=1),dict(id=22,source_id=2)])
        connection.execute(tables['transfer_queue_items'].insert(),[dict(id=101,source_id=1,wave_id=11),
            dict(id=202,source_id=2,wave_id=22)])
        connection.execute(rm.control.insert().values(id=1,tenant_id='raw-preparation',capture_tenant_id='raw-preparation',
            generation='a'*32,version=1,state='SHADOW',capture_enabled=True,baseline_complete=True,updated_at=AT))
        maintenance.locked_control(connection)
    return engine,tables


@contextmanager
def root(engine):
    with engine.begin() as connection:
        assert rm._lock(connection)
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
        yield connection,rm.state(connection)


def state(engine):
    with engine.connect() as connection:return prep.status(connection,rm.state(connection))


def step(engine,limit=1):
    with root(engine) as (connection,current):
        used=prep.advance(connection,current,limit=limit)
        assert 0<=used<=limit
        if used:connection.execute(update(rm.control).where(rm.control.c.id==1).values(version=current['version']+1))
    return state(engine)


def drive(engine,until=None,limit=1):
    for _ in range(100):
        result=step(engine,limit)
        if until(result) if until else result['state']!='WORKING':return result
    pytest.fail('Preparation did not finish: '+str(result))


def test_request_is_metadata_only_and_admitted_root_pages_resume_after_restart(model):
    engine,_=model
    sql=[]
    def record(_c,_cu,statement,*_a):sql.append(' '.join(statement.lower().split()))
    event.listen(engine,'before_cursor_execute',record)
    try:requested=prep.request(engine)
    finally:event.remove(engine,'before_cursor_execute',record)
    assert requested['phase']=='GUARD' and not requested['capture_ready']
    assert not any(' from '+kind+' ' in query for query in sql for kind in prep.OWNERS)
    assert not any(query.startswith('create trigger') for query in sql)
    first=drive(engine,lambda item:item['phase']=='PAGES' and item['owner_index']==0)
    assert first['coverage']['sources']['cursor']==0
    engine.dispose()
    final=drive(engine)
    assert final['state']=='READY' and final['capture_ready'] and not final['matches'] and not final['readers_enabled']
    assert all(value['eof'] for value in final['coverage'].values())
    assert {kind:value['seen'] for kind,value in final['coverage'].items()}==dict(sources=2,waves=2,transfer_queue_items=2)
    with engine.connect() as connection:
        assert set(connection.scalars(select(raw.directories.c.source_id)))=={0,1,2}
        assert set(connection.execute(select(raw.keys.c.kind,raw.keys.c.identity_id)))=={
            ('wave-objects',11),('wave-objects',22),('queue-segments',101),('queue-segments',202)}
        assert connection.execute(select(rm.routes)).first() is None


def test_source_directories_and_groups_precede_child_guards_and_cover_new_low_parents(model):
    engine,tables=model
    prep.request(engine)
    drive(engine,lambda item:item['owner_index']==1 and item['phase']=='GUARD')
    with engine.begin() as connection:
        assert raw._read_control(connection)['installed']==['sources']
        assert set(connection.scalars(select(raw.directories.c.source_id)))=={0,1,2}
        connection.execute(tables['sources'].insert().values(id=3,status='DISCOVERED'))
        assert connection.scalar(select(raw.directories.c.source_id).where(raw.directories.c.source_id==3))==3
    drive(engine,lambda item:item['owner_index']==1 and item['phase']=='PAGES' and item['coverage']['waves']['cursor']==11)
    with engine.begin() as connection:
        connection.execute(tables['waves'].insert().values(id=5,source_id=1))
        assert connection.scalar(select(raw.keys.c.identity_id).where(raw.keys.c.kind=='wave-objects',raw.keys.c.identity_id==5))==5
    drive(engine,lambda item:item['owner_index']==2 and item['phase']=='PAGES' and item['coverage']['transfer_queue_items']['cursor']==101)
    with engine.begin() as connection:
        connection.execute(tables['transfer_queue_items'].insert().values(id=5,source_id=1,wave_id=5))
        assert connection.scalar(select(raw.keys.c.identity_id).where(raw.keys.c.kind=='queue-segments',raw.keys.c.identity_id==5))==5
        assert 'objects' not in raw._read_control(connection)['installed']
    assert drive(engine)['capture_ready']


def test_warmup_page_and_cursor_rollback_together(model,monkeypatch):
    engine,_=model
    prep.request(engine)
    drive(engine,lambda item:item['owner_index']==1 and item['phase']=='PAGES')
    before=state(engine)
    original=raw.prime_groups
    def fail(connection,identities):
        original(connection,identities)
        raise RuntimeError('fault after priming')
    monkeypatch.setattr(raw,'prime_groups',fail)
    with pytest.raises(RuntimeError,match='fault after priming'):step(engine)
    assert state(engine)==before
    with engine.connect() as connection:
        assert connection.execute(select(raw.keys).where(raw.keys.c.kind=='wave-objects')).first() is None
    monkeypatch.setattr(raw,'prime_groups',original)
    assert drive(engine)['state']=='READY'


@pytest.mark.parametrize('field,value',[('protocol',99),('raw_protocol',99),('capture_owner','foreign-owner')])
def test_future_or_foreign_preparation_is_preserved_and_never_serviced(model,field,value):
    engine,_=model
    prep.request(engine)
    with engine.begin() as connection:connection.execute(update(prep.jobs).values({field:value}))
    with root(engine) as (connection,current):
        saved=dict(connection.execute(select(prep.jobs)).mappings().one())
        assert not prep.pending(connection,current)
        assert prep.advance(connection,current,limit=1)==0
        assert dict(connection.execute(select(prep.jobs)).mappings().one())==saved
        assert not prep.ready(connection,current)
    with pytest.raises(raw.Unavailable):prep.request(engine)


def test_disabled_parent_guard_blocks_preparation_without_repair_and_live_ready_checks_it(model,monkeypatch):
    engine,_=model
    prep.request(engine);step(engine)
    with engine.begin() as connection:
        connection.execute(text('ALTER TABLE sources DISABLE TRIGGER console_original_epoch_sources'))
    for tick in range(3):
        monkeypatch.setattr(rm,'now',lambda tick=tick:AT+timedelta(seconds=31*(tick+1)))
        result=step(engine)
    assert result['state']=='BLOCKED'
    with engine.connect() as connection:
        assert not prep.ready(connection,rm.state(connection))
        assert connection.scalar(text("SELECT tgenabled FROM pg_trigger WHERE tgrelid='sources'::regclass AND tgname='console_original_epoch_sources'"))=='D'


def test_parent_ddl_yields_to_an_old_writer_and_retry_covers_its_commit(model,monkeypatch):
    engine,tables=model
    requested=prep.request(engine)
    with engine.connect() as writer:
        transaction=writer.begin()
        writer.execute(tables['sources'].insert().values(id=3,status='DISCOVERED'))
        blocked=step(engine)
        assert blocked['phase']=='GUARD' and blocked['failures']==1 and blocked['state']=='WORKING'
        with root(engine) as (connection,current):
            assert not prep.pending(connection,current)
            assert raw._read_control(connection)['installed']==[]
        transaction.commit()
    monkeypatch.setattr(rm,'now',lambda:AT+timedelta(seconds=31))
    final=drive(engine)
    assert final['execution_id']==requested['execution_id'] and final['capture_ready']
    assert final['coverage']['sources']['seen']==3
    with engine.connect() as connection:
        assert connection.scalar(select(raw.directories.c.source_id).where(raw.directories.c.source_id==3))==3


def test_blocked_job_requires_explicit_retry_and_keeps_its_checkpoint(model,monkeypatch):
    engine,_=model
    requested=prep.request(engine)
    step(engine)
    with engine.begin() as connection:
        connection.execute(text('ALTER TABLE sources DISABLE TRIGGER console_original_epoch_sources'))
    for tick in range(3):
        monkeypatch.setattr(rm,'now',lambda tick=tick:AT+timedelta(seconds=31*(tick+1)))
        blocked=step(engine)
    assert blocked['state']=='BLOCKED' and blocked['failures']==3
    with root(engine) as (connection,current):
        assert not prep.pending(connection,current)
        assert prep.advance(connection,current,limit=1)==0
        # The operator fixes the exact existing trigger; the job never does.
        connection.execute(text('ALTER TABLE sources ENABLE TRIGGER console_original_epoch_sources'))
    retry=prep.request(engine)
    assert retry['execution_id']==requested['execution_id'] and retry['state']=='WORKING'
    assert retry['phase']==blocked['phase'] and retry['coverage']==blocked['coverage']
    assert drive(engine)['capture_ready']


@pytest.mark.parametrize('field,value',[('failures',2147483647),('coverage_json','[]'),
    ('coverage_json','['*1001+']'*1001),
    ('coverage_json','{"sources":{"ceiling":1,"cursor":0,"seen":1,"eof":false}}'),
    ('phase','FUTURE'),('execution_id','not-a-valid-execution')])
def test_malformed_owned_job_is_bounded_and_quarantined_without_original_ddl(model,monkeypatch,field,value):
    engine,_=model
    prep.request(engine)
    with engine.begin() as connection:connection.execute(update(prep.jobs).values({field:value}))
    for tick in range(3):
        monkeypatch.setattr(rm,'now',lambda tick=tick:AT+timedelta(seconds=31*(tick+1)))
        step(engine)
    with root(engine) as (connection,current):
        job=connection.execute(select(prep.jobs)).mappings().one()
        assert job['state']=='BLOCKED' and job['failures']==3 and not prep.pending(connection,current)
        if field!='failures':assert job[field]==value
        assert raw._read_control(connection)['installed']==[]


@pytest.mark.parametrize('field,value',[('failures',1),('retry_unix',1),('error_code','unknown')])
def test_ready_job_with_incompatible_control_fields_cannot_be_a_preparation_receipt(model,field,value):
    engine,_=model
    prep.request(engine);assert drive(engine)['capture_ready']
    with root(engine) as (connection,current):
        connection.execute(update(prep.jobs).values({field:value}))
        assert not prep.ready(connection,current)
        assert prep.status(connection,current)['state']=='INCOMPATIBLE'


@pytest.mark.parametrize('arguments',[
    ['prepare-source-raw-tracking'],['prepare-source-raw-tracking','--all'],
    ['prepare-source-raw-tracking','--confirm'],
    ['prepare-source-raw-tracking','--all','--confirm','--source-id','1'],
    ['source-raw-tracking-status','--project-id','1'],
])
def test_cli_requires_explicit_installation_wide_confirmation(monkeypatch,arguments):
    monkeypatch.setattr('sys.argv',['console-read-models.py',*arguments])
    with pytest.raises(SystemExit) as failure:runpy.run_path('scripts/console-read-models.py')['main']()
    assert failure.value.code==2


def test_cli_request_only_registers_the_job_and_readonly_status_does_not_install(model,monkeypatch,capsys):
    engine,_=model
    cli=runpy.run_path('scripts/console-read-models.py')
    cli['main'].__globals__['engine']=engine
    monkeypatch.setattr('sys.argv',['console-read-models.py','prepare-source-raw-tracking','--all','--confirm'])
    assert cli['main']()==0
    result=json.loads(capsys.readouterr().out)
    assert result['phase']=='GUARD' and not result['capture_ready']
    with engine.connect() as connection:
        assert raw._read_control(connection)['installed']==[]
    monkeypatch.setattr('sys.argv',['console-read-models.py','source-raw-tracking-status'])
    assert cli['main']()==0
    assert json.loads(capsys.readouterr().out)==result


def test_status_ready_is_readonly_and_does_not_enumerate_originals(model):
    engine,_=model
    prep.request(engine);assert drive(engine)['capture_ready']
    statements=[]
    with engine.connect() as connection:
        transaction=connection.begin()
        connection.exec_driver_sql('SET TRANSACTION READ ONLY')
        def record(_c,_cu,statement,*_a):statements.append(' '.join(statement.lower().split()))
        event.listen(connection,'before_cursor_execute',record)
        result=prep.status(connection,rm.state(connection))
        transaction.rollback()
    assert result['capture_ready']
    assert all(query.startswith('select ') for query in statements)
    assert not any(' from '+kind+' ' in query for query in statements for kind in raw.TRACKED)


def test_candidate_context_cannot_submit_or_service_canonical_preparation(model):
    engine,_=model
    requested=prep.request(engine)
    with engine.connect() as connection:current=rm.state(connection)
    with context.candidate():
        with pytest.raises(ValueError):prep.request(engine)
        with engine.begin() as connection:
            assert rm._lock(connection)
            connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
            assert not prep.pending(connection,current)
            assert not prep.ready(connection,current)
            with pytest.raises(ValueError):prep.advance(connection,current,limit=1)
    assert state(engine)==requested


def test_large_legacy_owner_pages_use_primary_key_seeks_and_never_exceed_paid_limit(model):
    engine,_=model
    with engine.begin() as connection:
        connection.execute(text("INSERT INTO sources(id,status) SELECT n,'DISCOVERED' FROM generate_series(3,10002) n"))
        connection.execute(text('ANALYZE sources'))
    prep.request(engine)
    drive(engine,lambda job:job['phase']=='PAGES' and job['owner_index']==0)
    statements=[]
    def record(_c,_cu,statement,*_a):statements.append(' '.join(statement.lower().split()))
    event.listen(engine,'before_cursor_execute',record)
    try:result=step(engine,limit=7)
    finally:event.remove(engine,'before_cursor_execute',record)
    assert result['coverage']['sources']==dict(ceiling=10002,cursor=7,seen=7,eof=False)
    pages=[query for query in statements if 'from sources ' in query]
    assert len(pages)==1 and 'sources.id > ' in pages[0] and 'sources.id <= ' in pages[0]
    assert 'order by sources.id' in pages[0] and 'limit ' in pages[0]
    with engine.connect() as connection:
        page='\n'.join(connection.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS) SELECT id FROM sources WHERE id>7 AND id<=10002 ORDER BY id LIMIT 7').scalars())
        frontier='\n'.join(connection.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS) SELECT id FROM sources ORDER BY id DESC LIMIT 1').scalars())
        assert 'sources_pkey' in page and 'Seq Scan' not in page and 'Sort' not in page
        assert 'sources_pkey' in frontier and 'Seq Scan' not in frontier and 'Sort' not in frontier


def test_incompatible_preparation_storage_is_preserved_and_never_used(model):
    engine,_=model
    prep.request(engine)
    with engine.begin() as connection:
        connection.execute(text('ALTER TABLE console_source_raw_preparation ALTER COLUMN coverage_json TYPE text'))
        before=dict(connection.execute(select(prep.jobs)).mappings().one())
    with root(engine) as (connection,current):
        assert not prep.pending(connection,current) and not prep.ready(connection,current)
    with pytest.raises(raw.Unavailable,match='FUTURE_SCHEMA_PRESERVED'):prep.request(engine)
    with engine.connect() as connection:
        assert dict(connection.execute(select(prep.jobs)).mappings().one())==before
        assert raw._read_control(connection)['installed']==[]


def test_duplicate_coverage_fields_do_not_hide_incompatible_state(model):
    engine,_=model
    prep.request(engine)
    drive(engine,lambda job:job['phase']=='PAGES' and job['owner_index']==0)
    with root(engine) as (connection,current):
        connection.execute(update(prep.jobs).values(coverage_json=
            '{"sources":{"ceiling":2,"ceiling":2,"cursor":0,"seen":0,"eof":false}}'))
        assert not prep.ready(connection,current)
        assert prep.status(connection,current)['state']=='INCOMPATIBLE'
        assert prep.advance(connection,current,limit=1)==1
        assert connection.scalar(select(prep.jobs.c.failures))==1
