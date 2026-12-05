"""No global enrollment, heartbeat replay or request-driven completion work."""
from datetime import datetime,timezone,timedelta
import json
import runpy
import sys
import time

import pytest
from sqlalchemy import create_engine,delete,event,func,select,text,update

from app import main,maintenance,console_read_models as rm
from app import console_source_completion_watch as watch, console_source_completion_driver as driver
from test_cost_pricing_reads_postgres import pricing_postgres

AT=datetime(2026,12,4,20,tzinfo=timezone.utc)
TENANT,GEN='watch-test','d'*32


def packet(kind,**overrides):
    values={name:None if spec.endswith('?') else True if spec=='bool' else 1 if spec in {'id','count'}
        else AT.isoformat() if spec=='time' else 1. if spec=='number' else 'STANDARD'
        for name,spec in watch.inputs.FIELDS[kind].items()}
    values.update(overrides)
    return watch.inputs.encode(kind,values)


def policy(source=1,**values):
    return dict(dict(tenant_id=TENANT,source_id=source,protocol=1,root_generation=GEN,enabled=True,state='CURRENT',
        desired_revision=1,last_revision=1,last_served=0,max_text_bytes=1024,failures=0),**values)


@pytest.fixture(params=['sqlite','postgres'])
def db(request,monkeypatch):
    engine=create_engine('sqlite+pysqlite:///:memory:') if request.param=='sqlite' else request.getfixturevalue('pricing_postgres')
    monkeypatch.setattr(rm,'now',lambda:AT)
    with engine.begin() as connection:
        for metadata in (watch.metadata,driver.metadata,driver.retention.metadata,maintenance.metadata,
                rm.generation_rebuild.metadata): metadata.create_all(connection)
        for table in (rm.control,rm.ledger,rm.cells): table.create(connection,checkfirst=True)
        connection.execute(rm.control.insert().values(id=1,tenant_id=TENANT,generation=GEN,version=10,
            state='SHADOW',capture_enabled=True,baseline_complete=True,updated_at=AT))
        connection.execute(watch.policies.insert().values(**policy()))
        put(connection,'sources',1,packet('sources',status='DISCOVERED'))
        connection.execute(rm.cells.insert().values(tenant_id=TENANT,scope_type='source',scope_id=1,
            dimension='current:VERIFIED:STANDARD',metrics_json=rm.dumps(dict(objects=2,verified_objects=2,
                transferred_objects=2,delivery_accepted_objects=2))))
    yield engine
    if request.param=='sqlite': engine.dispose()


def put(connection,kind,identity,value):
    rm._upsert(connection,rm.ledger,dict(tenant_id=TENANT,entity_type=kind,entity_id=identity,
        payload_json=rm.dumps(value)),('tenant_id','entity_type','entity_id'),('payload_json',))


def current(connection):
    connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
    return rm.state(connection)


def saved(connection,source=1): return dict(watch._policy(connection,rm.state(connection),source))


def apply(connection,kind,identity,value):
    ctx=current(connection)
    old=connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id==TENANT,
        rm.ledger.c.entity_type==kind,rm.ledger.c.entity_id==identity))
    if value is None:
        connection.execute(delete(rm.ledger).where(rm.ledger.c.tenant_id==TENANT,
            rm.ledger.c.entity_type==kind,rm.ledger.c.entity_id==identity))
    else: put(connection,kind,identity,value)
    watch.notify(connection,ctx,{(kind,identity):value},{(kind,identity):old})
    connection.execute(update(rm.control).values(version=ctx['version']+1))


@pytest.mark.parametrize('counts,expected',[
    ({'objects':0},False),({'objects':2,'verified_objects':2},True),
    ({'objects':2,'transferred_objects':2,'delivery_accepted_objects':2},True),
    ({'objects':2,'transferred_objects':2,'delivery_accepted_objects':1},False),
    ({'objects':2,'delivery_accepted_objects':2},False),
    ({'objects':2,'verified_objects':1,'transferred_objects':2},False),
])
def test_exact_gate_uses_only_current_applied_source_cells(db,counts,expected):
    with db.begin() as connection:
        connection.execute(update(rm.cells).values(metrics_json=rm.dumps(counts)))
        connection.execute(rm.cells.insert().values(tenant_id=TENANT,scope_type='source',scope_id=1,
            dimension='all:DISCOVERED:GLACIER',metrics_json='{"objects":999}'))
        assert watch.complete(connection,current(connection),1) is expected
        put(connection,'sources',1,packet('sources',status='DISCOVERING'))
        assert not watch.complete(connection,current(connection),1)


def test_heartbeat_unrelated_event_and_nonpositive_measurement_do_not_invalidate(db):
    with db.begin() as connection:
        before=saved(connection)
        value=packet('sources',status='DISCOVERED')
        apply(connection,'sources',1,dict(value,last_seen_at='different',panel_version=999))
        apply(connection,'events',1,dict(kind='UNRELATED',**watch.events.encode('events',dict(kind='UNRELATED',source_id=1))))
        apply(connection,'transfer_lane_measurements',7,packet('transfer_lane_measurements',aggregate_mbps=0.))
        assert saved(connection)==before
        assert connection.execute(select(watch.broadcasts)).first() is None


def test_direct_owner_move_invalidates_only_old_and_new_enrolled_sources(db):
    with db.begin() as connection:
        connection.execute(watch.policies.insert(),[policy(2),policy(3)])
        put(connection,'objects',8,packet('objects',source_id=1))
        apply(connection,'objects',8,packet('objects',source_id=2))
        assert saved(connection,1)['state']==saved(connection,2)['state']=='DIRTY'
        assert saved(connection,3)['state']=='CURRENT'
        assert connection.execute(select(watch.broadcasts)).first() is None


def test_new_foreign_object_and_segment_wake_wave_and_queue_owners(db):
    with db.begin() as connection:
        put(connection,'waves',22,packet('waves',source_id=1))
        put(connection,'transfer_queue_items',33,packet('transfer_queue_items',source_id=1))
        apply(connection,'objects',7,packet('objects',source_id=99,wave_id=22))
        assert saved(connection)['state']=='DIRTY'
        connection.execute(update(watch.policies).values(state='CURRENT'))
        apply(connection,'transfer_lane_segments',7,packet('transfer_lane_segments',source_id=99,queue_item_id=33))
        assert saved(connection)['state']=='DIRTY'
        assert connection.scalar(select(func.count()).select_from(watch.policies))==1  # no enrollment of source99


def test_late_dependency_registration_compares_frozen_image_and_live_input_and_preserves_tombstone(db):
    generation='a'*32
    with db.begin() as connection:
        ctx=current(connection)
        watch.bind(connection,ctx,1,generation)
        frozen=packet('transfer_queue_items',source_id=99,attempts=0)
        put(connection,'transfer_queue_items',7,packet('transfer_queue_items',source_id=99,attempts=3))
        put(connection,'objects',9,packet('objects',source_id=99))
        watch.observe_lookup(connection,ctx,generation,'transfer_queue_items',{7:frozen},source=1)
        watch.observe_lookup(connection,ctx,generation,'objects',{9:None,10:None},source=1)
        assert saved(connection)['desired_revision']==ctx['version']+1
        assert connection.scalar(select(func.count()).select_from(watch.dependencies))==4  # marker plus3 actual fixedPK dependencies
        apply(connection,'objects',10,packet('objects',source_id=99))
        assert saved(connection)['state']=='DIRTY'
        assert connection.scalar(select(func.count()).select_from(watch.policies))==1


def test_reverse_lookup_has_one_shared_fanout_bound_then_uses_paged_broadcast(db,monkeypatch):
    monkeypatch.setattr(watch,'MAX_FANOUT',2)
    with db.begin() as connection:
        connection.execute(watch.policies.insert(),[policy(2),policy(3)])
        connection.execute(watch.dependencies.insert(),[dict(tenant_id=TENANT,generation=f'{n:032x}',entity_type='objects',
            entity_id=7,protocol=1,root_generation=GEN,source_id=n,input_revision=1) for n in (1,2,3)])
        apply(connection,'objects',7,packet('objects',source_id=99))
        assert saved(connection)['state']=='CURRENT'  # delta did not fan out synchronously
        assert connection.scalar(select(watch.broadcasts.c.state))=='WORKING'
        assert watch.advance(connection,current(connection),limit=1)==1
        assert saved(connection)['state']=='DIRTY' and saved(connection,2)['state']=='CURRENT'


def test_broadcast_new_revision_never_resets_active_cursor_and_eof_is_paid(db):
    with db.begin() as connection:
        connection.execute(watch.policies.insert(),[policy(2),policy(3)])
        ctx=current(connection)
        watch._broadcast(connection,ctx,11)
        assert watch._advance_broadcast(connection,ctx,dict(connection.execute(select(watch.broadcasts)).mappings().one()),1)==1
        connection.execute(update(rm.control).values(version=11))
        ctx=current(connection)
        watch._broadcast(connection,ctx,12)
        row=dict(connection.execute(select(watch.broadcasts)).mappings().one())
        assert row['cursor_id']==1 and row['target_revision']==11 and row['pending_revision']==12
        for _ in range(3):
            assert watch._advance_broadcast(connection,ctx,dict(connection.execute(select(watch.broadcasts)).mappings().one()),1)==1
        row=dict(connection.execute(select(watch.broadcasts)).mappings().one())
        assert row['cursor_id']==0 and row['target_revision']==12
        for _ in range(4): watch._advance_broadcast(connection,ctx,dict(connection.execute(select(watch.broadcasts)).mappings().one()),1)
        assert connection.scalar(select(watch.broadcasts.c.state))=='IDLE'
        assert saved(connection,3)['desired_revision']==12


def test_incomplete_subscription_waits_without_requeue_or_driver_job(db):
    with db.begin() as connection:
        connection.execute(update(watch.policies).values(state='DIRTY'))
        connection.execute(update(rm.cells).values(metrics_json='{"objects":2}'))
        assert watch.advance(connection,current(connection),limit=1)==1
        assert saved(connection)['state']=='WAITING'
        assert connection.execute(select(driver.jobs)).first() is None
        assert watch.next_due(connection,current(connection)) is None
        apply(connection,'objects',7,packet('objects',state='VERIFIED'))
        assert saved(connection)['state']=='DIRTY'


def test_input_changes_during_build_coalesce_and_completed_point_is_not_falsely_current(db):
    with db.begin() as connection:
        connection.execute(update(watch.policies).values(state='BUILDING'))
        ctx=current(connection); generation='a'*32
        watch.bind(connection,ctx,1,generation)
        apply(connection,'objects',7,packet('objects',state='VERIFIED'))
        assert saved(connection)['state']=='BUILDING'
        watch.finished(connection,current(connection),1,generation,available=True)
        row=saved(connection)
        assert row['state']=='DIRTY' and row['last_generation']==generation and row['last_revision']==1


def test_future_control_is_never_selected_or_overwritten(db):
    with db.begin() as connection:
        connection.execute(update(watch.policies).values(protocol=99,state='DIRTY'))
        before=saved(connection)
        apply(connection,'objects',7,packet('objects'))
        assert watch.next_due(connection,current(connection)) is None
        assert saved(connection)==before
        assert watch.status(connection,current(connection),1)['state']=='INCOMPATIBLE'


def test_deadline_rolls_back_paid_broadcast_page_and_its_cursor(db,monkeypatch):
    with db.begin() as connection:
        ctx=current(connection); watch._broadcast(connection,ctx,11)
        original=watch._advance_broadcast
        def expired(*args,**kwargs):
            result=original(*args,**kwargs)
            connection.info['console_projection_budget']=(connection.get_transaction(),0)
            return result
        monkeypatch.setattr(watch,'_advance_broadcast',expired)
        assert watch.advance(connection,ctx,limit=1)==1
        row=connection.execute(select(watch.broadcasts)).mappings().one()
        assert row['cursor_id']==0 and row['failures']==1
        assert saved(connection)['state']=='CURRENT'


def test_watch_configuration_requires_admission_and_never_builds_or_promotes(db,monkeypatch):
    calls=[]
    monkeypatch.setattr(driver,'_admit',lambda _c,_ctx,source:calls.append(source))
    result=watch.configure(db,2,enable=True)
    assert calls==[2] and result['enabled'] and result['state']=='DIRTY'
    with db.begin() as connection:
        assert connection.execute(select(driver.jobs)).first() is None
        maintenance.locked_control(connection)
        connection.execute(update(maintenance.control).where(maintenance.control.c.id==1).values(active=True,state='QUIESCENT'))
    with pytest.raises(rm.ProjectionUnavailable): watch.configure(db,2,enable=False)


def test_future_dependency_marker_never_gets_repaired_or_certified(db):
    with db.begin() as connection:
        ctx=current(connection); generation='a'*32
        watch.bind(connection,ctx,1,generation)
        connection.execute(update(watch.dependencies).values(protocol=99))
        before=list(connection.execute(select(watch.dependencies)))
        with pytest.raises(ValueError): watch.observe_lookup(connection,ctx,generation,'objects',{7:None},source=1)
        watch.finished(connection,ctx,1,generation,available=True)
        assert saved(connection)['state']=='DIRTY' and saved(connection)['last_generation'] is None
        assert list(connection.execute(select(watch.dependencies)))==before


def test_foreign_tombstone_and_dirty_revision_rollback_with_the_capture_transaction(db):
    with db.begin() as connection:
        ctx=current(connection); generation='a'*32
        watch.bind(connection,ctx,1,generation)
        put(connection,'objects',7,packet('objects',source_id=99))
        before=saved(connection)
        with pytest.raises(RuntimeError):
            with connection.begin_nested():
                watch.observe_lookup(connection,ctx,generation,'objects',{7:None},source=1)
                raise RuntimeError('crash after registering the dependency')
        assert saved(connection)==before
        assert connection.scalar(select(func.count()).select_from(watch.dependencies))==1


def test_subscription_and_invalidation_sql_never_read_domain_or_unbounded_source_catalog(db):
    statements=[]
    def capture(_c,_cu,sql,*_a): statements.append(' '.join(sql.lower().split()))
    event.listen(db,'before_cursor_execute',capture)
    try:
        with db.begin() as connection:
            ctx=current(connection)
            watch.complete(connection,ctx,1)
            watch._broadcast(connection,ctx,11)
            watch.advance(connection,ctx,limit=1)
            watch.bind(connection,ctx,1,'a'*32)
            watch.observe_lookup(connection,ctx,'a'*32,'objects',{7:None},source=1)
    finally: event.remove(db,'before_cursor_execute',capture)
    import re
    assert not any(re.search(r'\b(?:from|join)\s+(?:sources|objects|waves|tasks|transfer_queue_items|transfer_dispatch_batches)\b',s)
        for s in statements)
    assert all(' limit ' in s or 'source_id =' in s or 'entity_id in' in s or 'generation =' in s
        or (' from console_source_completion_broadcasts where console_source_completion_broadcasts.tenant_id =' in s)
        or 'console_read_control' in s for s in statements if s.startswith('select ') and 'console_source_completion' in s)


def test_watch_and_dependency_seeks_use_natural_indexes_with_ten_thousand_unrelated_controls(db):
    if db.dialect.name!='postgresql': pytest.skip('PostgreSQL EXPLAIN only')
    with db.begin() as connection:
        ctx=current(connection)
        connection.execute(update(watch.policies).values(state='DIRTY'))
        connection.execute(watch.policies.insert(),[policy(n,protocol=99,state='DIRTY') for n in range(1000,11000)])
        connection.execute(watch.dependencies.insert(),[dict(tenant_id=TENANT,generation=f'{n:032x}',entity_type='objects',
            entity_id=n,protocol=99,root_generation=GEN,source_id=n,input_revision=1) for n in range(1000,11000)])
        connection.execute(text('ANALYZE console_source_completion_watches'))
        connection.execute(text('ANALYZE console_source_completion_dependencies'))
        for query,index in [(watch._next_query(ctx).order_by(watch.policies.c.last_served,watch.policies.c.source_id).limit(1),
                'ix_source_completion_watch_due'),(watch._reverse_query(ctx,[('objects',7)]),'ix_source_completion_dependency_reverse')]:
            plan='\n'.join(connection.exec_driver_sql('EXPLAIN '+str(query.compile(connection,
                compile_kwargs={'literal_binds':True}))).scalars())
            assert index in plan and 'Seq Scan' not in plan,plan


def test_unknown_dependency_protocol_invalidates_conservatively_without_overwriting_it(db):
    with db.begin() as connection:
        connection.execute(watch.dependencies.insert().values(tenant_id=TENANT,generation='a'*32,entity_type='objects',
            entity_id=7,protocol=99,root_generation=GEN,source_id=1,input_revision=1))
        before=list(connection.execute(select(watch.dependencies)))
        apply(connection,'objects',7,packet('objects',source_id=99))
        assert connection.scalar(select(watch.broadcasts.c.state))=='WORKING'
        assert list(connection.execute(select(watch.dependencies)))==before


def test_manual_incomplete_document_cannot_replace_subscription_last_complete_point(db):
    with db.begin() as connection:
        ctx=current(connection)
        connection.execute(update(watch.policies).values(last_generation='c'*32))
        watch.bind(connection,ctx,1,'a'*32)
        watch.finished(connection,ctx,1,'a'*32,available=False)
        row=saved(connection)
        assert row['last_generation']=='c'*32 and row['last_revision']==1 and row['state']=='WAITING'


def test_unavailable_document_with_newer_inputs_is_rechecked_without_losing_the_change(db):
    with db.begin() as connection:
        ctx=current(connection); watch.bind(connection,ctx,1,'a'*32)
        apply(connection,'objects',7,packet('objects',state='VERIFIED'))
        watch.finished(connection,current(connection),1,'a'*32,available=False)
        assert saved(connection)['state']=='DIRTY'


def test_direct_and_reverse_owners_share_one_fanout_allowance(db,monkeypatch):
    monkeypatch.setattr(watch,'MAX_FANOUT',2)
    with db.begin() as connection:
        connection.execute(watch.policies.insert(),[policy(2),policy(3)])
        connection.execute(watch.dependencies.insert(),[dict(tenant_id=TENANT,generation=f'{n:032x}',entity_type='objects',
            entity_id=7,protocol=1,root_generation=GEN,source_id=n,input_revision=1) for n in (2,3)])
        apply(connection,'objects',7,packet('objects',source_id=1))
        assert connection.scalar(select(watch.broadcasts.c.state))=='WORKING'
        assert all(saved(connection,n)['state']=='CURRENT' for n in (1,2,3))


def test_cancelled_subscription_never_resumes_from_an_input_heartbeat(db,monkeypatch):
    with db.begin() as connection:
        watch.held(connection,current(connection),1,'MANUAL_CANCELLATION')
        apply(connection,'objects',7,packet('objects',state='VERIFIED'))
        assert saved(connection)['state']=='BLOCKED'
        assert watch.next_due(connection,current(connection)) is None
    monkeypatch.setattr(driver,'_admit',lambda *_a:None)
    assert watch.configure(db,1,enable=True)['state']=='DIRTY'


@pytest.mark.parametrize('action',['watch-source-completion','unwatch-source-completion'])
@pytest.mark.parametrize('args',[[],['--source-id','1'],['--confirm','--source-id','1','--all'],
    ['--confirm','--source-id','1','--scope-id','1'],['--confirm','--source-id','0']])
def test_cli_requires_exact_source_and_confirmation(action,args,monkeypatch):
    monkeypatch.setattr(watch,'configure',lambda *_a,**_kw:pytest.fail('Invalid CLI must not write'))
    monkeypatch.setattr(sys,'argv',['console-read-models.py',action,*args])
    with pytest.raises(SystemExit) as error: runpy.run_path('scripts/console-read-models.py')['main']()
    assert error.value.code==2


@pytest.mark.parametrize('action,enabled,extra',[
    ('watch-source-completion',True,['--max-text-bytes','24']),('unwatch-source-completion',False,[])])
def test_cli_dispatches_exact_source_and_admission_without_root_work(action,enabled,extra,monkeypatch):
    calls=[]; sentinel=object()
    monkeypatch.setattr(main,'engine',sentinel)
    monkeypatch.setattr(watch,'configure',lambda engine,source,**kw:calls.append((engine,source,kw)) or dict(state='DIRTY'))
    monkeypatch.setattr(sys,'argv',['console-read-models.py',action,'--source-id','7','--confirm',*extra])
    assert runpy.run_path('scripts/console-read-models.py')['main']()==0
    assert calls==[(sentinel,7,dict(enable=enabled,max_text_bytes=24 if enabled else None))]


def test_known_input_failure_has_backoff_then_quarantine_without_retrying_on_new_input(db,monkeypatch):
    clock=[AT]
    monkeypatch.setattr(rm,'now',lambda:clock[0])
    def invalid(*_a): raise ValueError('bounded bad input')
    monkeypatch.setattr(watch,'complete',invalid)
    with db.begin() as connection:
        connection.execute(update(watch.policies).values(state='DIRTY'))
        for n in range(1,4):
            assert watch.advance(connection,current(connection),limit=1)==1
            row=saved(connection)
            assert row['failures']==n and row['last_generation'] is None
            if n<3:
                assert row['state']=='DIRTY' and watch.next_due(connection,current(connection)) is None
                clock[0]+=timedelta(seconds=31)
            else: assert row['state']=='BLOCKED'
        apply(connection,'objects',7,packet('objects',state='VERIFIED'))
        assert saved(connection)['state']=='BLOCKED'
        assert watch.next_due(connection,current(connection)) is None


def test_cancel_before_first_root_turn_holds_subscription_even_without_driver_job(db):
    result=driver.cancel(db,1)
    assert result['state']=='NOT_REQUESTED' and result['subscription']['state']=='BLOCKED'
    with db.connect() as connection: assert watch.next_due(connection,rm.state(connection)) is None
