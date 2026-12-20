"""Scheduler primitives; full DTO/apply behavior has separate real Root tests."""
from contextlib import contextmanager
import json

import pytest
from sqlalchemy import select,text,update
from sqlalchemy.exc import DBAPIError

from app import console_read_models as rm
from app import console_source_raw_epochs as raw
from app import console_source_raw_replay as replay
from test_console_source_raw_epochs import model as native_model,admitted,pricing_postgres,AT


@pytest.fixture
def scheduler(native_model):
    engine,tables=native_model
    with engine.begin() as connection:
        rm.metadata.create_all(connection)
        rm.scopes.metadata.create_all(connection)
        rm.generation_rebuild.metadata.create_all(connection)
        connection.execute(rm.control.insert().values(id=1,tenant_id='raw-scheduler',capture_tenant_id='raw-scheduler',
            generation='a'*32,version=3,state='SHADOW',capture_enabled=True,baseline_complete=True,updated_at=AT))
    return engine,tables


@contextmanager
def root(engine):
    with admitted(engine) as connection:
        assert rm._lock(connection)
        yield connection,rm.state(connection)


def two_signals(scheduler):
    engine,tables=scheduler
    with engine.begin() as connection:
        connection.execute(tables['objects'].update().where(tables['objects'].c.id==2).values(size_bytes=21))
    with engine.begin() as connection:
        connection.execute(tables['objects'].update().where(tables['objects'].c.id==1).values(size_bytes=11))


@pytest.mark.parametrize('version,expected',[(3,False),(7,True),(11,False),(15,True),(16,False)])
def test_one_entity_raw_turn_leaves_alternate_financial_reservations_and_candidates_untouched(scheduler,version,expected):
    from app import console_generation_context as context
    engine,_=scheduler
    with root(engine) as (connection,current):
        current=dict(current,version=version)
        assert replay.one_entity_turn(connection,current) is expected
        with context.candidate():assert not replay.one_entity_turn(connection,current)


def fetch_owner(engine,source,*,limit=1,turns=8):
    """Directory probes are paid too; Source0 may be the first empty turn."""
    for _ in range(turns):
        with root(engine) as (connection,current):
            inputs=replay.fetch(connection,current,limit)
            assert len(inputs['work'])+inputs['overhead']<=limit
            if any(row['source_id']==source for row in inputs['receipts']):return inputs
    pytest.fail('Source did not receive a bounded directory turn')


@pytest.mark.parametrize('mode', ['idle', 'normal', 'canonical', 'raw', 'single'])
def test_private_recovery_donates_only_idle_even_turns(scheduler, monkeypatch, mode):
    engine, _ = scheduler
    if mode == 'raw':
        two_signals(scheduler)
    calls = []
    def advance(connection, current, *, limit):
        calls.append(limit)
        return dict(used=limit, active=True)
    monkeypatch.setattr(replay.closure, 'pending', lambda *_: True)
    monkeypatch.setattr(replay.closure, 'advance', advance)
    with root(engine) as (connection, current):
        if mode == 'canonical':
            connection.execute(rm.changes.insert().values(tenant_id=current['tenant_id'],
                entity_type='objects', entity_id=1, queued_at=AT, changed_at=AT, bootstrap=False))
        limit = 1 if mode == 'single' else 12
        inputs = replay.fetch(connection, dict(current, version=4), limit,
                              flight_handoff=mode != 'normal')
        assert calls == ([3] if mode == 'idle' else [])
        assert len(inputs['work']) + inputs['overhead'] <= limit
        if mode == 'canonical':
            assert inputs['selected']
        if mode == 'raw':
            assert inputs['receipts']


def test_locked_hot_source_does_not_hide_cold_source_selection(scheduler):
    engine,tables=scheduler
    two_signals(scheduler)
    with engine.connect() as writer:
        transaction=writer.begin()
        try:
            writer.execute(tables['objects'].update().where(tables['objects'].c.id==2).values(size_bytes=22))
            inputs=fetch_owner(engine,1)
            assert [row['source_id'] for row in inputs['receipts']]==[1]
        finally:transaction.rollback()


@pytest.mark.parametrize('field,value',[('protocol',99),('protocol',1),('tracking','f'*32),('schedule_state','FUTURE')])
def test_future_signal_is_untouched_and_does_not_hide_other_source(scheduler,field,value):
    engine,_=scheduler
    two_signals(scheduler)
    with engine.begin() as connection:
        connection.execute(update(raw.changes).where(raw.changes.c.source_id==2).values({field:value}))
        saved=dict(connection.execute(select(raw.changes).where(raw.changes.c.source_id==2)).mappings().one())
    inputs=fetch_owner(engine,1)
    assert [row['source_id'] for row in inputs['receipts']]==[1]
    with engine.connect() as connection:
        assert dict(connection.execute(select(raw.changes).where(raw.changes.c.source_id==2)).mappings().one())==saved


def test_bad_receipt_is_quarantined_in_paid_turn_then_cold_source_can_be_selected(scheduler):
    engine,_=scheduler
    two_signals(scheduler)
    with engine.begin() as connection:
        connection.execute(update(raw.changes).where(raw.changes.c.source_id==2).values(cookie='z'*32))
    selected=[]
    for _ in range(4):
        with root(engine) as (connection,current):
            inputs=replay.fetch(connection,current,1)
            assert len(inputs['work'])+inputs['overhead']<=1
            selected.extend(row['source_id'] for row in inputs['receipts'])
    assert 1 in selected
    with engine.connect() as connection:
        row=connection.execute(select(raw.changes).where(raw.changes.c.source_id==2)).mappings().one()
        assert row['cookie']=='z'*32 and row['schedule_state']=='HELD'
        assert raw.pending(connection,2)


def test_bad_source_epoch_does_not_rollback_other_source_receipts(scheduler):
    engine,tables=scheduler
    two_signals(scheduler)
    with engine.begin() as connection:
        connection.execute(update(raw.epochs).where(raw.epochs.c.source_id==2).values(protocol=99))
    with root(engine) as (connection,current):
        inputs=replay.fetch(connection,current,12)
        consumed=[(row['entity_type'],row['entity_id']) for row in inputs['work']]
        assert {row['source_id'] for row in inputs['receipts']}=={1,2}
        # Explicit tiny fixture effect before ACK, not the production packet
        # codec or a claim that this primitive test exercises all Root syncs.
        for kind,identity in consumed:
            size=connection.scalar(select(tables[kind].c.size_bytes).where(tables[kind].c.id==identity))
            connection.execute(rm.ledger.insert().values(tenant_id=current['tenant_id'],entity_type=kind,
                entity_id=identity,payload_json=json.dumps({'fixture_size':size})))
        assert replay.acknowledge(connection,current,inputs,consumed)==1
        assert inputs['held']==1
    with engine.connect() as connection:
        assert not raw.pending(connection,1) and raw.pending(connection,2)
        assert connection.scalar(select(raw.epochs.c.protocol).where(raw.epochs.c.source_id==2))==99


def test_quarantined_native_update_rejoins_tail_and_stale_release_cannot_reset_it(scheduler):
    engine,tables=scheduler
    two_signals(scheduler)
    with root(engine) as (connection,current):
        old=raw.change_page(connection,2,limit=1)
        assert raw.hold(connection,old,reason='ACK_UNAVAILABLE')==1
        held=[dict(connection.execute(select(raw.changes).where(raw.changes.c.source_id==2)).mappings().one())]
        cold=connection.scalar(select(raw.changes.c.queue_seq).where(raw.changes.c.source_id==1))
    with engine.begin() as connection:
        connection.execute(tables['objects'].update().where(tables['objects'].c.id==2).values(size_bytes=22))
    with root(engine) as (connection,current):
        fresh=dict(connection.execute(select(raw.changes).where(raw.changes.c.source_id==2)).mappings().one())
        assert fresh['schedule_state']=='READY' and fresh['hold_reason'] is None
        assert fresh['cookie']!=held[0]['cookie'] and fresh['queue_seq']>cold
        assert raw.release_held(connection,held)['released']==0
        assert dict(connection.execute(select(raw.changes).where(raw.changes.c.source_id==2)).mappings().one())==fresh
    assert [row['source_id'] for row in fetch_owner(engine,1)['receipts']]==[1]


def test_explicit_release_is_not_apply_and_cannot_clear_pending_or_reuse_a_receipt(scheduler):
    engine,_=scheduler
    two_signals(scheduler)
    with root(engine) as (connection,current):
        old=raw.change_page(connection,2,limit=1)
        assert raw.hold(connection,old,reason='ACK_UNAVAILABLE')==1
        held=[dict(connection.execute(select(raw.changes).where(raw.changes.c.source_id==2)).mappings().one())]
        with pytest.raises(raw.Unavailable,match='HELD_NOT_APPLIED'):raw.acknowledge(connection,held)
        before=connection.scalar(select(raw.epochs.c.cookie).where(raw.epochs.c.source_id==2))
        assert raw.release_held(connection,held)['released']==1
        fresh=dict(connection.execute(select(raw.changes).where(raw.changes.c.source_id==2)).mappings().one())
        assert fresh['queue_seq']>old[0]['queue_seq'] and fresh['schedule_state']=='READY'
        assert raw.acknowledge(connection,old)['acknowledged']==0
        assert raw.pending(connection,2)
        assert connection.scalar(select(raw.epochs.c.cookie).where(raw.epochs.c.source_id==2))==before


def test_release_page_rolls_back_if_any_scope_is_incompatible(scheduler):
    engine,_=scheduler
    two_signals(scheduler)
    with root(engine) as (connection,current):
        page=raw.change_page(connection,1)+raw.change_page(connection,2)
        raw.hold(connection,page,reason='ACK_UNAVAILABLE')
        held=[dict(row) for row in connection.execute(select(raw.changes)).mappings()]
        connection.execute(update(raw.epochs).where(raw.epochs.c.source_id==2).values(protocol=99))
        with pytest.raises(raw.Unavailable,match='SOURCE_INCOMPATIBLE'):raw.release_held(connection,held)
        assert [dict(row) for row in connection.execute(select(raw.changes)).mappings()]==held


def test_bad_body_is_not_coerced_by_explicit_release_and_quarantine_rolls_back(scheduler):
    engine,_=scheduler
    two_signals(scheduler)
    with engine.begin() as connection:
        connection.execute(update(raw.changes).where(raw.changes.c.source_id==2).values(cookie='z'*32))
    with pytest.raises(RuntimeError,match='rollback quarantine'):
        with root(engine) as (connection,current):
            assert replay.fetch(connection,current,12)['held']==1
            raise RuntimeError('rollback quarantine')
    with engine.connect() as connection:
        row=connection.execute(select(raw.changes).where(raw.changes.c.source_id==2)).mappings().one()
        assert row['schedule_state']=='READY' and row['hold_reason'] is None
    with root(engine) as (connection,current):
        assert replay.fetch(connection,current,12)['held']==1
        held=dict(connection.execute(select(raw.changes).where(raw.changes.c.source_id==2)).mappings().one())
        with pytest.raises(raw.Unavailable):raw.release_held(connection,[held])
        assert dict(connection.execute(select(raw.changes).where(raw.changes.c.source_id==2)).mappings().one())==held


def test_global_held_settings_still_invalidate_every_source(scheduler):
    engine,tables=scheduler
    with engine.begin() as connection:
        connection.execute(tables['runtime_settings'].update().where(tables['runtime_settings'].c.id==1).values(max_throughput_mbps=0))
        connection.execute(update(raw.changes).where(raw.changes.c.source_id==0).values(cookie='z'*32))
    with root(engine) as (connection,current):
        assert replay.fetch(connection,current,1)['held']==1
        for source in (1,2):
            assert raw.pending(connection,source)
            with pytest.raises(raw.Unavailable,match='RAW_EPOCH_PENDING'):raw.snapshot(connection,source)


def test_control_v1_requires_explicit_rebuild_and_is_never_relabelled(scheduler):
    engine,_=scheduler
    with engine.begin() as connection:connection.execute(update(raw.control).values(protocol=1))
    with root(engine) as (connection,current):
        saved=dict(connection.execute(select(raw.control)).mappings().one())
        with pytest.raises(raw.Unavailable):raw.prepare(connection)
        with pytest.raises(raw.Unavailable):raw.install(connection)
        assert dict(connection.execute(select(raw.control)).mappings().one())==saved
        assert replay.fetch(connection,current,1)['receipts']==[]


@pytest.mark.parametrize('field,value',[('schedule_state','FUTURE'),('hold_reason','FUTURE_REASON')])
def test_native_writer_does_not_overwrite_unknown_scheduling_contract(scheduler,field,value):
    engine,tables=scheduler
    two_signals(scheduler)
    with engine.begin() as connection:
        connection.execute(update(raw.changes).where(raw.changes.c.source_id==2).values({field:value}))
        saved=dict(connection.execute(select(raw.changes).where(raw.changes.c.source_id==2)).mappings().one())
    with pytest.raises(DBAPIError) as failure:
        with engine.begin() as connection:
            connection.execute(tables['objects'].update().where(tables['objects'].c.id==2).values(size_bytes=22))
    assert getattr(failure.value.orig,'sqlstate',None)=='55000'
    with engine.connect() as connection:
        assert dict(connection.execute(select(raw.changes).where(raw.changes.c.source_id==2)).mappings().one())==saved
        assert connection.scalar(select(tables['objects'].c.size_bytes).where(tables['objects'].c.id==2))==21


@pytest.mark.parametrize('category',['future','held'])
def test_root_page_has_natural_index_prefix_with_twenty_thousand_unrelated_signals(scheduler,category):
    engine,tables=scheduler
    with engine.begin() as connection:
        tracking=raw._read_control(connection)['tracking']
        connection.execute(raw.changes.insert(),[dict(source_id=2,kind='objects',identity_id=identity,
            protocol=99 if category=='future' else raw.VERSION,tracking=tracking,cookie='a'*32,
            schedule_state='READY' if category=='future' else 'HELD',
            hold_reason=None if category=='future' else 'ACK_UNAVAILABLE') for identity in range(1000,21000)])
        connection.execute(tables['objects'].update().where(tables['objects'].c.id==1).values(size_bytes=11))
        connection.execute(text('ANALYZE console_source_raw_changes'))
    with root(engine) as (connection,current):
        # Select the cold source within a finite number of directory probes.
        # Capture its actual bounded candidate/PK SQL, not a synthetic query.
        observed=[]
        from sqlalchemy import event
        def record(_c,_cu,statement,parameters,*_a):
            if ' from console_source_raw_changes ' in ' '.join(statement.lower().split()):observed.append((statement,parameters))
        event.listen(connection,'before_cursor_execute',record)
        try:inputs=replay.fetch(connection,current,8)
        finally:event.remove(connection,'before_cursor_execute',record)
        assert [row['source_id'] for row in inputs['receipts']]==[1]
        matching=[(sql,params) for sql,params in observed if ' FOR UPDATE' in sql]
        assert len(matching)==1
        statement,parameters=matching[0]
        plan=connection.exec_driver_sql('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+statement,parameters).scalar()[0]['Plan']
        def nodes(value):
            yield value
            for child in value.get('Plans',[]):yield from nodes(child)
        kinds=[node['Node Type'] for node in nodes(plan)]
        assert kinds==['Limit','LockRows','Index Scan'],kinds
        assert plan['Actual Rows']==1 and plan['Shared Hit Blocks']<20
        assert all(node.get('Rows Removed by Filter',0)==0 for node in nodes(plan))


def test_only_one_locked_candidate_is_examined_then_another_source_gets_its_turn(scheduler):
    engine,tables=scheduler
    with root(engine) as (connection,current):
        replay.fetch(connection,current,8)  # prime service order0,1; source2 is next
    with engine.begin() as connection:
        tracking=raw._read_control(connection)['tracking']
        connection.execute(raw.changes.insert(),[dict(source_id=2,kind='objects',identity_id=identity,
            protocol=raw.VERSION,tracking=tracking,cookie='a'*32) for identity in range(1000,2000)])
        connection.execute(tables['objects'].update().where(tables['objects'].c.id==1).values(size_bytes=11))
    with engine.connect() as writer:
        transaction=writer.begin()
        try:
            writer.execute(update(raw.changes).where(raw.changes.c.source_id==2).values(cookie='b'*32))
            with root(engine) as (connection,current):
                queries=[]
                from sqlalchemy import event
                def record(_c,_cu,statement,*_a):
                    if ' from console_source_raw_changes ' in ' '.join(statement.lower().split()):queries.append(statement)
                event.listen(connection,'before_cursor_execute',record)
                try:inputs=replay.fetch(connection,current,1)
                finally:event.remove(connection,'before_cursor_execute',record)
                assert inputs['receipts']==[] and inputs['overhead']==1
                assert len(queries)==3 and sum('FOR UPDATE' in sql for sql in queries)==1
                directory=connection.execute(select(raw.directories).where(raw.directories.c.source_id==2)).mappings().one()
                scan=raw.scan_state(directory['scan_json'])
                assert scan['after'][0]<scan['ceiling'][0]
            assert [row['source_id'] for row in fetch_owner(engine,1)['receipts']]==[1]
        finally:transaction.rollback()


def test_directory_service_lock_never_serializes_operational_writes(scheduler):
    engine,tables=scheduler
    with engine.connect() as service:
        transaction=service.begin()
        try:
            service.execute(update(raw.directories).where(raw.directories.c.source_id==2).values(last_served=7))
            with engine.begin() as writer:
                writer.execute(text("SET LOCAL statement_timeout='2s'"))
                writer.execute(tables['objects'].update().where(tables['objects'].c.id==2).values(size_bytes=22))
            # Commit must happen BEFORE releasing the directory lock above.
            with engine.connect() as connection:
                assert connection.scalar(select(tables['objects'].c.size_bytes).where(tables['objects'].c.id==2))==22
        finally:transaction.rollback()


@pytest.mark.parametrize('scan',['{"after":[],"ceiling":[]}',
    '{"after":null,"ceiling":[1,"\\ud800",1]}',
    '{"after":null,"ceiling":[1,"\\u0000",1]}'])
def test_bad_cursor_blocks_only_its_owned_directory_and_preserves_original_body(scheduler,scan):
    engine,_=scheduler
    two_signals(scheduler)
    with engine.begin() as connection:
        connection.execute(update(raw.directories).where(raw.directories.c.source_id==2).values(scan_json=scan))
    with root(engine) as (connection,current):
        inputs=replay.fetch(connection,current,12)
        assert [row['source_id'] for row in inputs['receipts']]==[1]
    with engine.connect() as connection:
        row=connection.execute(select(raw.directories).where(raw.directories.c.source_id==2)).mappings().one()
        assert row['state']=='BLOCKED' and row['scan_json']==scan and row['error_code']=='DIRECTORY_INCOMPATIBLE'
        with pytest.raises(raw.Unavailable,match='DIRECTORY_UNAVAILABLE'):raw.snapshot(connection,2)


def test_finite_cycle_revisits_late_lower_commit_after_a_higher_signal_was_applied(scheduler):
    engine,tables=scheduler
    with engine.connect() as early:
        transaction=early.begin()
        try:
            early.execute(tables['objects'].insert().values(id=3,source_id=1,wave_id=11,size_bytes=3))
            with engine.begin() as later:
                later.execute(tables['objects'].insert().values(id=4,source_id=1,wave_id=11,size_bytes=4))
            with root(engine) as (connection,current):
                inputs=replay.fetch(connection,current,8)
                assert [row['identity_id'] for row in inputs['receipts']]==[4]
                sequence=inputs['receipts'][0]['queue_seq']
                # Known original fixture observation, followed by the kernel
                # receipt primitive; full DTO proof is in the real Root suite.
                assert connection.scalar(select(tables['objects'].c.size_bytes).where(tables['objects'].c.id==4))==4
                assert raw.acknowledge(connection,inputs['receipts'])['acknowledged']==1
            transaction.commit()
        finally:
            if transaction.is_active:transaction.rollback()
    inputs=fetch_owner(engine,1)
    assert [row['identity_id'] for row in inputs['receipts']]==[3]
    assert inputs['receipts'][0]['queue_seq']<sequence


def test_new_arrivals_cannot_extend_a_cycle_or_hide_an_older_locked_candidate_forever(scheduler):
    engine,tables=scheduler
    with engine.begin() as connection:
        connection.execute(tables['objects'].update().where(tables['objects'].c.id==1).values(size_bytes=11))
        connection.execute(tables['objects'].insert().values(id=3,source_id=1,wave_id=11,size_bytes=3))
    # Empty source0 first, then exactly the first source1 candidate. Do not
    # ACK it: a native mutation can change its token behind the paid cursor.
    first=fetch_owner(engine,1)
    assert [row['identity_id'] for row in first['receipts']]==[1]
    with engine.begin() as connection:
        connection.execute(tables['objects'].update().where(tables['objects'].c.id==1).values(size_bytes=12))
        connection.execute(tables['objects'].insert().values(id=4,source_id=1,wave_id=11,size_bytes=4))
    following=fetch_owner(engine,1)
    assert [row['identity_id'] for row in following['receipts']]==[3]
    with engine.connect() as connection:
        directory=connection.execute(select(raw.directories).where(raw.directories.c.source_id==1)).mappings().one()
        assert raw.scan_state(directory['scan_json'])=={}
    next_cycle=fetch_owner(engine,1)
    assert [row['identity_id'] for row in next_cycle['receipts']]==[1]
    assert next_cycle['receipts'][0]['cookie']!=first['receipts'][0]['cookie']


def test_old_repeatable_read_writer_cannot_silently_miss_a_new_source_directory(scheduler):
    engine,tables=scheduler
    with engine.connect().execution_options(isolation_level='REPEATABLE READ') as writer:
        transaction=writer.begin()
        try:
            assert writer.scalar(select(tables['objects'].c.size_bytes).where(tables['objects'].c.id==2))==20
            assert writer.execute(select(raw.directories).where(raw.directories.c.source_id==3)).first() is None
            with root(engine) as (connection,_current):raw.prime_sources(connection,[3])
            with pytest.raises(DBAPIError) as failure:
                writer.execute(tables['objects'].update().where(tables['objects'].c.id==2).values(source_id=3))
            assert getattr(failure.value.orig,'sqlstate',None)=='40001'
        finally:transaction.rollback()
    with engine.connect() as connection:
        assert connection.scalar(select(tables['objects'].c.source_id).where(tables['objects'].c.id==2))==2
        assert not raw.pending(connection,2)


@pytest.mark.parametrize('field,value',[('queue_seq',0),('kind',''),('hold_reason','FUTURE_REASON')])
def test_structurally_unknown_receipt_blocks_only_its_directory_without_rewriting_body(scheduler,field,value):
    engine,_=scheduler
    two_signals(scheduler)
    with engine.begin() as connection:
        connection.execute(update(raw.changes).where(raw.changes.c.source_id==2).values({field:value}))
        saved=dict(connection.execute(select(raw.changes).where(raw.changes.c.source_id==2)).mappings().one())
    with root(engine) as (connection,current):
        inputs=replay.fetch(connection,current,12)
        assert [row['source_id'] for row in inputs['receipts']]==[1]
        assert len(inputs['work'])+inputs['overhead']<=12
    with engine.connect() as connection:
        assert dict(connection.execute(select(raw.changes).where(raw.changes.c.source_id==2)).mappings().one())==saved
        directory=connection.execute(select(raw.directories).where(raw.directories.c.source_id==2)).mappings().one()
        assert directory['state']=='BLOCKED' and directory['error_code']=='RECEIPT_INCOMPATIBLE'
