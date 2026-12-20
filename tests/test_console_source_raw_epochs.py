"""Staged raw epoch kernel on the isolated local PostgreSQL fixture only."""
from contextlib import contextmanager
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from queue import Queue
import time

import pytest
from sqlalchemy import Column, MetaData, Table, create_engine, event, func, inspect, select, text, update
from sqlalchemy.exc import DBAPIError

from app import main
from app import console_source_raw_epochs as raw
from test_cost_pricing_reads_postgres import pricing_postgres

AT=datetime(2026,12,5,tzinfo=timezone.utc)


@contextmanager
def admitted(engine,seconds=30):
    with engine.begin() as connection:
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+seconds)
        yield connection


@pytest.fixture
def model(pricing_postgres,request):
    engine=pricing_postgres
    metadata=MetaData()
    for kind,fields in raw.TRACKED.items():
        original=main.Base.metadata.tables[kind]
        Table(kind,metadata,*(Column(name,original.c[name].type,primary_key=name=='id') for name in ('id',*fields)))
    tables=metadata.tables
    with engine.begin() as connection:
        metadata.create_all(connection)
        connection.execute(tables['sources'].insert(),[dict(id=1,status='DISCOVERED'),dict(id=2,status='DISCOVERED')])
        connection.execute(tables['runtime_settings'].insert().values(id=1,max_throughput_mbps=1500,
            continuous_transfer_min_marginal_gain_mbps=5))
        connection.execute(tables['waves'].insert(),[dict(id=11,source_id=1,restore_tier='BULK'),
            dict(id=22,source_id=2,restore_tier='BULK')])
        connection.execute(tables['objects'].insert(),[dict(id=1,source_id=1,wave_id=11,size_bytes=10,state='VERIFIED',
            is_current_revision=True),dict(id=2,source_id=2,wave_id=22,size_bytes=20,state='VERIFIED',is_current_revision=True)])
        connection.execute(tables['transfer_queue_items'].insert(),[dict(id=101,source_id=1,wave_id=11,object_id=1),
            dict(id=202,source_id=2,wave_id=22,object_id=2)])
    with admitted(engine) as connection:
        raw.prepare(connection,fanout_limit=getattr(request,'param',raw.DEFAULT_FANOUT))
        raw.prime_groups(connection,[('wave-objects',11),('wave-objects',22),('queue-segments',101),('queue-segments',202)])
        raw.install(connection)
        raw.enroll(connection,1,[]);raw.enroll(connection,2,[])
    return engine,tables


def stamp(engine,source=1):
    with engine.connect() as connection:return raw.snapshot(connection,source)


def acknowledge_fixture(engine,source):
    """Known fixture rows only. NOT application projection integration."""
    with admitted(engine) as connection:
        page=raw.change_page(connection,source)
        return raw.acknowledge(connection,page)


def test_explicit_kernel_tracks_owner_writes_before_any_root_consumption(model):
    engine,tables=model
    before=stamp(engine)
    other=stamp(engine,2)
    with engine.begin() as connection:
        connection.execute(tables['objects'].update().where(tables['objects'].c.id==1).values(size_bytes=11))
    with engine.connect() as connection:
        assert not raw.unchanged(connection,before)
        assert raw.unchanged(connection,other)
        assert raw.ready(connection)


def test_pending_and_admission_each_use_one_statement_and_recheck_live_state(model):
    engine,tables=model
    with admitted(engine,seconds=5) as connection:
        statements=[]
        event.listen(connection,'before_cursor_execute',
            lambda _c,_cur,sql,*args:statements.append(sql))
        raw._admitted(connection)
        assert len(statements)==1
        assert connection.scalar(text('SHOW lock_timeout'))=='10ms'
        timeout=connection.scalar(text("SELECT setting::int FROM pg_settings WHERE name='statement_timeout'"))
        assert 0<timeout<=5000
        def pending(source):
            statements.clear()
            result=raw.pending(connection,source)
            assert len(statements)==1 and statements[0].count('EXISTS')==2
            return result
        assert not pending(1)
        with engine.begin() as writer:
            writer.execute(tables['objects'].update().where(tables['objects'].c.id==2).values(size_bytes=21))
        assert pending(2) and not pending(1)
        with engine.begin() as writer:
            writer.execute(tables['runtime_settings'].update().values(max_throughput_mbps=42))
        assert pending(1)


def test_ready_checks_triggers_in_one_catalog_query(model):
    engine,_=model
    trigger_queries=[]
    def count_trigger_queries(_connection,_cursor,statement,_parameters,_context,_many):
        if 'FROM pg_trigger t' in statement and 'JOIN pg_class c' in statement:
            trigger_queries.append(statement)
    event.listen(engine,'before_cursor_execute',count_trigger_queries)
    try:
        with engine.connect() as connection:
            assert raw.ready(connection)
    finally:
        event.remove(engine,'before_cursor_execute',count_trigger_queries)
    assert len(trigger_queries)==1


@pytest.mark.parametrize('table', [raw.control,raw.keys,raw.epochs,raw.changes,raw.directories], ids=lambda table:table.name)
def test_ready_rejects_each_missing_metadata_table(model,table):
    engine,_=model
    with engine.begin() as connection:
        savepoint=connection.begin_nested()
        try:
            connection.execute(text(f'DROP TABLE "{table.name}" CASCADE'))
            assert not raw.ready(connection)
        finally:
            savepoint.rollback()
        assert raw.ready(connection)


def test_missing_foreign_key_subscription_notifies_on_late_low_id_insert(model):
    engine,tables=model
    with admitted(engine) as connection:raw.enroll(connection,1,[('objects',3)])
    before=stamp(engine)
    with engine.begin() as connection:
        connection.execute(tables['objects'].insert().values(id=3,source_id=2,wave_id=22,size_bytes=5))
    with engine.connect() as connection:assert not raw.unchanged(connection,before)


def test_new_foreign_object_in_wave_notifies_group_subscriber(model):
    engine,tables=model
    with admitted(engine) as connection:raw.enroll(connection,1,[('wave-objects',11)])
    before=stamp(engine)
    with engine.begin() as connection:
        connection.execute(tables['objects'].insert().values(id=4,source_id=2,wave_id=11,size_bytes=5))
    with engine.connect() as connection:assert not raw.unchanged(connection,before)


def test_new_foreign_segment_on_own_queue_notifies_group_subscriber(model):
    engine,tables=model
    with admitted(engine) as connection:raw.enroll(connection,1,[('queue-segments',101)])
    before=stamp(engine)
    with engine.begin() as connection:
        connection.execute(tables['transfer_lane_segments'].insert().values(id=4,source_id=2,wave_id=22,
            queue_item_id=101,started_at=AT,completed_at=AT+timedelta(seconds=2),bytes_transferred=5))
    with engine.connect() as connection:assert not raw.unchanged(connection,before)


def test_unsupported_engine_fails_before_installing_metadata():
    engine=create_engine('sqlite+pysqlite:///:memory:')
    try:
        with admitted(engine) as connection:
            with pytest.raises(raw.Unavailable,match='ENGINE_UNSUPPORTED'):raw.prepare(connection)
            assert not raw.ready(connection)
            assert inspect(connection).get_table_names()==[]
    finally:engine.dispose()


@pytest.mark.parametrize('kind',sorted(raw.TRACKED))
def test_each_original_contract_notifies_own_source_or_global_settings(model,kind):
    engine,tables=model
    before,other=stamp(engine),stamp(engine,2)
    with engine.begin() as connection:
        table=tables[kind]
        if kind=='sources':connection.execute(table.update().where(table.c.id==1).values(status='DISCOVERING'))
        elif kind=='runtime_settings':connection.execute(table.update().where(table.c.id==1).values(max_throughput_mbps=0))
        elif kind=='objects':connection.execute(table.update().where(table.c.id==1).values(transfer_elapsed_seconds=3))
        elif kind=='waves':connection.execute(table.update().where(table.c.id==11).values(restore_tier='STANDARD'))
        elif kind=='transfer_queue_items':connection.execute(table.update().where(table.c.id==101).values(attempts=3))
        elif kind=='events':connection.execute(table.insert().values(id=1,source_id=1,kind='CONTINUOUS_TRANSFER_LEASES_RECOVERED'))
        elif kind=='transfer_lane_measurements':connection.execute(table.insert().values(id=1,source_id=1,observed_at=AT,aggregate_mbps=20,active_workers=1))
        elif kind=='transfer_dispatch_batches':connection.execute(table.insert().values(id=1,source_id=1,wave_id=11,started_at=AT,worker_target=3))
        else:connection.execute(table.insert().values(id=1,source_id=1,wave_id=11,queue_item_id=101,started_at=AT,bytes_transferred=1))
    with engine.connect() as connection:
        assert not raw.unchanged(connection,before)
        assert raw.unchanged(connection,other) is (kind!='runtime_settings')


def test_irrelevant_events_and_unrelated_traffic_do_not_invalidate_source(model):
    engine,tables=model
    before=stamp(engine)
    with engine.begin() as connection:
        connection.execute(tables['events'].insert(),[dict(id=index,source_id=1,kind='UNRELATED_TEST_TRAFFIC') for index in range(1,101)])
        connection.execute(tables['objects'].update().where(tables['objects'].c.id==2).values(size_bytes=22))
    with engine.connect() as connection:
        assert raw.unchanged(connection,before)
        assert connection.execute(select(raw.keys.c.identity_id).where(raw.keys.c.kind=='events').limit(1)).first() is None
    with engine.begin() as connection:
        connection.execute(tables['events'].update().where(tables['events'].c.id==1).values(kind='CONTINUOUS_TRANSFER_LEASES_RECOVERED'))
    with engine.connect() as connection:assert not raw.unchanged(connection,before)


def test_epoch_changes_once_per_transaction_and_never_certifies_inside_writer(model):
    engine,tables=model
    initial=stamp(engine)
    with engine.begin() as connection:
        connection.execute(tables['objects'].update().where(tables['objects'].c.id==1).values(size_bytes=11))
        first=connection.execute(text('SELECT ctid::text,cookie,writer_xid FROM console_source_raw_epochs WHERE source_id=1')).one()
        group=connection.scalar(text("SELECT ctid::text FROM console_source_raw_epoch_keys WHERE kind='wave-objects' AND identity_id=11"))
        assert first.cookie==initial['source_cookie']  # operational writers never lock/update the aggregate
        signal=connection.execute(text("SELECT ctid::text,cookie FROM console_source_raw_changes WHERE source_id=1 AND kind='objects' AND identity_id=1")).one()
        connection.execute(tables['objects'].update().where(tables['objects'].c.id==1).values(size_bytes=12))
        connection.execute(tables['objects'].insert().values(id=3,source_id=1,wave_id=11,size_bytes=13))
        last=connection.execute(text('SELECT ctid::text,cookie,writer_xid FROM console_source_raw_epochs WHERE source_id=1')).one()
        assert first==last  # no new physical source-epoch tuple on every object
        assert connection.execute(text("SELECT ctid::text,cookie FROM console_source_raw_changes WHERE source_id=1 AND kind='objects' AND identity_id=1")).one()==signal
        assert connection.scalar(text("SELECT ctid::text FROM console_source_raw_epoch_keys WHERE kind='wave-objects' AND identity_id=11"))==group
        with pytest.raises(raw.Unavailable,match='OPERATIONAL_WRITER_NOT_REFERENCE'):raw.snapshot(connection,1)
    with engine.connect() as connection:
        assert raw.pending(connection,1) and not raw.unchanged(connection,initial)
    acknowledge_fixture(engine,1)
    committed=stamp(engine)
    assert committed['source_cookie']!=first.cookie
    with engine.begin() as connection:connection.execute(tables['objects'].update().where(tables['objects'].c.id==1).values(size_bytes=14))
    with engine.connect() as connection:assert not raw.unchanged(connection,committed)


def test_domain_rollback_reverts_all_epoch_and_key_side_effects(model):
    engine,tables=model
    before=stamp(engine)
    with engine.connect() as connection:
        transaction=connection.begin()
        connection.execute(tables['objects'].insert().values(id=55,source_id=1,wave_id=11,size_bytes=5))
        assert connection.scalar(select(raw.keys.c.identity_id).where(raw.keys.c.kind=='objects',raw.keys.c.identity_id==55))==55
        transaction.rollback()
    with engine.connect() as connection:
        assert raw.unchanged(connection,before)
        assert connection.scalar(select(raw.keys.c.identity_id).where(raw.keys.c.kind=='objects',raw.keys.c.identity_id==55)) is None
        assert connection.scalar(select(tables['objects'].c.id).where(tables['objects'].c.id==55)) is None


@pytest.mark.parametrize('relation',[('objects','wave-objects','wave_id',11,22),
    ('transfer_lane_segments','queue-segments','queue_item_id',101,202)])
def test_foreign_relation_moves_notify_old_and_new_groups(model,relation):
    engine,tables=model
    kind,group,column,target,previous=relation
    if kind=='transfer_lane_segments':
        with engine.begin() as connection:connection.execute(tables[kind].insert().values(id=2,source_id=2,
            wave_id=22,queue_item_id=202,started_at=AT,bytes_transferred=2))
    with admitted(engine) as connection:
        raw.enroll(connection,1,[(group,target)]);raw.enroll(connection,3,[(group,previous)])
    before,old=stamp(engine),stamp(engine,3)
    with engine.begin() as connection:connection.execute(tables[kind].update().where(tables[kind].c.id==2).values({column:target}))
    with engine.connect() as connection:
        assert not raw.unchanged(connection,before) and not raw.unchanged(connection,old)


def test_primary_key_and_owner_changes_notify_every_old_and_new_scope(model):
    engine,tables=model
    with admitted(engine) as connection:
        raw.enroll(connection,3,[('objects',1)]);raw.enroll(connection,4,[('objects',5)])
    before=[stamp(engine,index) for index in (1,2,3,4)]
    with engine.begin() as connection:
        connection.execute(tables['objects'].update().where(tables['objects'].c.id==1).values(id=5,source_id=2))
    with engine.connect() as connection:assert all(not raw.unchanged(connection,item) for item in before)


@pytest.mark.parametrize('preexisting',[False,True])
def test_real_trigger_rc_waits_for_enrollment_then_notifies_new_subscriber(model,preexisting):
    engine,tables=model
    if preexisting:
        with engine.begin() as connection:connection.execute(tables['objects'].update().where(tables['objects'].c.id==2).values(size_bytes=21))
    before=stamp(engine)
    pids=Queue()
    def write():
        with engine.begin() as connection:
            connection.execute(text("SET LOCAL statement_timeout='8s'"))
            pids.put(connection.scalar(text('SELECT pg_backend_pid()')))
            connection.execute(tables['objects'].update().where(tables['objects'].c.id==2).values(size_bytes=23))
    with ThreadPoolExecutor(max_workers=1) as pool, engine.connect() as enrollment:
        transaction=enrollment.begin()
        enrollment.info['console_projection_budget']=(enrollment.get_transaction(),time.monotonic()+20)
        try:
            raw.enroll(enrollment,1,[('objects',2)])
            future=pool.submit(write);pid=pids.get(timeout=3)
            deadline=time.monotonic()+5;waited=False
            with engine.connect() as observer:
                while time.monotonic()<deadline:
                    wait=observer.scalar(text('SELECT wait_event_type FROM pg_stat_activity WHERE pid=:pid'),dict(pid=pid))
                    observer.rollback()
                    if wait=='Lock':waited=True;break
                    if future.done():break
                    time.sleep(.01)
            assert waited,'Writer must start before enrollment commits and really wait on its key'
            transaction.commit();future.result(timeout=5)
        finally:
            if transaction.is_active:transaction.rollback()
    with engine.connect() as connection:assert not raw.unchanged(connection,before)


@pytest.mark.parametrize('preexisting',[False,True])
def test_real_trigger_rr_older_than_enrollment_aborts_without_committing_object_change(model,preexisting):
    engine,tables=model
    if preexisting:
        with engine.begin() as connection:connection.execute(tables['objects'].update().where(tables['objects'].c.id==2).values(size_bytes=21))
    before=stamp(engine)
    with engine.connect().execution_options(isolation_level='REPEATABLE READ') as old:
        transaction=old.begin()
        value=old.scalar(select(tables['objects'].c.size_bytes).where(tables['objects'].c.id==2))
        with admitted(engine) as enrollment:raw.enroll(enrollment,1,[('objects',2)])
        with pytest.raises(DBAPIError) as failure:
            old.execute(tables['objects'].update().where(tables['objects'].c.id==2).values(size_bytes=23))
        assert getattr(failure.value.orig,'sqlstate',None)=='40001'
        transaction.rollback()
    with engine.connect() as connection:
        assert raw.unchanged(connection,before)
        assert connection.scalar(select(tables['objects'].c.size_bytes).where(tables['objects'].c.id==2))==value


@pytest.mark.parametrize('model',[1],indirect=True)
def test_fanout_admission_rolls_back_whole_page_and_preserves_existing_notifications(model):
    engine,tables=model
    with admitted(engine) as connection:raw.enroll(connection,1,[('objects',77)])
    with admitted(engine) as connection:
        with pytest.raises(raw.AdmissionRequired):raw.enroll(connection,3,[('objects',76),('objects',77)])
        assert connection.scalar(select(raw.keys.c.identity_id).where(raw.keys.c.kind=='objects',raw.keys.c.identity_id==76)) is None
        assert connection.scalar(select(raw.epochs.c.source_id).where(raw.epochs.c.source_id==3)) is None
        assert connection.scalar(select(raw.keys.c.subscribers_json).where(raw.keys.c.kind=='objects',raw.keys.c.identity_id==77))=='[1]'
    before=stamp(engine)
    with engine.begin() as connection:connection.execute(tables['objects'].insert().values(id=77,source_id=2,wave_id=22,size_bytes=7))
    with engine.connect() as connection:assert not raw.unchanged(connection,before)


def test_writer_snapshot_rejected_even_when_currently_mutated_source_is_unrelated(model):
    engine,tables=model
    with engine.begin() as connection:
        connection.execute(tables['objects'].update().where(tables['objects'].c.id==2).values(size_bytes=21))
        with pytest.raises(raw.Unavailable,match='OPERATIONAL_WRITER_NOT_REFERENCE'):raw.snapshot(connection,1)


def test_same_transaction_enrollment_is_not_hidden_by_key_lock_reuse(model):
    engine,tables=model
    before=stamp(engine)
    with admitted(engine) as connection:
        connection.execute(tables['objects'].update().where(tables['objects'].c.id==2).values(size_bytes=21))
        raw.enroll(connection,1,[('objects',2)])
        connection.execute(tables['objects'].update().where(tables['objects'].c.id==2).values(size_bytes=22))
        with pytest.raises(raw.Unavailable,match='OPERATIONAL_WRITER_NOT_REFERENCE'):raw.snapshot(connection,1)
    with engine.connect() as connection:assert not raw.unchanged(connection,before)


@pytest.mark.parametrize('target',['key','source_epoch','control'])
def test_future_metadata_is_preserved_and_never_becomes_a_successful_reference(model,target):
    engine,tables=model
    with admitted(engine) as connection:raw.enroll(connection,1,[('objects',2)])
    with engine.begin() as connection:
        table={'key':raw.keys,'source_epoch':raw.epochs,'control':raw.control}[target]
        predicate=(raw.keys.c.kind=='objects') & (raw.keys.c.identity_id==2) if target=='key' else (
            raw.epochs.c.source_id==1 if target=='source_epoch' else raw.control.c.id==1)
        connection.execute(table.update().where(predicate).values(protocol=99))
    with admitted(engine) as connection:
        with pytest.raises(raw.Unavailable):raw.enroll(connection,1,[('objects',2)])
        assert connection.scalar(select(table.c.protocol).where(predicate))==99
    if target=='key':
        with engine.begin() as connection:
            with pytest.raises(DBAPIError):
                with connection.begin_nested():
                    connection.execute(tables['objects'].update().where(tables['objects'].c.id==2).values(size_bytes=99))
            assert connection.scalar(select(table.c.protocol).where(predicate))==99
            assert connection.scalar(select(tables['objects'].c.size_bytes).where(tables['objects'].c.id==2))==20
    elif target=='source_epoch':
        # A broken derived aggregate must not block operational writes. The
        # durable input stays pending until a compatible Root can apply it.
        with engine.begin() as connection:connection.execute(tables['objects'].update().where(tables['objects'].c.id==2).values(size_bytes=99))
        with admitted(engine) as connection:
            assert connection.scalar(select(table.c.protocol).where(predicate))==99
            page=raw.change_page(connection,1)
            assert page
            with pytest.raises(raw.Unavailable):raw.acknowledge(connection,page)
            assert raw.change_page(connection,1)==page


@pytest.mark.parametrize('mutation',['disabled','strict_function','wrong_columns','conditional'])
def test_unknown_trigger_or_function_contract_is_never_silently_replaced(model,mutation):
    engine,_=model
    name=raw.PREFIX+'objects'
    with engine.begin() as connection:
        schema=raw._schema(connection)
        if mutation=='disabled':connection.execute(text(f'ALTER TABLE {schema}.objects DISABLE TRIGGER "{name}"'))
        elif mutation=='strict_function':
            connection.execute(text(f'ALTER FUNCTION {schema}."{raw.NOTIFY}"(text,bigint,bigint,bigint,bigint,bigint,bigint) STRICT'))
        else:
            connection.execute(text(f'DROP TRIGGER "{name}" ON {schema}.objects'))
            if mutation=='wrong_columns':
                sql=f'CREATE TRIGGER "{name}" AFTER INSERT OR UPDATE OF source_id OR DELETE ON {schema}.objects FOR EACH ROW EXECUTE FUNCTION {schema}."{name}"()'
            else:sql=raw._trigger_sql(schema,'objects').replace('FOR EACH ROW','FOR EACH ROW WHEN (false)')
            connection.execute(text(sql))
    with admitted(engine) as connection:
        assert not raw.ready(connection)
        with pytest.raises(raw.Unavailable):raw.install(connection)
        assert not raw.ready(connection)
        with pytest.raises(raw.Unavailable):raw.snapshot(connection,1)


def test_snapshot_is_readonly_bounded_and_never_repairs_or_enrolls(model):
    engine,_=model
    before=stamp(engine)
    statements=[]
    def record(_c,_cu,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',record)
    try:
        with engine.connect() as connection:
            connection.exec_driver_sql('SET TRANSACTION READ ONLY')
            assert raw.snapshot(connection,1)==before
    finally:event.remove(engine,'before_cursor_execute',record)
    assert all(sql.startswith(('select ','set transaction read only')) for sql in statements)
    assert not any(' from '+kind+' ' in sql for kind in raw.TRACKED for sql in statements)
    # Six guard probes, a fresh control read and one point-in-time
    # observation of both scopes (plus SET TRANSACTION).
    assert len(statements)==9
    observation=statements[-1]
    assert observation.count('exists')==2
    assert all(name in observation for name in (
        raw.epochs.name, raw.directories.name, raw.changes.name,
        'pg_current_xact_id_if_assigned', 'current_setting', 'writer_marker'))


@pytest.mark.parametrize('scope',[0,1])
def test_snapshot_rechecks_both_directories_and_distinguishes_missing_epoch(model,scope):
    engine,_=model
    with engine.begin() as connection:
        assert raw.snapshot(connection,1)['source_id']==1
        connection.execute(raw.directories.delete().where(raw.directories.c.source_id==scope))
        with pytest.raises(raw.Unavailable,match='RAW_EPOCH_DIRECTORY_UNAVAILABLE'):
            raw.snapshot(connection,1)
        connection.execute(raw.epochs.delete().where(raw.epochs.c.source_id==scope))
        with pytest.raises(raw.Unavailable,match='RAW_EPOCH_SOURCE_UNAVAILABLE'):
            raw.snapshot(connection,1)


def test_enrollment_yields_quickly_to_existing_writer_without_partial_registration(model):
    engine,tables=model
    with engine.connect() as writer:
        transaction=writer.begin()
        try:
            writer.execute(tables['objects'].update().where(tables['objects'].c.id==2).values(size_bytes=22))
            with admitted(engine) as connection:
                start=time.monotonic()
                with pytest.raises(DBAPIError) as failure:raw.enroll(connection,1,[('objects',1),('objects',2)])
                assert getattr(failure.value.orig,'sqlstate',None)=='55P03'
                assert time.monotonic()-start<2
                assert connection.scalar(select(raw.keys.c.identity_id).where(raw.keys.c.kind=='objects',raw.keys.c.identity_id==1)) is None
        finally:transaction.rollback()


@pytest.mark.parametrize('wave',[22,33])
def test_parallel_writers_same_source_do_not_wait_for_network_length_transaction_and_late_signal_survives(model,wave):
    engine,tables=model
    if wave==33:
        with engine.begin() as connection:connection.execute(tables['waves'].insert().values(id=33,source_id=2,restore_tier='BULK'))
        with engine.connect() as connection:
            assert connection.scalar(select(raw.keys.c.identity_id).where(raw.keys.c.kind=='wave-objects',raw.keys.c.identity_id==33))==33
    with ThreadPoolExecutor(max_workers=1) as pool,engine.connect() as held:
        transaction=held.begin()
        try:
            held.execute(tables['objects'].update().where(tables['objects'].c.id==2).values(size_bytes=21,wave_id=wave))
            def other_file():
                with engine.begin() as connection:
                    connection.execute(text("SET LOCAL statement_timeout='3s'"))
                    connection.execute(tables['objects'].insert().values(id=3,source_id=2,wave_id=wave,size_bytes=3))
            future=pool.submit(other_file)
            future.result(timeout=4)  # MUST finish before the first transaction is released
            with admitted(engine) as connection:
                page=raw.change_page(connection,2)
                visible=[row for row in page if row['kind']=='objects']
                assert [row['identity_id'] for row in visible]==[3]
                seen_sequence=visible[0]['queue_seq']
                assert raw.acknowledge(connection,page)['acknowledged']==len(page)
            transaction.commit()
        finally:
            if transaction.is_active:transaction.rollback()
    with admitted(engine) as connection:
        late=raw.change_page(connection,2)
        assert len(late)==1 and late[0]['identity_id']==2 and late[0]['queue_seq']<seen_sequence


def test_acknowledgement_cannot_remove_a_newer_signal_and_epoch_remembers_applied_changes(model):
    engine,tables=model
    before=stamp(engine)
    with admitted(engine) as connection:raw.enroll(connection,1,[('objects',2)])
    with engine.begin() as connection:connection.execute(tables['objects'].update().where(tables['objects'].c.id==2).values(size_bytes=21))
    with admitted(engine) as connection:old=raw.change_page(connection,1,lock=False)
    with engine.begin() as connection:connection.execute(tables['objects'].update().where(tables['objects'].c.id==2).values(size_bytes=22))
    with admitted(engine) as connection:
        assert raw.acknowledge(connection,old)['acknowledged']==0
        current=raw.change_page(connection,1)
        assert len(current)==1 and current[0]['cookie']!=old[0]['cookie']
        assert current[0]['queue_seq']==old[0]['queue_seq']
        assert raw.acknowledge(connection,current)['acknowledged']==1
        assert not raw.pending(connection,1)
        assert not raw.unchanged(connection,before)


def test_hot_low_identity_cannot_starve_older_surviving_signal(model):
    engine,tables=model
    with engine.begin() as connection:
        connection.execute(tables['objects'].update().where(tables['objects'].c.id==2).values(size_bytes=21))
        connection.execute(tables['objects'].insert().values(id=3,source_id=2,wave_id=22,size_bytes=3))
    with admitted(engine) as connection:
        first=raw.change_page(connection,2,limit=1)
        assert first[0]['identity_id']==2
        raw.acknowledge(connection,first)
    with engine.begin() as connection:connection.execute(tables['objects'].update().where(tables['objects'].c.id==2).values(size_bytes=22))
    with admitted(engine) as connection:
        assert raw.change_page(connection,2,limit=1)[0]['identity_id']==3


def test_root_ack_and_epoch_roll_back_together(model):
    engine,tables=model
    before=stamp(engine)
    with engine.begin() as connection:connection.execute(tables['objects'].update().where(tables['objects'].c.id==1).values(size_bytes=21))
    with pytest.raises(ValueError,match='injected'):
        with admitted(engine) as connection:
            page=raw.change_page(connection,1)
            assert raw.acknowledge(connection,page)['acknowledged']==1
            assert not raw.pending(connection,1)
            raise ValueError('injected after Root receipt and epoch')
    with admitted(engine) as connection:
        assert raw.pending(connection,1)
        assert connection.scalar(select(raw.epochs.c.cookie).where(raw.epochs.c.source_id==1))==before['source_cookie']
        assert raw.change_page(connection,1)


@pytest.mark.parametrize('field,value',[('protocol',99),('tracking','f'*32)])
def test_unknown_signal_is_preserved_and_aborts_the_native_mutation(model,field,value):
    engine,tables=model
    with engine.begin() as connection:
        connection.execute(tables['objects'].update().where(tables['objects'].c.id==1).values(size_bytes=21))
        connection.execute(raw.changes.update().where(raw.changes.c.source_id==1).values({field:value}))
        saved=dict(connection.execute(select(raw.changes)).mappings().one())
    with pytest.raises(DBAPIError) as failure:
        with engine.begin() as connection:
            connection.execute(tables['objects'].update().where(tables['objects'].c.id==1).values(size_bytes=22))
    assert getattr(failure.value.orig,'sqlstate',None)=='55000'
    with engine.connect() as connection:
        assert connection.scalar(select(tables['objects'].c.size_bytes).where(tables['objects'].c.id==1))==21
        assert dict(connection.execute(select(raw.changes)).mappings().one())==saved


def test_global_settings_pk_move_queues_only_the_observable_identity(model):
    engine,tables=model
    before=stamp(engine)
    with engine.begin() as connection:
        connection.execute(tables['runtime_settings'].update().where(tables['runtime_settings'].c.id==1).values(id=2))
    with admitted(engine) as connection:
        page=raw.change_page(connection,0)
        assert len(page)==1 and page[0]['kind']=='runtime_settings' and page[0]['identity_id']==1
        assert not raw.unchanged(connection,before)
        assert raw.acknowledge(connection,page)['acknowledged']==1
        assert not raw.unchanged(connection,before)


@pytest.mark.parametrize('ddl',[
    'DROP INDEX ix_source_raw_change_root_due',
    'ALTER TABLE console_source_raw_changes ALTER COLUMN kind TYPE text',
    'ALTER TABLE console_source_raw_changes SET UNLOGGED',
    'DROP INDEX ix_source_raw_change_entity; CREATE INDEX ix_source_raw_change_entity '
        'ON console_source_raw_changes(source_id,kind,identity_id)',
])
def test_drifted_physical_envelopes_or_indexes_are_unavailable_not_repaired(model,ddl):
    engine,_=model
    with engine.begin() as connection:
        connection.exec_driver_sql(ddl)
    with admitted(engine) as connection:
        assert not raw.ready(connection)
        with pytest.raises(raw.Unavailable):raw.snapshot(connection,1)
        with pytest.raises(raw.Unavailable):raw.install(connection)
        assert not raw.ready(connection)


def test_unchanged_checks_physical_envelopes_before_reading_any_pending_body(model):
    engine,tables=model
    before=stamp(engine)
    with engine.begin() as connection:
        connection.execute(tables['objects'].update().where(tables['objects'].c.id==1).values(size_bytes=21))
        connection.execute(text('ALTER TABLE console_source_raw_changes ALTER COLUMN cookie TYPE text'))
        connection.execute(text("UPDATE console_source_raw_changes SET cookie=repeat('x',1000000)"))
    queries=[]
    def record(_c,_cu,statement,*_a):queries.append(' '.join(statement.lower().split()))
    with engine.connect() as connection:
        event.listen(connection,'before_cursor_execute',record)
        with pytest.raises(raw.Unavailable,match='GUARDS_NOT_READY'):raw.unchanged(connection,before)
        assert not any(' from console_source_raw_changes ' in sql for sql in queries)
        # Standalone pending needs only a literal existence result, never the
        # identity/body of a potentially incompatible future row.
        queries.clear()
        assert raw.pending(connection,1)
        assert all('select 1' in sql for sql in queries)


@pytest.mark.parametrize('fanout',[0,8])
def test_local_write_cost_and_natural_signal_read_plans(model,record_property,fanout):
    """Local cost evidence, NOT production throughput/performance acceptance.

    The baseline is explicitly a bare domain table, not a simulation of the
    existing CDC. Never disable a real guard to make a benchmark baseline.
    """
    engine,tables=model
    count=2500
    for source in range(3,3+fanout):
        with admitted(engine) as connection:raw.enroll(connection,source,[('wave-objects',22)])
    with engine.begin() as connection:
        connection.execute(text('CREATE TABLE objects_without_raw (LIKE objects INCLUDING ALL)'))
    plans={}
    for target in ('objects_without_raw','objects'):
        with engine.begin() as connection:
            connection.execute(text("SET LOCAL statement_timeout='30s'"))
            before=connection.scalar(text("SELECT pg_stat_get_xact_tuples_updated('console_source_raw_epochs'::regclass)"))
            wal_before=connection.scalar(text('SELECT pg_current_wal_insert_lsn()::text'))
            plan=connection.scalar(text(f'''EXPLAIN (ANALYZE,BUFFERS,WAL,FORMAT JSON)
                INSERT INTO {target}(id,source_id,wave_id,size_bytes,state,is_current_revision)
                SELECT i,2,22,i,'VERIFIED',true FROM generate_series(1000,:last) i'''),dict(last=999+count))[0]
            assert connection.scalar(text("SELECT pg_stat_get_xact_tuples_updated('console_source_raw_epochs'::regclass)"))==before
            plans[target]=plan
            record_property(target+'_execution_ms',plan['Execution Time'])
            # Top-level EXPLAIN WAL does not include the nested trigger's WAL.
            # Insert-LSN delta includes it; this is a single local fixture, not
            # a production attribution mechanism in a shared database.
            record_property(target+'_total_wal_bytes',connection.scalar(text(
                'SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),CAST(:before AS pg_lsn))'),dict(before=wal_before)))
            record_property(target+'_shared_dirtied_blocks',plan['Plan']['Shared Dirtied Blocks'])
            if target=='objects':
                before_updates=connection.scalar(text("SELECT pg_stat_get_xact_tuples_updated('console_source_raw_changes'::regclass)"))
                repeated=connection.scalar(text('''EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON)
                    UPDATE objects SET size_bytes=size_bytes+1 WHERE id>=1000 AND id<=:last'''),dict(last=999+count))[0]
                assert connection.scalar(text("SELECT pg_stat_get_xact_tuples_updated('console_source_raw_changes'::regclass)"))==before_updates
                record_property('same_transaction_repeat_execution_ms',repeated['Execution Time'])
    with engine.begin() as connection:
        connection.execute(text('ANALYZE console_source_raw_changes'))
        assert connection.scalar(select(func.count()).select_from(raw.changes))==count*(fanout+1)
        record_property('raw_signal_count',count*(fanout+1))
        record_property('raw_signal_relation_bytes',connection.scalar(
            text("SELECT pg_total_relation_size('console_source_raw_changes'::regclass)")))
        record_property('registry_relation_bytes',connection.scalar(
            text("SELECT pg_total_relation_size('console_source_raw_epoch_keys'::regclass)")))
        reads={
            'pending_own':select(raw.changes.c.identity_id).where(raw.changes.c.source_id==2).limit(1),
            'pending_empty_global':select(raw.changes.c.identity_id).where(raw.changes.c.source_id==0).limit(1),
            'oldest_page':select(raw.changes).where(raw.changes.c.source_id==2)
                .order_by(raw.changes.c.queue_seq,raw.changes.c.kind,raw.changes.c.identity_id).limit(3),
            'root_oldest_page':select(raw.changes).where(raw.changes.c.protocol==raw.VERSION,
                raw.changes.c.tracking==raw._read_control(connection)['tracking'],raw.changes.c.schedule_state=='READY',
                raw.changes.c.source_id==2)
                .order_by(raw.changes.c.queue_seq,raw.changes.c.source_id,
                    raw.changes.c.kind,raw.changes.c.identity_id).limit(3).with_for_update(skip_locked=True),
            'entity_subscribers':select(raw.changes).where(raw.changes.c.kind=='objects',raw.changes.c.identity_id==1000).limit(20),
        }
        def nodes(plan):
            yield plan
            for child in plan.get('Plans',[]):yield from nodes(child)
        for label,query in reads.items():
            sql=str(query.compile(dialect=connection.dialect,compile_kwargs={'literal_binds':True}))
            plan=connection.scalar(text('EXPLAIN (ANALYZE,BUFFERS,FORMAT JSON) '+sql))[0]
            types=[node['Node Type'] for node in nodes(plan['Plan'])]
            assert plan['Plan']['Node Type']=='Limit'
            # The nonempty own-scope LIMIT 1 may legitimately stop immediately
            # on a Seq Scan; the empty/global and entity/page probes cannot.
            if label!='pending_own':assert not {'Seq Scan','Sort','Aggregate'}&set(types),types
            assert plan['Plan']['Actual Rows']<=(20 if label=='entity_subscribers' else 3)
            record_property(label+'_plan_nodes',','.join(types))
            record_property(label+'_shared_hit_blocks',plan['Plan']['Shared Hit Blocks'])
            record_property(label+'_execution_ms',plan['Execution Time'])
