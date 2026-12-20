"""Closure graph comes from original PK pages, not Root packets/counters.

The minimal fixture manually ACKs known raw laboratory identities. It proves
closure/control behavior, NOT native-data application (real Root tests cover it).
"""
from datetime import timedelta
import json
import runpy

import pytest
from sqlalchemy import delete,event,func,select,text,update
from sqlalchemy.exc import DBAPIError

from app import console_read_models as rm
from app import console_source_raw_epochs as raw
from app import console_source_raw_preparation as prep
from app import console_source_raw_closure as closure
from test_console_source_raw_preparation import model as prep_model,root,AT
from test_cost_pricing_reads_postgres import pricing_postgres


def test_v2_member_envelope_accepts_only_owned_task_and_attempt_wave_links():
    job=dict(source_id=7,execution_id='a'*32,tracking='b'*32,
        root_generation='c'*32)
    base=dict(source_id=7,execution_id='a'*32,pass_id=1,
        protocol=closure.VERSION,tracking='b'*32,root_generation='c'*32,
        owner_id=7,wave_id=11,queue_id=None,object_id=None)
    for kind in ('restore_attempts','tasks'):
        member=dict(base,kind=kind,identity_id=19)
        assert closure._valid_member(member,job,1)
        assert not closure._valid_member(dict(member,owner_id=8),job,1)
        assert not closure._valid_member(dict(member,wave_id=None),job,1)
        assert not closure._valid_member(dict(member,queue_id=3),job,1)


@pytest.mark.parametrize('table', [closure.jobs,closure.members], ids=lambda table:table.name)
def test_closure_envelope_rejects_each_missing_table(pricing_postgres,monkeypatch,table):
    monkeypatch.setattr(closure.context,'slot',lambda:1)
    with pricing_postgres.begin() as connection:
        closure.metadata.create_all(connection)
        assert closure._available(connection)
        savepoint=connection.begin_nested()
        try:
            connection.execute(text(f'DROP TABLE "{table.name}" CASCADE'))
            assert not closure._available(connection)
        finally:
            savepoint.rollback()
        assert closure._available(connection)


def ack(engine):
    with root(engine) as (connection,_current):
        sources=list(connection.scalars(select(raw.changes.c.source_id).distinct()))
        for source in sources:
            page=raw.change_page(connection,source)
            assert raw.acknowledge(connection,page)['acknowledged']==len(page)


@pytest.fixture
def model(prep_model):
    engine,tables=prep_model
    # Closure v2 walks both wave-linked histories, outside raw.TRACKED.
    with engine.begin() as connection:
        connection.execute(text('''CREATE TABLE tasks (
            id bigint PRIMARY KEY, wave_id bigint NOT NULL, state varchar(16) NOT NULL)'''))
        connection.execute(text('''CREATE TABLE restore_attempts (
            id bigint PRIMARY KEY, wave_id bigint NOT NULL, created_at timestamptz NOT NULL)'''))
    prep.request(engine)
    for _ in range(50):
        with root(engine) as (connection,current):prep.advance(connection,current,limit=100)
        with engine.connect() as connection:
            if prep.ready(connection,rm.state(connection)):break
    else:pytest.fail('Raw preparation failed')
    with engine.begin() as connection:
        connection.execute(tables['objects'].insert(),[
            dict(id=300,source_id=2,wave_id=22),dict(id=301,source_id=2,wave_id=11),dict(id=302,source_id=1,wave_id=None)])
        connection.execute(tables['transfer_queue_items'].update().where(tables['transfer_queue_items'].c.id==101).values(object_id=300))
        connection.execute(tables['transfer_queue_items'].update().where(tables['transfer_queue_items'].c.id==202).values(object_id=399))
        connection.execute(tables['transfer_lane_segments'].insert(),[
            dict(id=401,source_id=2,queue_item_id=101,wave_id=22),dict(id=402,source_id=1,queue_item_id=202,wave_id=22)])
        connection.execute(tables['transfer_dispatch_batches'].insert().values(id=501,source_id=1))
        connection.execute(tables['transfer_lane_measurements'].insert().values(id=601,source_id=1))
        connection.execute(tables['events'].insert(),[
            dict(id=701,source_id=1,kind='CONTINUOUS_TRANSFER_LEASES_RECOVERED'),dict(id=702,source_id=1,kind='OTHER')])
    ack(engine)
    return engine,tables


def state(engine):
    with engine.connect() as connection:return closure.status(connection,rm.state(connection),1)


def step(engine,limit=1,*,acknowledge=True):
    with root(engine) as (connection,current):
        result=closure.advance(connection,current,limit=limit)
        assert 0<=result['used']<=limit
        if result['used']:connection.execute(update(rm.control).where(rm.control.c.id==1).values(version=current['version']+1))
    if acknowledge:ack(engine)
    return state(engine)


def drive(engine,until=None,limit=1):
    for _ in range(250):
        result=step(engine,limit)
        if until(result) if until else result['state'] not in {'WORKING','BACKOFF'}:return result
    pytest.fail('Closure did not reach its requested checkpoint: '+str(result))


def test_frontiers_charge_each_probe_and_resume_at_next_kind(model,monkeypatch):
    engine,_=model
    closure.request(engine,1)
    assert step(engine)['phase']=='FRONTIERS'
    probes=[]
    original=raw.originals.Originals.frontier
    def record(reader,kind):
        probes.append(kind)
        return original(reader,kind)
    monkeypatch.setattr(raw.originals.Originals,'frontier',record)
    for limit,expected in ((3,3),(40,len(closure.KINDS)-3)):
        with root(engine) as (connection,current):
            assert closure.advance(connection,current,limit=limit)==dict(used=expected,active=True)
        job=state(engine)
        assert tuple(probes)==closure.KINDS[:len(probes)]
        assert all(not row['eof'] and not row['seen'] for row in job['coverage']['1'].values())
        if limit==3:
            assert job['phase']=='FRONTIERS' and job['kind_index']==3
    assert tuple(probes)==closure.KINDS
    assert job['phase']=='PAGES' and job['kind_index']==0


def test_short_histories_share_quota_without_skipping_full_page_or_partial_rollback(model,monkeypatch):
    engine,_=model
    closure.request(engine,1)
    before=drive(engine,lambda job:job['phase']=='PAGES',limit=10)
    retain=closure._retain
    def fail_after_second(connection,job,kind,records):
        result=retain(connection,job,kind,records)
        if kind=='objects':
            raise RuntimeError('interrupt second history')
        return result
    with monkeypatch.context() as patch:
        patch.setattr(closure,'_retain',fail_after_second)
        with pytest.raises(RuntimeError,match='interrupt second history'):
            step(engine,limit=5)
    assert state(engine)==before
    with engine.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(closure.members))==2
        assert not raw.pending(connection,1)
    # Two waves and three objects consume the full quota, not EOF for objects.
    partial=step(engine,limit=5)
    assert partial['kind_index']==1 and partial['cursor_id']==302
    assert partial['coverage']['1']['objects']==dict(seen=3,eof=False)
    with root(engine) as (connection,current):
        # Empty object tail, two queue rows, two segments; stop at three tables.
        assert closure.advance(connection,current,limit=40)==dict(used=5,active=True)
    current=state(engine)
    assert current['kind_index']==4 and current['cursor_id']==0
    assert current['coverage']['1']['objects']==dict(seen=3,eof=True)
    assert drive(engine,limit=10)['closure_complete']


def test_metadata_only_request_and_two_original_walks_cover_foreign_and_missing_dependencies(model):
    engine,_=model
    statements=[]
    def capture(_c,_cu,statement,*_a):statements.append(' '.join(statement.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:requested=closure.request(engine,1)
    finally:event.remove(engine,'before_cursor_execute',capture)
    assert requested['phase']=='SEED' and not requested['closure_complete']
    assert not any(' from '+kind+' ' in query for query in statements for kind in raw.TRACKED if kind!='sources')
    assert all(query.startswith('select sources.id from sources where sources.id =') for query in statements if ' from sources ' in query)
    drive(engine,lambda job:job['phase']=='PAGES' and job['pass_id']==1)
    engine.dispose()
    result=drive(engine)
    assert result['state']=='COVERED' and result['closure_complete']
    assert not result['matches'] and not result['readers_enabled'] and not result['original_fence_complete']
    assert result['used_first']==15 and result['used_second']==13
    expected={('sources',1),('runtime_settings',1),('waves',11),('waves',22),
        *(('objects',value) for value in (300,301,302,399)),('transfer_queue_items',101),('transfer_queue_items',202),
        ('transfer_lane_segments',401),('transfer_lane_segments',402),('transfer_dispatch_batches',501),
        ('transfer_lane_measurements',601),('events',701)}
    with engine.connect() as connection:
        assert set(connection.execute(select(closure.members.c.kind,closure.members.c.identity_id).where(closure.members.c.pass_id==1)))==expected
        for kind,identity in [('wave-objects',11),('queue-segments',101),('objects',399),('waves',22)]:
            assert connection.scalar(select(raw.keys.c.subscribers_json).where(raw.keys.c.kind==kind,raw.keys.c.identity_id==identity))=='[1]'
        assert connection.scalar(select(raw.keys.c.subscribers_json).where(raw.keys.c.kind=='wave-objects',raw.keys.c.identity_id==22))=='[]'
        assert connection.execute(select(rm.routes)).first() is None


def test_board_anchor_storage_alone_does_not_enable_hook_or_change_closure(model):
    from app import console_flight_board_epoch as board
    engine, _ = model
    with root(engine) as (connection, _current):
        board.prepare_anchor_storage(connection)
        assert not board.ready(connection)
    closure.request(engine, 1)
    assert drive(engine, limit=10)['closure_complete']
    with engine.connect() as connection:
        assert not board.ready(connection)
        assert connection.scalar(select(func.count()).select_from(board.anchors)) == 0


def test_board_candidate_tracks_real_closure_and_invalidates_on_object_change(model):
    """An anchor is not coverage; exercise both passes and a real object write."""
    from app import console_flight_board_epoch as board
    engine, _ = model
    with engine.begin() as connection:
        for name in board.FIELDS:
            connection.execute(text(f'ALTER TABLE objects ADD COLUMN "{name}" TIMESTAMPTZ'))
    with root(engine) as (connection, _current):
        board.install(connection)
        board.prepare_anchor_storage(connection)
    closure.request(engine, 1)
    from test_console_source_raw_epochs import admitted
    with engine.begin() as holder:
        holder.execute(select(closure.jobs.c.source_id).where(closure.jobs.c.source_id == 1).with_for_update()).one()
        with admitted(engine) as connection:
            with pytest.raises(DBAPIError):
                with connection.begin_nested():
                    board.store_candidate(connection, rm.state(connection), 1)
    with root(engine) as (connection, current):
        savepoint = connection.begin_nested()
        job=closure._decode(closure._row(connection,1),current)
        closure._advance(connection,current,job,1)
        assert connection.scalar(select(func.count()).select_from(board.anchors)) == 1
        savepoint.rollback()
        assert connection.scalar(select(func.count()).select_from(board.anchors)) == 0
    step(engine)
    with root(engine) as (connection, current):
        candidate = json.loads(connection.scalar(select(board.anchors.c.candidate_json)))
        with pytest.raises(raw.Unavailable, match='CLOSURE_ALREADY_STARTED'):
            board.store_candidate(connection,current,1)
    engine.dispose()  # Recover the committed anchor using a new connection pool.
    assert drive(engine, limit=10)['closure_complete']
    with root(engine) as (connection, current):
        receipt = closure.receipt(connection, current, 1)
        assert board.candidate_matches_receipt(connection, current, candidate, receipt)
        assert board.stored_candidate_matches_receipt(connection, current, receipt)
        old = {**candidate, 'execution_id': 'f'*32}
        connection.execute(board.anchors.insert().values(source_id=1, execution_id='f'*32,
            protocol=board.CANDIDATE_VERSION, candidate_json=json.dumps(old)))
        older = {**candidate, 'execution_id': 'd'*32}
        connection.execute(board.anchors.insert().values(source_id=1, execution_id='d'*32,
            protocol=board.CANDIDATE_VERSION, candidate_json=json.dumps(older)))
        other = {**candidate, 'source_id': 2, 'execution_id': 'c'*32}
        connection.execute(board.anchors.insert().values(source_id=2, execution_id='c'*32,
            protocol=board.CANDIDATE_VERSION, candidate_json=json.dumps(other)))
        savepoint = connection.begin_nested()
        assert board.retire_old_candidates(connection, current, 1, limit=1) == 1
        savepoint.rollback()
        assert connection.scalar(select(func.count()).select_from(board.anchors)) == 4
        assert board.retire_old_candidates(connection, current, 1, limit=1) == 1
        assert board.stored_candidate_matches_receipt(connection, current, receipt)
        assert board.retire_old_candidates(connection, current, 1, limit=1) == 1
        assert board.retire_old_candidates(connection, current, 1, limit=1) == 0
        assert connection.scalar(select(func.count()).select_from(board.anchors)) == 2
        connection.execute(board.anchors.insert().values(source_id=1, execution_id='e'*32,
            protocol=99, candidate_json='{}'))
        with pytest.raises(raw.Unavailable, match='BOARD_ANCHOR_INCOMPATIBLE'):
            board.retire_old_candidates(connection, current, 1, limit=1)
        assert connection.scalar(select(func.count()).select_from(board.anchors)) == 3
        connection.execute(delete(board.anchors).where(board.anchors.c.execution_id == 'e'*32))
        savepoint = connection.begin_nested()
        connection.execute(update(board.anchors).values(candidate_json='{}'))
        with pytest.raises(raw.Unavailable, match='BOARD_ANCHOR_INCOMPATIBLE'):
            board.stored_candidate_matches_receipt(connection, current, receipt)
        savepoint.rollback()
        savepoint = connection.begin_nested()
        connection.execute(update(board.anchors).where(board.anchors.c.source_id == 1).values(protocol=1))
        with pytest.raises(raw.Unavailable, match='BOARD_ANCHOR_INCOMPATIBLE'):
            board.stored_candidate_matches_receipt(connection, current, receipt)
        savepoint.rollback()
    with engine.begin() as connection:
        connection.execute(text("UPDATE objects SET transferred_at=now() WHERE id=302"))
    with root(engine) as (connection, current):
        assert not board.candidate_matches_receipt(connection, current, candidate, receipt)
        assert not board.stored_candidate_matches_receipt(connection, current, receipt)
    ack(engine)
    assert closure.request(engine, 1)['phase']=='CLEAR'
    drive(engine,lambda job:job['phase']=='SEED',limit=2)
    with engine.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(board.anchors).where(board.anchors.c.source_id==1))==0
        assert connection.scalar(select(func.count()).select_from(board.anchors).where(board.anchors.c.source_id==2))==1
    assert drive(engine,limit=10)['closure_complete']
    with root(engine) as (connection, current):
        assert board.stored_candidate_matches_receipt(connection,current,closure.receipt(connection,current,1))


def test_real_closure_candidate_is_not_a_fence_for_function_replacement(model):
    """A completed closure cannot turn an identity check into a DDL lock."""
    from app import console_flight_board_epoch as board
    engine, _ = model
    with engine.begin() as connection:
        for name in board.FIELDS:
            connection.execute(text(f'ALTER TABLE objects ADD COLUMN "{name}" TIMESTAMPTZ'))
    with root(engine) as (connection, _current):
        board.install(connection)
        board.prepare_anchor_storage(connection)
    closure.request(engine, 1)
    assert drive(engine, limit=10)['closure_complete']
    with root(engine) as (connection, current):
        receipt = closure.receipt(connection, current, 1)
        assert board.stored_candidate_matches_receipt(connection, current, receipt)
        with engine.begin() as concurrent:
            concurrent.execute(text("SET LOCAL lock_timeout = '1s'"))
            definition = concurrent.scalar(text("SELECT pg_get_functiondef(to_regprocedure('console_original_epoch_objects()'))"))
            concurrent.exec_driver_sql(definition)
        assert not board.stored_candidate_matches_receipt(connection, current, receipt)
        assert not board.experimental_fenced_candidate_matches_receipt(connection, current, receipt)
        with engine.connect() as concurrent:
            transaction = concurrent.begin()
            try:
                concurrent.execute(text("SET LOCAL lock_timeout = '1s'"))
                concurrent.execute(text('ALTER TABLE waves DISABLE TRIGGER console_original_epoch_waves'))
            finally:
                transaction.rollback()


def test_experimental_fence_holds_auxiliary_ddl_until_closure_transaction_ends(model):
    from app import console_flight_board_epoch as board
    engine, _ = model
    with engine.begin() as connection:
        for name in board.FIELDS:
            connection.execute(text(f'ALTER TABLE objects ADD COLUMN "{name}" TIMESTAMPTZ'))
    with root(engine) as (connection, _current):
        board.install(connection)
        board.prepare_anchor_storage(connection)
    closure.request(engine, 1)
    assert drive(engine, limit=10)['closure_complete']
    with root(engine) as (connection, current):
        receipt = closure.receipt(connection, current, 1)
        assert board.experimental_fenced_candidate_matches_receipt(connection, current, receipt)
        with engine.begin() as concurrent:
            concurrent.execute(text("SET LOCAL lock_timeout = '1s'"))
            concurrent.execute(text('UPDATE objects SET transferred_at=now() WHERE id=300'))
            for signature in ('console_original_epoch_objects()',
                              'console_original_epoch_notify_v2(text,bigint,bigint,bigint,bigint,bigint,bigint)',
                              'console_original_epoch_waves()'):
                definition = concurrent.scalar(text('SELECT pg_get_functiondef(to_regprocedure(:signature))'), {'signature': signature})
                with pytest.raises(DBAPIError) as caught:
                    with concurrent.begin_nested():
                        concurrent.exec_driver_sql(definition)
                assert getattr(caught.value.orig, 'sqlstate', None) == '55P03'
            with pytest.raises(DBAPIError) as caught:
                with concurrent.begin_nested():
                    concurrent.execute(text('ALTER TABLE waves DISABLE TRIGGER console_original_epoch_waves'))
            assert getattr(caught.value.orig, 'sqlstate', None) == '55P03'
    with engine.begin() as connection:
        connection.execute(text('ALTER TABLE waves DISABLE TRIGGER console_original_epoch_waves'))
        connection.execute(text('ALTER TABLE waves ENABLE TRIGGER console_original_epoch_waves'))


def test_experimental_fence_fails_closed_without_privilege(model):
    from app import console_flight_board_epoch as board
    engine, _ = model
    with engine.begin() as connection:
        for name in board.FIELDS:
            connection.execute(text(f'ALTER TABLE objects ADD COLUMN "{name}" TIMESTAMPTZ'))
    with root(engine) as (connection, _current):
        board.install(connection)
        board.prepare_anchor_storage(connection)
    closure.request(engine, 1)
    assert drive(engine, limit=10)['closure_complete']
    with root(engine) as (connection, current):
        receipt = closure.receipt(connection, current, 1)
        connection.execute(text('SET LOCAL ROLE pg_read_all_data'))
        with pytest.raises(raw.Unavailable, match='BOARD_FENCE_UNAVAILABLE'):
            board.experimental_fenced_candidate_matches_receipt(connection, current, receipt)
        assert connection.scalar(text('SELECT 1')) == 1


def test_experimental_fence_queued_ddl_can_delay_new_object_writes(model):
    """The table lock is DML-compatible, but a queued DDL can change that."""
    import time
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event
    from app import console_flight_board_epoch as board
    engine, _ = model
    with engine.begin() as connection:
        for name in board.FIELDS:
            connection.execute(text(f'ALTER TABLE objects ADD COLUMN "{name}" TIMESTAMPTZ'))
    with root(engine) as (connection, _current):
        board.install(connection)
        board.prepare_anchor_storage(connection)
    closure.request(engine, 1)
    assert drive(engine, limit=10)['closure_complete']
    started = Event()
    def ddl():
        with engine.connect() as connection:
            transaction = connection.begin()
            try:
                connection.execute(text("SET LOCAL application_name = 'board-fence-ddl-test'"))
                connection.execute(text("SET LOCAL lock_timeout = '8s'"))
                started.set()
                connection.execute(text('ALTER TABLE objects DISABLE TRIGGER console_original_epoch_objects'))
            finally:
                transaction.rollback()
    with ThreadPoolExecutor(max_workers=1) as executor:
        with root(engine) as (connection, current):
            receipt = closure.receipt(connection, current, 1)
            assert board.experimental_fenced_candidate_matches_receipt(connection, current, receipt)
            future = executor.submit(ddl)
            assert started.wait(3)
            deadline = time.monotonic() + 3
            while time.monotonic() < deadline:
                with engine.connect() as probe:
                    waiting = probe.scalar(text("SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name='board-fence-ddl-test' AND wait_event_type='Lock')"))
                if waiting: break
                time.sleep(0.01)
            else:
                pytest.fail('DDL did not reach its lock wait')
            with engine.begin() as writer:
                writer.execute(text("SET LOCAL lock_timeout = '200ms'"))
                with pytest.raises(DBAPIError) as caught:
                    with writer.begin_nested():
                        writer.execute(text('UPDATE objects SET transferred_at=now() WHERE id=300'))
                assert getattr(caught.value.orig, 'sqlstate', None) == '55P03'
        future.result(timeout=5)


def test_verification_never_enrolls_or_replays_and_unrelated_source_does_not_invalidate(model,monkeypatch):
    engine,tables=model
    closure.request(engine,1)
    drive(engine,lambda job:job['pass_id']==2)
    def forbidden(*_a,**_kw):raise AssertionError('Verification must not enroll/replay')
    monkeypatch.setattr(raw,'enroll_and_replay',forbidden)
    assert drive(engine)['closure_complete']
    with engine.begin() as connection:
        connection.execute(tables['objects'].insert().values(id=303,source_id=2,wave_id=22))
    with engine.connect() as connection:assert closure.ready(connection,rm.state(connection),1)
    with engine.begin() as connection:
        connection.execute(tables['objects'].insert().values(id=304,source_id=2,wave_id=11))
    assert not state(engine)['closure_complete']
    ack(engine)
    assert not state(engine)['closure_complete']


def test_private_renewal_preserves_cancellation_and_only_replaces_changed_coverage(model):
    engine,tables=model
    closure.request(engine,1,max_members=500)
    before=drive(engine,limit=40)
    assert before['closure_complete']
    with root(engine) as (connection,current):
        assert not closure.renew_covered(connection,current,[1])
    with engine.begin() as connection:
        connection.execute(tables['objects'].insert().values(id=304,source_id=2,wave_id=11))
    with root(engine) as (connection,current):
        assert not closure.renew_covered(connection,current,[1])
    ack(engine)
    with root(engine) as (connection,current):
        assert not closure.renew_covered(connection,current,[1,2])
    assert state(engine)['execution_id']==before['execution_id']
    with pytest.raises(InterruptedError):
        with root(engine) as (connection,current):
            assert closure.renew_covered(connection,current,[1])
            raise InterruptedError
    assert state(engine)['execution_id']==before['execution_id']
    with root(engine) as (connection,current):
        assert closure.renew_covered(connection,current,[1])
        assert not closure.renew_covered(connection,current,[1])
    after=state(engine)
    assert after['phase']=='CLEAR' and after['max_members']==500
    assert after['execution_id']!=before['execution_id']
    closure.request(engine,1,cancel=True)
    with root(engine) as (connection,current):
        assert not closure.renew_covered(connection,current,[1])
    assert state(engine)['state']=='CANCELLED'


def test_change_during_second_walk_is_stale_without_advancing_the_page(model):
    engine,tables=model
    closure.request(engine,1)
    before=drive(engine,lambda job:job['pass_id']==2 and job['phase']=='PAGES')
    with engine.begin() as connection:
        connection.execute(tables['objects'].update().where(tables['objects'].c.id==300).values(wave_id=11))
    result=step(engine,acknowledge=False)
    assert result['state']=='STALE' and result['error_code']=='RAW_CLOSURE_INPUTS_CHANGED'
    assert result['cursor_id']==before['cursor_id'] and not result['closure_complete']


def test_new_needed_identity_before_stamp_requires_enrollment_not_a_false_certificate(model):
    engine,tables=model
    closure.request(engine,1)
    drive(engine,lambda job:job['pass_id']==1 and job['phase']=='DRAIN')
    with engine.begin() as connection:
        connection.execute(tables['objects'].insert().values(id=304,source_id=2,wave_id=11))
    ack(engine)
    result=drive(engine)
    assert result['state']=='STALE' and result['error_code']=='RAW_CLOSURE_REQUIRES_ENROLLMENT'
    assert not result['closure_complete']


def test_drain_waits_for_real_debt_and_does_not_capture_a_stamp_early(model):
    engine,_=model
    closure.request(engine,1)
    for _ in range(100):
        result=step(engine,acknowledge=False)
        if result['phase']=='DRAIN':break
    else:pytest.fail('First walk did not finish')
    with root(engine) as (connection,current):
        assert raw.pending(connection,1)
        assert closure.advance(connection,current,limit=1)==dict(used=1,active=True)
        assert connection.scalar(select(closure.jobs.c.stamp_json)) is None
    ack(engine)
    assert step(engine)['pass_id']==2


def test_original_member_admission_blocks_without_truncating_or_advancing_unit(model):
    engine,_=model
    closure.request(engine,1,max_members=2)
    result=drive(engine)
    assert result['state']=='BLOCKED' and result['used_first']==2 and not result['closure_complete']


@pytest.mark.parametrize('field,value',[('protocol',99),('raw_protocol',99),('tracking','f'*32),
    ('root_generation','f'*32),('capture_owner','foreign')])
def test_future_jobs_are_preserved_and_not_selected(model,field,value):
    engine,_=model
    closure.request(engine,1)
    with engine.begin() as connection:connection.execute(update(closure.jobs).values({field:value}))
    with root(engine) as (connection,current):
        before=list(connection.execute(select(closure.jobs)))
        assert not closure.pending(connection,current)
        assert closure.advance(connection,current,limit=1)==dict(used=0,active=False)
        assert list(connection.execute(select(closure.jobs)))==before
    with pytest.raises((ValueError,rm.ProjectionUnavailable)):closure.request(engine,1)


def test_retry_retires_old_members_in_paid_pages_and_preserves_future_old_rows(model,monkeypatch):
    engine,_=model
    closure.request(engine,1);first=drive(engine)
    requested=closure.request(engine,1)
    assert requested['phase']=='CLEAR' and requested['execution_id']!=first['execution_id']
    with engine.begin() as connection:
        connection.execute(update(closure.members).where(closure.members.c.kind=='sources').values(protocol=99))
    for tick in range(5):
        monkeypatch.setattr(rm,'now',lambda tick=tick:AT+timedelta(seconds=(tick+1)*31))
        result=step(engine,limit=100)
        if result['state']=='BLOCKED':break
    assert result['state']=='BLOCKED'
    with engine.connect() as connection:
        assert connection.scalar(select(closure.members.c.protocol).where(closure.members.c.kind=='sources'))==99
        assert connection.scalar(select(closure.jobs.c.previous_execution_id))==first['execution_id']


def test_page_enrollment_membership_and_cursor_rollback_together(model,monkeypatch):
    engine,_=model
    closure.request(engine,1)
    before=drive(engine,lambda row:row['phase']=='PAGES')
    with engine.connect() as connection:saved=list(connection.execute(select(closure.members)))
    original=closure._retain
    def fail(*args,**kwargs):
        original(*args,**kwargs)
        raise RuntimeError('fault after membership replay')
    monkeypatch.setattr(closure,'_retain',fail)
    with pytest.raises(RuntimeError,match='after membership replay'):step(engine)
    assert state(engine)==before
    with engine.connect() as connection:
        assert list(connection.execute(select(closure.members)))==saved
        assert not raw.pending(connection,1)
        assert connection.scalar(select(raw.keys.c.subscribers_json).where(raw.keys.c.kind=='wave-objects',raw.keys.c.identity_id==11))=='[]'


def test_missing_original_pk_prevents_any_original_query_and_is_not_repaired(model):
    engine,_=model
    closure.request(engine,1)
    with engine.begin() as connection:connection.execute(text('ALTER TABLE waves DROP CONSTRAINT waves_pkey'))
    sql=[]
    def capture(_c,_cu,statement,*_a):sql.append(' '.join(statement.lower().split()))
    event.listen(engine,'before_cursor_execute',capture)
    try:result=step(engine)
    finally:event.remove(engine,'before_cursor_execute',capture)
    assert result['state']=='BACKOFF' and result['phase']=='SEED'
    assert not any(' from '+kind+' ' in statement for statement in sql for kind in raw.TRACKED)


def test_cancel_is_metadata_only_even_after_guards_break(model):
    engine,_=model
    closure.request(engine,1);step(engine)
    with engine.begin() as connection:connection.execute(text('ALTER TABLE sources DISABLE TRIGGER console_original_epoch_sources'))
    assert closure.request(engine,1,cancel=True)['state']=='CANCELLED'
    with root(engine) as (connection,current):assert not closure.pending(connection,current)


def test_drain_with_only_held_receipts_keeps_idle_pacing(model):
    engine,_=model
    closure.request(engine,1)
    for _ in range(100):
        result=step(engine,limit=10,acknowledge=False)
        if result['phase']=='DRAIN':break
    else:pytest.fail('First walk did not finish')
    with root(engine) as (connection,current):
        for source in (0,1):
            page=raw.change_page(connection,source)
            raw.hold(connection,page,reason='ACK_UNAVAILABLE')
        assert closure.advance(connection,current,limit=1)==dict(used=1,active=False)
        assert connection.scalar(select(closure.jobs.c.stamp_json)) is None


def test_receipt_validates_live_kernel_once_per_call_and_rechecks_external_writes(model):
    engine,tables=model
    closure.request(engine,1)
    assert drive(engine,limit=40)['closure_complete']
    with engine.connect() as connection:
        current=rm.state(connection)
        triggers=[]
        def count(_c,_cu,statement,*_args):
            if 'FROM pg_trigger t' in statement:triggers.append(statement)
        event.listen(connection,'before_cursor_execute',count)
        receipt=closure.receipt(connection,current,1)
        assert len(triggers)==1
        with engine.begin() as writer:
            writer.execute(tables['objects'].insert().values(id=304,source_id=2,wave_id=11))
        assert not closure.unchanged(connection,current,receipt)
        assert len(triggers)==2


def test_status_is_constant_readonly_metadata_not_an_original_recount(model):
    engine,_=model
    closure.request(engine,1);assert drive(engine,limit=10)['closure_complete']
    with engine.connect() as connection:
        transaction=connection.begin();connection.exec_driver_sql('SET TRANSACTION READ ONLY')
        sql=[]
        event.listen(connection,'before_cursor_execute',lambda _c,_cu,statement,*_a:sql.append(' '.join(statement.lower().split())))
        assert closure.status(connection,rm.state(connection),1)['closure_complete']
        assert all(statement.startswith('select ') for statement in sql)
        assert not any(' from '+kind+' ' in statement for statement in sql for kind in raw.TRACKED)
        transaction.rollback()


@pytest.mark.parametrize('arguments',[
    ['prepare-source-raw-closure'],['prepare-source-raw-closure','--source-id','1'],
    ['prepare-source-raw-closure','--source-id','1','--confirm','--all'],
    ['prepare-source-raw-closure','--source-id','1','--confirm','--max-closure-members','1'],
    ['source-raw-closure-status','--source-id','1','--max-closure-members','10'],
])
def test_cli_rejects_unconfirmed_or_ambiguous_source_closure_work(monkeypatch,arguments):
    monkeypatch.setattr('sys.argv',['console-read-models.py',*arguments])
    with pytest.raises(SystemExit) as error:runpy.run_path('scripts/console-read-models.py')['main']()
    assert error.value.code==2


def test_cli_dispatches_explicit_admission_and_status_without_confirm(model,monkeypatch,capsys):
    engine,_=model
    cli=runpy.run_path('scripts/console-read-models.py')['main'];cli.__globals__['engine']=engine
    monkeypatch.setattr('sys.argv',['console-read-models.py','prepare-source-raw-closure','--source-id','1','--max-closure-members','25','--confirm'])
    assert cli()==0
    assert '"max_members": 25' in capsys.readouterr().out
    monkeypatch.setattr('sys.argv',['console-read-models.py','source-raw-closure-status','--source-id','1'])
    assert cli()==0
    assert '"phase": "SEED"' in capsys.readouterr().out


def test_due_queries_use_protocol_prefixes_and_retry_cannot_starve_behind_normal_work(model):
    engine,_=model
    closure.request(engine,1);closure.request(engine,2)
    with root(engine) as (connection,current):
        row=dict(connection.execute(select(closure.jobs).where(closure.jobs.c.source_id==1)).mappings().one())
        connection.execute(closure.jobs.insert(),[dict(row,source_id=identity,protocol=99) for identity in range(1000,21000)])
        connection.execute(text(f'ANALYZE {closure.jobs.name}'))
        condition=(closure.jobs.c.protocol==closure.VERSION)&(closure.jobs.c.raw_protocol==raw.VERSION)&(
            closure.jobs.c.tracking==row['tracking'])&(closure.jobs.c.capture_owner==row['capture_owner'])&(
            closure.jobs.c.root_generation==row['root_generation'])
        normal=select(closure.jobs).where(condition,closure.jobs.c.state=='WORKING').order_by(closure.jobs.c.last_served,closure.jobs.c.source_id).limit(1)
        retry=select(closure.jobs).where(condition,closure.jobs.c.state=='BACKOFF',closure.jobs.c.retry_unix<=int(AT.timestamp())).order_by(closure.jobs.c.retry_unix,closure.jobs.c.source_id).limit(1)
        for query,index in [(normal,'ix_raw_closure_v2_due'),(retry,'ix_raw_closure_v2_retry')]:
            plan='\n'.join(connection.exec_driver_sql('EXPLAIN '+str(query.compile(connection,compile_kwargs={'literal_binds':True}))).scalars())
            assert index in plan and 'Seq Scan' not in plan and 'Sort' not in plan
        connection.execute(update(closure.jobs).where(closure.jobs.c.source_id==1).values(state='BACKOFF',retry_unix=1,last_served=1000))
        assert closure._due(connection,dict(current,version=2))['source_id']==1
        assert closure.advance(connection,dict(current,version=2),limit=1)==dict(used=1,active=True)
        assert connection.scalar(select(closure.jobs.c.state).where(closure.jobs.c.source_id==1))=='WORKING'


def test_original_scans_are_link_only_primary_key_pages(model):
    engine,_=model
    with root(engine) as (connection,_current):
        job=dict(source_id=1)
        sql=[]
        def capture(_c,_cu,statement,*_a):sql.append(' '.join(statement.lower().split()))
        event.listen(connection,'before_cursor_execute',capture)
        page=closure._links(connection,job,'objects',after=300,ceiling=302,limit=1)
        assert len(page)==1 and set(page[0])=={'id','source_id','wave_id'}
        original=[statement for statement in sql if ' from objects ' in statement]
        assert len(original)==1 and 'objects.id > ' in original[0] and 'objects.id <= ' in original[0]
        assert ' order by objects.id ' in original[0] and ' limit ' in original[0]
        assert not any(token in original[0] for token in ('object_key','size_bytes','count(',' offset ',' join '))


@pytest.mark.parametrize('field,value',[('cursor_id',1),('used_first',1)])
def test_malformed_initial_checkpoint_is_not_interpreted_as_valid_progress(model,field,value):
    engine,_=model
    closure.request(engine,1)
    with engine.begin() as connection:connection.execute(update(closure.jobs).values({field:value}))
    assert state(engine)['state']=='INCOMPATIBLE'
    step(engine)
    with engine.connect() as connection:
        assert connection.scalar(select(closure.jobs.c.state))=='BACKOFF'
        assert connection.execute(select(closure.members)).first() is None
