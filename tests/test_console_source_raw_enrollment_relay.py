"""Enrollment also owes a replay of changes that predate the subscription.

These kernel tests manually ACK known laboratory rows, not application data.
The real Root application and rollback contracts have separate integration
tests. No kernel result here is a complete dependency/fence certificate.
"""
from concurrent.futures import ThreadPoolExecutor

import pytest
from sqlalchemy import event,select,text,update
from sqlalchemy.exc import DBAPIError

from app import console_source_raw_epochs as raw
from app import console_generation_context as context
from test_console_source_raw_epochs import model,admitted,acknowledge_fixture,stamp,pricing_postgres


def metadata(engine):
    with engine.connect() as connection:
        return {table.name:list(connection.execute(select(table).order_by(*table.primary_key.columns)))
            for table in (raw.keys,raw.changes,raw.epochs,raw.directories)}


@pytest.mark.parametrize('consumed_before_enrollment',[False,True])
def test_pre_subscription_change_is_replayed_even_when_its_owner_signal_already_disappeared(model,consumed_before_enrollment):
    engine,tables=model
    with engine.begin() as connection:
        connection.execute(tables['objects'].update().where(tables['objects'].c.id==2).values(size_bytes=21))
    if consumed_before_enrollment:assert acknowledge_fixture(engine,2)['acknowledged']==1
    before=stamp(engine)
    statements=[]
    def record(_c,_cu,statement,*_a):statements.append(' '.join(statement.lower().split()))
    event.listen(engine,'before_cursor_execute',record)
    try:
        with admitted(engine) as connection:
            result=raw.enroll_and_replay(connection,1,[],[('objects',2)])
    finally:event.remove(engine,'before_cursor_execute',record)
    assert result['enrolled']==result['replayed']==1
    assert not result['matches'] and not result['readers_enabled']
    assert not any(' from '+kind+' ' in sql or 'update '+kind+' ' in sql for sql in statements for kind in raw.TRACKED)
    with admitted(engine) as connection:
        assert not raw.unchanged(connection,before)
        assert connection.scalar(select(tables['objects'].c.size_bytes).where(tables['objects'].c.id==2))==21
        page=raw.change_page(connection,1,lock=False)
        assert len(page)==1 and page[0]['cookie']==result['replay_cookie']
        assert connection.scalar(select(raw.keys.c.subscribers_json).where(raw.keys.c.kind=='objects',raw.keys.c.identity_id==2))=='[1]'
        assert raw.pending(connection,2) is (not consumed_before_enrollment)
    assert acknowledge_fixture(engine,1)['acknowledged']==1
    with engine.connect() as connection:
        assert not raw.pending(connection,1) and not raw.unchanged(connection,before)


def test_missing_foreign_identity_is_replayed_as_tombstone_and_late_native_insert_replaces_it(model):
    engine,tables=model
    with admitted(engine) as connection:
        raw.enroll_and_replay(connection,1,[],[('objects',3)])
        old=raw.change_page(connection,1)
    with engine.begin() as connection:
        connection.execute(tables['objects'].insert().values(id=3,source_id=2,wave_id=22,size_bytes=5))
    with admitted(engine) as connection:
        assert raw.acknowledge(connection,old)['acknowledged']==0
        assert raw.pending(connection,1)
        assert raw.change_page(connection,1)[0]['cookie']!=old[0]['cookie']


def test_refreshing_existing_debt_moves_it_to_tail_and_old_ack_cannot_remove_new_request(model):
    engine,_=model
    with admitted(engine) as connection:
        raw.enroll_and_replay(connection,1,[],[('objects',1)])
        old=raw.change_page(connection,1)
        raw.enroll_and_replay(connection,1,[],[('objects',2)])
        raw.enroll_and_replay(connection,1,[],[('objects',1)])
        page=raw.change_page(connection,1)
        assert [row['identity_id'] for row in page]==[2,1]
        assert page[-1]['queue_seq']>old[0]['queue_seq']
        assert raw.acknowledge(connection,old)['acknowledged']==0
        assert len(raw.change_page(connection,1))==2


@pytest.mark.parametrize('field,value',[
    ('protocol',99),('tracking','f'*32),('cookie',''),('queue_seq',0),
    ('schedule_state','FUTURE'),('hold_reason','FUTURE'),
])
def test_unknown_existing_receipt_preserves_entire_page_and_rolls_back_new_subscriptions(model,field,value):
    engine,tables=model
    with engine.begin() as connection:
        connection.execute(tables['objects'].update().where(tables['objects'].c.id==1).values(size_bytes=11))
        connection.execute(update(raw.changes).where(raw.changes.c.source_id==1).values({field:value}))
    before=metadata(engine)
    with admitted(engine) as connection:
        with pytest.raises(raw.Unavailable):
            raw.enroll_and_replay(connection,1,[('wave-objects',22)],[('objects',1),('objects',2)])
    assert metadata(engine)==before


def test_known_held_metadata_is_not_silently_released_by_dependency_enrollment(model):
    engine,tables=model
    with engine.begin() as connection:
        connection.execute(tables['objects'].update().where(tables['objects'].c.id==1).values(size_bytes=11))
    with admitted(engine) as connection:
        page=raw.change_page(connection,1)
        assert raw.hold(connection,page,reason='ACK_UNAVAILABLE')==1
    before=metadata(engine)
    with admitted(engine) as connection:
        with pytest.raises(raw.Unavailable,match='HELD_PRESERVED'):
            raw.enroll_and_replay(connection,1,[('wave-objects',22)],[('objects',1)])
    assert metadata(engine)==before


def test_unknown_winner_after_absence_probe_is_preserved_and_enrollment_rolled_back(model):
    engine,_=model
    inserted=[]
    def race(_c,_cu,statement,*_a):
        if inserted or not statement.lstrip().upper().startswith('SELECT') or 'FROM '+raw.changes.name not in statement or 'FOR UPDATE' not in statement:return
        inserted.append(True)
        with engine.begin() as writer:
            current=raw._read_control(writer)
            writer.execute(raw.changes.insert().values(source_id=1,kind='objects',identity_id=2,
                protocol=99,tracking=current['tracking'],cookie='a'*32))
    event.listen(engine,'after_cursor_execute',race)
    try:
        with admitted(engine) as connection:
            with pytest.raises(raw.Unavailable,match='RECEIPT_PRESERVED'):
                raw.enroll_and_replay(connection,1,[],[('objects',2)])
    finally:event.remove(engine,'after_cursor_execute',race)
    assert inserted
    with engine.connect() as connection:
        assert connection.scalar(select(raw.changes.c.protocol).where(raw.changes.c.source_id==1))==99
        assert connection.scalar(select(raw.keys.c.subscribers_json).where(raw.keys.c.kind=='objects',raw.keys.c.identity_id==2)) is None


def test_fault_after_first_replay_rolls_back_prior_replay_and_all_enrollment(model):
    engine,_=model
    before=metadata(engine);inserts=[]
    def fail(_c,_cu,statement,*_a):
        if statement.startswith('INSERT INTO '+raw.changes.name):
            inserts.append(True)
            if len(inserts)==2:raise RuntimeError('fault after first replay')
    event.listen(engine,'before_cursor_execute',fail)
    try:
        with admitted(engine) as connection:
            with pytest.raises(RuntimeError,match='after first replay'):
                raw.enroll_and_replay(connection,1,[('wave-objects',22)],[('objects',1),('objects',2)])
    finally:event.remove(engine,'before_cursor_execute',fail)
    assert len(inserts)==2 and metadata(engine)==before


def test_relay_yields_to_native_writer_and_does_not_commit_partial_group_enrollment(model):
    engine,tables=model
    with engine.connect() as writer:
        transaction=writer.begin()
        writer.execute(tables['objects'].update().where(tables['objects'].c.id==2).values(size_bytes=21))
        with admitted(engine) as connection:
            with pytest.raises(DBAPIError) as failure:
                raw.enroll_and_replay(connection,1,[('wave-objects',11)],[('objects',2)])
            assert getattr(failure.value.orig,'sqlstate',None)=='55P03'
            assert connection.scalar(select(raw.keys.c.subscribers_json).where(raw.keys.c.kind=='wave-objects',raw.keys.c.identity_id==11))=='[]'
        transaction.commit()
    with admitted(engine) as connection:raw.enroll_and_replay(connection,1,[],[('objects',2)])
    with engine.connect() as connection:assert raw.pending(connection,1)


def test_global_settings_replay_invalidates_global_stamp_not_an_invented_source_settings_row(model):
    engine,_=model
    before=stamp(engine)
    with admitted(engine) as connection:
        result=raw.enroll_and_replay(connection,1,[],[('runtime_settings',1)])
        assert result['scopes']==[0]
        assert connection.execute(select(raw.changes.c.source_id)).scalars().all()==[0]
    with engine.connect() as connection:assert not raw.unchanged(connection,before)
    assert acknowledge_fixture(engine,0)['acknowledged']==1
    with engine.connect() as connection:assert not raw.unchanged(connection,before)


def test_all_original_input_kinds_can_owe_replay_without_reading_domain_bodies(model):
    engine,_=model
    identities=[(kind,1) for kind in sorted(raw.TRACKED)]
    with admitted(engine) as connection:
        result=raw.enroll_and_replay(connection,1,[],identities)
        assert result['replayed']==len(raw.TRACKED) and result['scopes']==[0,1]
        receipts=[*raw.change_page(connection,0),*raw.change_page(connection,1)]
        assert {(row['kind'],row['identity_id']) for row in receipts}==set(identities)
        assert {row['cookie'] for row in receipts}=={result['replay_cookie']}


def test_full_admitted_page_registers_one_bounded_native_identity_per_requested_key(model):
    engine,_=model
    identities=[('objects',value) for value in range(1000,1000+raw.MAX_PAGE)]
    with admitted(engine) as connection:
        result=raw.enroll_and_replay(connection,1,[],identities)
        assert result['replayed']==result['enrolled']==raw.MAX_PAGE
        assert len(raw.change_page(connection,1,limit=raw.MAX_PAGE))==raw.MAX_PAGE


def test_enrollment_replay_pins_lineage_without_serializing_unrelated_native_writer(model):
    engine,tables=model
    def write():
        with engine.begin() as connection:
            connection.execute(text("SET LOCAL statement_timeout='2s'"))
            connection.execute(tables['objects'].update().where(tables['objects'].c.id==1).values(size_bytes=11))
    with ThreadPoolExecutor(max_workers=1) as pool:
        with admitted(engine) as connection:
            raw.enroll_and_replay(connection,1,[],[('objects',2)])
            pool.submit(write).result(timeout=5)
            # A second admin may not change the pinned lineage mid-page.
            with engine.begin() as other:
                other.execute(text("SET LOCAL lock_timeout='10ms'"))
                with pytest.raises(DBAPIError) as failure:
                    with other.begin_nested():other.execute(update(raw.control).values(tracking='f'*32))
                assert getattr(failure.value.orig,'sqlstate',None)=='55P03'
            assert connection.scalar(select(tables['objects'].c.size_bytes).where(tables['objects'].c.id==1))==11


@pytest.mark.parametrize('source,dependencies,identities',[
    (0,[],[('objects',1)]),(True,[],[('objects',1)]),(1,[],[]),
    (1,[],[('wave-objects',11)]),(1,[],[('objects',0)]),(1,[],[('objects',True)]),
    (1,[],[('sources',2)]),(1,[],[('runtime_settings',2)]),
    (1,[],[('objects',1),('objects',1)]),(1,[('sources',1)],[('objects',1)]),
    (1,[],[(['objects'],1)]),(1,[(['objects'],1)],[('objects',1)]),
    (1,[],[('objects',value) for value in range(1,102)]),
    (1,[('wave-objects',value) for value in range(1,101)],[('objects',1)]),
])
def test_invalid_or_combined_oversized_replay_page_has_no_side_effects(model,source,dependencies,identities):
    engine,_=model
    before=metadata(engine)
    with admitted(engine) as connection:
        with pytest.raises(ValueError):raw.enroll_and_replay(connection,source,dependencies,identities)
    assert metadata(engine)==before


def test_relay_requires_current_admission_and_rejects_candidate_or_disabled_guards(model):
    engine,_=model
    with engine.begin() as connection:
        with pytest.raises(raw.Unavailable,match='ADMISSION_REQUIRED'):
            raw.enroll_and_replay(connection,1,[],[('objects',1)])
    with admitted(engine) as connection,context.candidate():
        with pytest.raises(ValueError):raw.enroll_and_replay(connection,1,[],[('objects',1)])
    with engine.begin() as connection:
        connection.execute(text('ALTER TABLE sources DISABLE TRIGGER console_original_epoch_sources'))
    before=metadata(engine)
    with admitted(engine) as connection:
        with pytest.raises(raw.Unavailable,match='GUARDS_NOT_READY'):
            raw.enroll_and_replay(connection,1,[],[('objects',1)])
    assert metadata(engine)==before
