"""Raw closure and immutable parent identity fence the independent comparison.

This small original-only fixture manually ACKs known laboratory debt; it
isolates protocol/mismatch races. Arithmetic and actual Root application have
separate full-native/Root integration tests, not this fixture-only candidate.
"""
import time
from copy import deepcopy

import pytest
from fastapi import HTTPException
from sqlalchemy import event,select,update

from app import console_read_models as rm
from app import console_source_raw_epochs as raw
from app import console_source_raw_preparation as preparation
from app import console_source_raw_closure as closure
from app import console_source_completion_reference as reference
from app import console_source_completion_publication as publication
from app import console_flight_board_attempt_epoch as attempt_epoch
from app import console_flight_board_task_epoch as task_epoch
from app import main
from sqlalchemy.orm import Session
from test_console_source_completion_reference import db as ref_db,original_db,pricing_postgres,AT,row,tick,finish
from test_console_source_reference_report import completed,candidate


def test_closure_receipt_pins_full_original_and_parent_lineage():
    current=dict(tenant_id='tenant',capture_tenant_id='captured-tenant',generation='a'*32)
    value=dict(protocol=closure.VERSION,raw_protocol=raw.VERSION,source_id=1,
        root_generation='a'*32,execution_id='b'*32,tracking='c'*32,capture_owner='captured-tenant',
        stamp=dict(protocol=raw.VERSION,tracking='c'*32,source_id=1,source_cookie='d'*32,settings_cookie='e'*32))
    assert closure.validate_receipt(value,current,1)==value
    for field,replacement in [('protocol',True),('raw_protocol',999),('source_id',True),
            ('root_generation','f'*32),('execution_id','bad'),('capture_owner','tenant'),('tracking','bad')]:
        changed=deepcopy(value);changed[field]=replacement
        with pytest.raises(ValueError):closure.validate_receipt(changed,current,1)
    for field,replacement in [('protocol',True),('source_id',2),('tracking','f'*32),
            ('source_cookie',None),('settings_cookie','bad')]:
        changed=deepcopy(value);changed['stamp'][field]=replacement
        with pytest.raises(ValueError):closure.validate_receipt(changed,current,1)
    for changed in (None,{},dict(value,extra=True)):
        with pytest.raises(ValueError):closure.validate_receipt(changed,current,1)


def control_step(engine,action):
    with engine.begin() as connection:
        assert rm._lock(connection)
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+30)
        current=rm.state(connection);result=action(connection,current)
        connection.execute(update(rm.control).values(version=current['version']+1))
    return result


def laboratory_ack(engine):
    def apply(connection,_current):
        for source in list(connection.scalars(select(raw.changes.c.source_id).distinct())):
            page=raw.change_page(connection,source)
            assert raw.acknowledge(connection,page)['acknowledged']==len(page)
    control_step(engine,apply)


@pytest.fixture
def model(ref_db):
    engine,tables=ref_db
    if engine.dialect.name!='postgresql':pytest.skip('PostgreSQL original operational fence')
    with engine.begin() as connection:
        main.RestoreAttempt.__table__.create(connection,checkfirst=True)
        main.Task.__table__.create(connection,checkfirst=True)
    completed(engine,tables)
    with engine.begin() as connection:
        connection.execute(tables['transfer_dispatch_batches'].update().where(tables['transfer_dispatch_batches'].c.id==1)
            .values(host_capacity_reason='original 😀 tail',reason=''))
    reference.configure(engine,1);assert finish(engine)['state']=='INPUTS_CAPTURED'
    candidate(engine,full_curve=True)
    # The candidate helper isolates comparison and does not create the private
    # producer/retirement headers needed to authorize HTTP text continuations.
    with engine.begin() as connection:
        publication.document.metadata.create_all(connection)
        publication.retention.metadata.create_all(connection)
        connection.execute(publication.document.documents.insert().values(
            tenant_id=rm.state(connection)['tenant_id'],generation='b'*32,protocol=1,
            root_generation=rm.state(connection)['generation'],source_id=1,source_version=3,
            sampled_at=AT,computed_at=AT,input_checksum='4'*64,checksum='e'*64,body_json='{}'))
    preparation.request(engine)
    for _ in range(60):
        control_step(engine,lambda connection,current:preparation.advance(connection,current,limit=20))
        with engine.connect() as connection:
            if preparation.ready(connection,rm.state(connection)):break
    else:pytest.fail('Raw preparation did not finish')
    control_step(engine,lambda connection,_current:(
        attempt_epoch.install(connection),task_epoch.install(connection)))
    closure.request(engine,1,max_members=100)
    for _ in range(180):
        control_step(engine,lambda connection,current:closure.advance(connection,current,limit=20))
        laboratory_ack(engine)
        with engine.connect() as connection:
            state=closure.status(connection,rm.state(connection),1)
        if state['state'] not in {'WORKING','BACKOFF'}:break
    else:pytest.fail('Original closure did not finish: '+str(state))
    assert state['closure_complete'],state
    return engine,tables


def after_retirement(engine):
    for _ in range(100):
        state=tick(engine,limit=20)
        if state['phase']=='METADATA':return state
    pytest.fail('Reference did not retire the previous diagnostic request')


def test_complete_same_point_independent_comparison_matches_but_never_promotes(model):
    engine,_=model
    result=reference.configure(engine,1)
    assert not result['matches'] and not result['original_fence_complete']
    assert 'raw_fence' in row(engine)['reference']
    result=finish(engine,limit=10)
    assert result['state']=='INPUTS_CAPTURED' and result['matches'],result
    assert result['comparison_state']=='MATCH' and result['original_fence_complete'] and result['independent_comparison_complete']
    assert not result['promoted'] and not result['readers_enabled']
    with engine.connect() as connection:
        current=rm.state(connection)
        outcome=reference.captured_report_comparison(connection,current,row(engine))
        assert outcome['matches'] and outcome['full_text_comparison_complete']
        assert connection.execute(select(rm.routes)).first() is None


def test_foreign_change_before_capture_refuses_to_reuse_a_pre_change_closure(model):
    engine,tables=model
    with engine.begin() as connection:
        connection.execute(tables['objects'].update().where(tables['objects'].c.id==4).values(size_bytes=18))
    with pytest.raises(ValueError):reference.configure(engine,1)
    assert 'raw_fence' not in row(engine)['reference']


def test_change_after_original_read_rolls_back_page_and_marks_reference_stale(model,monkeypatch):
    engine,tables=model
    reference.configure(engine,1);after_retirement(engine)
    original=reference.originals.Originals.metadata
    def raced(reader):
        value=original(reader)
        with engine.begin() as writer:
            writer.execute(tables['objects'].update().where(tables['objects'].c.id==4).values(size_bytes=18))
        return value
    monkeypatch.setattr(reference.originals.Originals,'metadata',raced)
    state=tick(engine,limit=10)
    assert state['state']=='STALE' and state['error_code']=='REFERENCE_RAW_FENCE_CHANGED'
    assert state['phase']=='METADATA' and not state['matches']
    with engine.connect() as connection:
        assert connection.execute(select(reference.documents).where(reference.documents.c.request_id==state['request_id'])).first() is None


def test_parent_tuple_change_is_detected_even_when_public_version_and_payload_are_identical(model):
    engine,_=model
    reference.configure(engine,1);after_retirement(engine)
    with engine.begin() as connection:
        connection.execute(update(rm.snapshots).where(rm.snapshots.c.scope_type==reference.publication.SCOPE)
            .values(payload_json=rm.snapshots.c.payload_json))
    state=tick(engine,limit=10)
    assert state['state']=='STALE' and state['error_code']=='REFERENCE_RAW_FENCE_CHANGED'
    assert not state['original_fence_complete']


def test_replacing_closure_invalidates_reference_before_new_replay_is_emitted(model):
    engine,_=model
    reference.configure(engine,1);after_retirement(engine)
    assert closure.request(engine,1)['phase']=='CLEAR'
    state=tick(engine,limit=10)
    assert state['state']=='STALE' and state['error_code']=='REFERENCE_RAW_FENCE_CHANGED'


def test_complete_status_is_readonly_and_a_later_change_is_not_current_match(model):
    engine,tables=model
    reference.configure(engine,1);assert finish(engine,limit=10)['matches']
    with engine.connect() as connection:
        transaction=connection.begin();connection.exec_driver_sql('SET TRANSACTION READ ONLY')
        sql=[]
        event.listen(connection,'before_cursor_execute',lambda _c,_cu,statement,*_a:sql.append(' '.join(statement.lower().split())))
        assert reference.status(connection,rm.state(connection),1)['matches']
        assert all(statement.startswith('select ') for statement in sql)
        assert not any(' from '+kind+' ' in statement for statement in sql for kind in raw.TRACKED)
        transaction.rollback()
    with engine.begin() as connection:
        connection.execute(tables['objects'].update().where(tables['objects'].c.id==4).values(size_bytes=18))
    with engine.connect() as connection:state=reference.status(connection,rm.state(connection),1)
    assert state['state']=='INPUTS_CAPTURED' and state['comparison_state']=='STALE'
    assert not state['matches'] and not state['original_fence_complete']


@pytest.mark.parametrize('mutation',['metadata','series','text_tail'])
def test_a_valid_original_fence_does_not_turn_a_signed_wrong_candidate_into_match(model,mutation):
    engine,_=model
    def body_change(body,history):
        if mutation=='metadata':body['closure']['destination_differences']['extras']+=1
        if mutation=='series':history['points'][-1]['average_mbps']+=1
    def text_change(values):
        if mutation=='text_tail':values['host_capacity_reason']+=' wrong signed tail'
    candidate(engine,full_curve=True,mutation=body_change,text_mutation=text_change,revision='3'*32)
    reference.configure(engine,1)
    result=finish(engine,limit=10)
    assert result['state']=='INPUTS_CAPTURED' and result['original_fence_complete'],result
    assert result['comparison_state']=='MISMATCH' and not result['matches']
    with engine.connect() as connection:assert connection.execute(select(rm.routes)).first() is None


def test_explicit_promotion_uses_only_current_full_proof_and_get_never_recalculates(model,monkeypatch):
    engine,tables=model
    reference.configure(engine,1);assert finish(engine,limit=10)['matches']
    checked=publication.configure_reader(engine,1)
    assert checked['matches'] and not checked['enabled'] and not checked['promoted']
    approved=publication.configure_reader(engine,1,promote=True)
    assert approved['enabled'] and approved['promoted'] and approved['matches']
    def forbidden(*_a,**_kw):raise AssertionError('A promoted GET must not calculate or compare')
    monkeypatch.setattr(main,'source_completion_statistics',forbidden)
    monkeypatch.setattr(reference,'configure',forbidden)
    with Session(engine) as session:body=main.source_completion_report(1,session)
    assert body['read_model']['availability']=='AVAILABLE'
    with engine.begin() as connection:
        connection.execute(tables['objects'].update().where(tables['objects'].c.id==4).values(size_bytes=18))
    with Session(engine) as session:stale=main.source_completion_report(1,session)
    assert stale['read_model']['availability']=='STALE'
    assert 'SOURCE_ORIGINAL_INPUTS_PENDING' in stale['read_model']['reason_codes']
    assert stale['completion_publication']==body['completion_publication']
    assert not publication.configure_reader(engine,1,demote=True)['enabled']


def test_stale_reference_cannot_enable_the_reader(model):
    engine,_=model
    reference.configure(engine,1);assert finish(engine,limit=10)['matches']
    with engine.begin() as connection:
        connection.execute(update(rm.snapshots).where(rm.snapshots.c.scope_type==publication.SCOPE).values(payload_json=rm.snapshots.c.payload_json))
    with pytest.raises(rm.ProjectionUnavailable,match='independente'):publication.configure_reader(engine,1,promote=True)
    with engine.connect() as connection:assert connection.execute(select(rm.routes)).first() is None


def test_promoted_get_refuses_change_between_its_two_freshness_checks(model,monkeypatch):
    engine,tables=model
    reference.configure(engine,1);assert finish(engine,limit=10)['matches']
    publication.configure_reader(engine,1,promote=True)
    original=publication._freshness
    changed=False
    def raced(connection,current,source,stamp):
        nonlocal changed
        result=original(connection,current,source,stamp)
        if not changed:
            changed=True
            with engine.begin() as writer:
                writer.execute(tables['objects'].update().where(tables['objects'].c.id==4).values(size_bytes=18))
        return result
    monkeypatch.setattr(publication,'_freshness',raced)
    with Session(engine) as session:
        with pytest.raises(HTTPException) as error:main.source_completion_report(1,session)
    assert changed and error.value.status_code==503


def test_native_change_during_promotion_rolls_back_the_flag(model,monkeypatch):
    engine,tables=model
    reference.configure(engine,1);assert finish(engine,limit=10)['matches']
    from app import console_wave_report_gate as admission
    original=admission._write_flag
    def raced(*args,**kwargs):
        original(*args,**kwargs)
        with engine.begin() as writer:
            writer.execute(tables['objects'].update().where(tables['objects'].c.id==4).values(size_bytes=18))
    monkeypatch.setattr(admission,'_write_flag',raced)
    with pytest.raises(reference.Changed):publication.configure_reader(engine,1,promote=True)
    with engine.connect() as connection:assert connection.execute(select(rm.routes)).first() is None
