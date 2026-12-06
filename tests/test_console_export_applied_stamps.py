"""Private paid ledger fences: bounded derived reads, never CSV completeness."""
import json
import time
from types import SimpleNamespace

import pytest
from sqlalchemy import event,inspect,select,update

from app import console_read_models as rm,console_export_original_versions as versions
from app import console_export_jobs as jobs,console_export_inputs as inputs,console_generation_context as context
from test_console_export_original_versions import original,pricing_postgres,prepare,unit,stamp


@pytest.fixture
def applied(original):
    engine,tables=original;prepare(engine,('objects',));rm.metadata.create_all(engine)
    previous=stamp(engine)
    with engine.begin() as connection:
        connection.execute(rm.control.insert().values(id=1,tenant_id='applied',capture_tenant_id='canonical',
            capture_enabled=True,baseline_complete=True,state='SHADOW',generation='a'*32,version=7,updated_at=rm.now()))
        connection.execute(rm.ledger.insert().values(tenant_id='applied',entity_type='objects',entity_id=1,
            payload_json=rm.dumps(dict(s=11,w=11,b=5,**{versions.APPLIED_KEY:previous}))))
    return SimpleNamespace(engine=engine,tables=tables,previous=previous)


def read(applied,identities=(1,)):
    with unit(applied.engine) as (connection,budget):
        return versions.read_applied(connection,rm.state(connection),'objects',identities,budget)


def replace(applied,body):
    with applied.engine.begin() as connection:connection.execute(update(rm.ledger).values(payload_json=body))


def test_applied_revision_is_not_reloaded_from_newer_original_and_read_does_not_enqueue(applied):
    with applied.engine.begin() as connection:connection.execute(update(applied.tables['objects']).values(tags_json='newer'))
    assert stamp(applied.engine)!=applied.previous
    assert read(applied)['stamps']=={1:applied.previous}
    with applied.engine.connect() as connection:assert connection.execute(select(rm.changes)).first() is None


def test_one_full_page_is_prepaid_with_fixed_root_ceiling_and_never_reads_original_rows(applied):
    identities=list(range(1,versions.MAX_APPLIED_PAGE+1))
    with applied.engine.begin() as connection:
        connection.execute(rm.ledger.insert(),[dict(tenant_id='applied',entity_type='objects',entity_id=identity,
            payload_json=rm.dumps({versions.APPLIED_KEY:dict(applied.previous,identity_id=identity)}))
            for identity in identities[1:]])
    queries=[]
    def observe(_c,_cur,query,*_a):queries.append(' '.join(query.lower().split()))
    event.listen(applied.engine,'before_cursor_execute',observe)
    try:
        with unit(applied.engine,entities=len(identities)) as (connection,budget):
            result=versions.read_applied(connection,rm.state(connection),'objects',identities,budget)
            assert budget.used_entities==len(identities) and budget.used_bytes<=inputs.MAX_UNIT_BYTES
    finally:event.remove(applied.engine,'before_cursor_execute',observe)
    assert list(result['stamps'])==identities and result['missing_ids']==[]
    ledger_queries=[query for query in queries if 'from '+rm.ledger.name in query]
    assert len(ledger_queries)==1 and 'case when' in ledger_queries[0]
    assert not any('from objects ' in query for query in queries)


@pytest.mark.parametrize('body',[
    'null','[]','{bad',
    '{"x":1,"x":2}',
    '{"x":NaN}','{"x":1e10000}',
    '{"x":"'+'x'*versions.APPLIED_BYTES+'"}',
    '{"x":"'+'😀'*(versions.APPLIED_BYTES//2)+'"}',
])
def test_malformed_duplicate_nonfinite_and_oversized_packets_are_not_adopted(applied,body):
    replace(applied,body)
    with pytest.raises(jobs.Unavailable,match='APPLIED_PACKET'):read(applied)


@pytest.mark.parametrize('changed',[dict(identity_id=2),dict(kind='tasks'),dict(protocol=2),dict(protocol=True)])
def test_wrong_identity_kind_or_stamp_protocol_is_not_accepted(applied,changed):
    replace(applied,json.dumps({versions.APPLIED_KEY:dict(applied.previous,**changed)}))
    with pytest.raises(jobs.Unavailable):read(applied)


def test_unprepared_and_missing_ledger_identities_are_distinct_without_zeros(applied):
    replace(applied,'{"s":11}')
    result=read(applied,(1,999))
    assert result['stamps']=={1:None} and result['missing_ids']==[999]


def test_request_targets_physical_generation_without_touching_canonical_domain_inbox(applied):
    with unit(applied.engine) as (connection,budget):
        current=rm.state(connection)
        receipt=versions.request_applied_refresh(connection,current,'objects',[1],budget)
        assert receipt['root_namespace']=='applied'
    with applied.engine.connect() as connection:
        row=connection.execute(select(rm.changes)).mappings().one()
        assert row['tenant_id']=='applied' and row['entity_id']==1 and not row['bootstrap']
        assert connection.scalar(select(applied.tables['objects'].c.tags_json))=='initial'
    assert read(applied)['stamps']=={1:applied.previous}  # Request is not an acknowledgement.


@pytest.mark.parametrize('options',[dict(state='SUSPENDED'),dict(capture_enabled=False),dict(baseline_complete=False)])
def test_unready_root_cannot_request_or_read_admission_fences(applied,options):
    with applied.engine.begin() as connection:connection.execute(update(rm.control).values(**options))
    with pytest.raises(inputs.Deferred,match='POINT_CHANGED'):read(applied)
    with unit(applied.engine) as (connection,budget),pytest.raises(inputs.Deferred,match='POINT_CHANGED'):
        versions.request_applied_refresh(connection,rm.state(connection),'objects',[1],budget)


def test_candidate_context_and_invalid_or_over_budget_pages_cannot_enqueue(applied):
    for identities in ([],[True],[2,1],[1,1],list(range(1,versions.MAX_APPLIED_PAGE+2))):
        with unit(applied.engine) as (connection,budget),pytest.raises(ValueError):
            versions.request_applied_refresh(connection,rm.state(connection),'objects',identities,budget)
    with unit(applied.engine) as (connection,budget):
        current=rm.state(connection)
        with context.candidate(),pytest.raises(ValueError):
            versions.request_applied_refresh(connection,current,'objects',[1],budget)
    with unit(applied.engine,bytes=versions.VERIFY_BYTES) as (connection,budget),pytest.raises(inputs.Deferred):
        versions.request_applied_refresh(connection,rm.state(connection),'objects',[1],budget)
    with applied.engine.connect() as connection:assert connection.execute(select(rm.changes)).first() is None


def test_dirty_root_unit_does_not_bless_a_previous_control_version_as_the_new_ledger_point(applied):
    with unit(applied.engine) as (connection,budget):
        current=rm.state(connection);transaction=connection.get_transaction()
        connection.info['console_export_copy_work']=(transaction,0)
        with pytest.raises(inputs.Deferred,match='BOUNDARY_PENDING'):
            versions.read_applied(connection,current,'objects',[1],budget)
        connection.info['console_export_capture_boundary']=transaction
        assert versions.read_applied(connection,current,'objects',[1],budget)['stamps']=={1:applied.previous}


def test_exhausted_deadline_after_ledger_read_refuses_ack_and_removes_sql_guard(applied):
    with unit(applied.engine) as (connection,budget):
        current=rm.state(connection)
        def expire(_c,_cur,query,*_a):
            if 'from '+rm.ledger.name in ' '.join(query.lower().split()):budget.deadline=time.monotonic()-1
        event.listen(connection,'after_cursor_execute',expire)
        try:
            with pytest.raises(inputs.Deferred):versions.read_applied(connection,current,'objects',[1],budget)
        finally:event.remove(connection,'after_cursor_execute',expire)
        assert connection.scalar(select(1))==1


def test_deadline_after_enqueue_rolls_back_the_request_before_acknowledgement(applied):
    with unit(applied.engine) as (connection,budget):
        current=rm.state(connection)
        def expire(_c,_cur,query,*_a):
            if 'insert into '+rm.changes.name in query.lower():budget.deadline=time.monotonic()-1
        event.listen(connection,'after_cursor_execute',expire)
        try:
            with pytest.raises(inputs.Deferred):versions.request_applied_refresh(connection,current,'objects',[1],budget)
        finally:event.remove(connection,'after_cursor_execute',expire)
        assert connection.execute(select(rm.changes)).first() is None


def test_postgres_busy_root_defers_without_waiting_for_its_transaction(applied):
    if applied.engine.dialect.name!='postgresql':pytest.skip('Real PostgreSQL advisory transaction contention')
    with applied.engine.begin() as blocker:
        assert rm._lock(blocker)
        with unit(applied.engine) as (connection,budget),pytest.raises(inputs.Deferred,match='ROOT_BUSY'):
            versions.read_applied(connection,rm.state(connection),'objects',[1],budget)


def test_global_original_revisions_and_job_owned_blocks_are_not_generation_gc_targets():
    from app import console_generation_cleanup as cleanup,console_export_object_inputs as captured
    for table in (*versions.metadata.tables.values(),*captured.metadata.tables.values()):
        assert table.name not in cleanup.TABLES
        with pytest.raises(ValueError,match='Unknown projection cleanup table'):cleanup._table(table.name)


def test_optional_root_probe_isolates_damaged_metadata_without_repair_or_poisoned_transaction(applied):
    with applied.engine.begin() as connection:
        connection.exec_driver_sql('ALTER TABLE console_export_original_control RENAME COLUMN tracking TO unavailable_tracking')
    with applied.engine.begin() as connection:
        assert versions.root_columns(connection,'objects')==()
        assert connection.scalar(select(1))==1
        columns={column['name'] for column in inspect(connection).get_columns(versions.control.name)}
        assert 'tracking' not in columns and 'unavailable_tracking' in columns
