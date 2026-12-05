"""Active-source throughput freezes only its two histories, never inventory."""
import time
import json

import pytest
from sqlalchemy import event,select,update

from app import console_source_series_inputs as capture,console_source_series as series
from app import console_read_models as rm,console_completion_contexts as contexts
from app import console_completion_membership as membership
from test_console_source_series import (model as base_model,context_model,frame_model,receipt_model,
    pricing_postgres,root,payload,mutate as original_mutate,AT,segment,native)


@pytest.fixture
def model(base_model):
    with root(base_model) as (connection,current):
        capture.metadata.create_all(connection)
        series.install(connection)
        for kind in capture.KINDS:
            for identity in (1,2,1000):original_mutate(connection,current,kind,identity,None)
    return base_model


def mutate(connection,current,kind,identity,value):
    raw=connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.tenant_id==current['tenant_id'],
        rm.ledger.c.entity_type==kind,rm.ledger.c.entity_id==identity))
    capture.observe(connection,current,{(kind,identity):value},{(kind,identity):raw})
    original_mutate(connection,current,kind,identity,value)


def seed(engine,segments,measurements,*,limit=1500,frozen=None):
    with root(engine) as (connection,current):
        for kind,data in zip(capture.KINDS,(segments,measurements)):
            for identity,item in data.items():
                item=dict(item);owner=item.pop('source_id',1)
                mutate(connection,current,kind,identity,payload(kind,owner,**item))
        mutate(connection,current,'sources',1,payload('sources',status='DISCOVERING',completion_estimate_json=json.dumps(frozen or {})))
        mutate(connection,current,'runtime_settings',1,payload('runtime_settings',max_throughput_mbps=limit))
        return capture.begin(connection,current,1)['generation']


def seal(engine,generation):
    for _ in range(100):
        with root(engine) as (connection,current):
            connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+2)
            if capture._get(connection,current,generation)['state']=='SEALED':return
            assert capture.advance(connection,current,generation,limit=1)==1
        if engine.dialect.name=='postgresql':engine.dispose()
    pytest.fail('Throughput capture did not seal')


def drive(engine,generation,*,resolution=180,limit=5):
    for _ in range(3000):
        with root(engine) as (connection,current):
            connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+2)
            job=series._get(connection,current,generation,resolution)
            if job['phase']=='DONE':return job
            assert 0<series.advance(connection,current,generation,resolution=resolution,limit=limit)<=limit
        if engine.dialect.name=='postgresql':engine.dispose()
    pytest.fail('Throughput-only series did not finish')


@pytest.mark.parametrize('resolution',[24,180,360])
def test_series_matches_native_arithmetic_for_active_source_without_objects_or_completion_context(model,monkeypatch,resolution):
    segments={1:segment(1,0,10,2**60+3),2:segment(1,1,9,700),3:segment(2,20,25),1000:segment(9,0,50,source_id=2)}
    measurements={1:dict(observed_at=AT,aggregate_mbps=3000.,active_workers=3),
        2:dict(observed_at=AT,aggregate_mbps=1000.,active_workers=1),
        1000:dict(observed_at=AT,aggregate_mbps=10.,active_workers=1,source_id=2)}
    statements=[]
    ledger_kinds=[]
    def record(_c,_cu,sql,parameters,*_args):
        statements.append(' '.join(sql.lower().split()))
        if sql.lstrip().lower().startswith('select') and 'console_read_contributions' in sql.lower():
            ledger_kinds.extend(parameters.values() if isinstance(parameters,dict) else parameters)
    event.listen(model,'before_cursor_execute',record)
    try:
        generation=seed(model,segments,measurements)
        with root(model) as (connection,current):
            assert connection.execute(select(contexts.jobs)).first() is None
            # Never use this narrower seal as evidence of full delivery.
            with pytest.raises(rm.ProjectionUnavailable):contexts._get(connection,current,generation)
        seal(model,generation)
        with root(model) as (connection,current):
            series.begin(connection,current,generation,resolution=resolution,input_kind='throughput')
        drive(model,generation,resolution=resolution,limit=1)
        with root(model) as (connection,current):result=series.result(connection,current,generation,resolution=resolution)
    finally:event.remove(model,'before_cursor_execute',record)
    assert result==native(monkeypatch,segments,measurements,resolution,limit=1500)
    assert not any(' from '+name+' ' in sql for sql in statements for name in ('objects','transfer_queue_items','transfer_lane_segments','transfer_lane_measurements'))
    assert not any(value in {'objects','waves','transfer_queue_items','transfer_dispatch_batches'}
        for value in ledger_kinds if isinstance(value,str))


def test_same_point_survives_moves_deletion_corrections_and_late_low_ids(model,monkeypatch):
    segments={1:segment(1,0,10),2:segment(2,20,25),1000:segment(3,40,50,source_id=2)}
    measurements={1:dict(observed_at=AT,aggregate_mbps=2200.,active_workers=2),
        1000:dict(observed_at=AT,aggregate_mbps=10.,active_workers=1,source_id=2)}
    generation=seed(model,segments,measurements)
    with root(model) as (connection,current):
        mutate(connection,current,capture.KINDS[0],1,payload(capture.KINDS[0],2,**segment(1,5,6)))
        mutate(connection,current,capture.KINDS[0],2,None)
        mutate(connection,current,capture.KINDS[0],7,payload(capture.KINDS[0],1,**segment(7,90,95)))
        mutate(connection,current,capture.KINDS[0],1000,payload(capture.KINDS[0],1,**segment(3,50,60)))
        mutate(connection,current,capture.KINDS[1],1,None)
        mutate(connection,current,'runtime_settings',1,payload('runtime_settings',max_throughput_mbps=100))
    seal(model,generation)
    with root(model) as (connection,current):
        series.begin(connection,current,generation,input_kind='throughput')
        assert capture._head(connection,current)['capturing_generation'] is None
    drive(model,generation,limit=1)
    with root(model) as (connection,current):result=series.result(connection,current,generation)
    assert result==native(monkeypatch,segments,measurements,limit=1500)


def test_capture_page_cursor_and_rows_rollback_after_deadline(model,monkeypatch):
    generation=seed(model,{1:segment()}, {})
    original=capture._store
    def expired(connection,*args,**kwargs):
        original(connection,*args,**kwargs)
        connection.info['console_projection_budget']=(connection.get_transaction(),0)
    monkeypatch.setattr(capture,'_store',expired)
    with root(model) as (connection,current):
        before=capture._get(connection,current,generation)
        with pytest.raises(rm.ProjectionUnavailable):capture.advance(connection,current,generation,limit=1)
        assert capture._get(connection,current,generation)==before
        assert connection.execute(select(capture.rows)).first() is None
    monkeypatch.setattr(capture,'_store',original)
    seal(model,generation)


def test_unknown_capture_is_not_overwritten_or_used_as_full_context(model):
    generation=seed(model,{1:segment()}, {})
    with root(model) as (connection,current):
        connection.execute(update(capture.jobs).where(capture.jobs.c.generation==generation).values(protocol=999))
        before=list(connection.execute(select(capture.jobs)))
        mutate(connection,current,capture.KINDS[0],1,None)
        assert list(connection.execute(select(capture.jobs)))==before
        with pytest.raises(rm.ProjectionUnavailable):capture.begin(connection,current,1)
        with pytest.raises(rm.ProjectionUnavailable):series.begin(connection,current,generation,input_kind='throughput')


def test_corrupt_before_image_aborts_only_capture_and_releases_head(model):
    generation=seed(model,{1:segment()}, {})
    with root(model) as (connection,current):
        capture.observe(connection,current,{(capture.KINDS[0],1):None},{(capture.KINDS[0],1):'not-json'})
        assert capture._get(connection,current,generation)['state']=='ABORTED'
        assert capture._head(connection,current)['capturing_generation'] is None
        with pytest.raises(rm.ProjectionUnavailable):capture.page(connection,current,generation,capture.KINDS[0])
        assert capture.begin(connection,current,1)['generation']!=generation


def test_frozen_zero_link_limit_and_empty_active_history_keep_native_contract(model,monkeypatch):
    generation=seed(model,{}, {},frozen={'schema':3,'link_mbps':0})
    seal(model,generation)
    with root(model) as (connection,current):series.begin(connection,current,generation,input_kind='throughput')
    drive(model,generation,limit=1)
    with root(model) as (connection,current):result=series.result(connection,current,generation)
    assert result==native(monkeypatch,{}, {},frozen={'schema':3,'link_mbps':0},limit=1500)
    assert result['limit_mbps']==0 and result['points']==[]


def test_unknown_series_input_protocol_cannot_reinterpret_an_existing_point(model):
    generation=seed(model,{1:segment()}, {})
    seal(model,generation)
    with root(model) as (connection,current):
        series.begin(connection,current,generation,input_kind='throughput')
        connection.execute(update(series.jobs).values(input_kind='future'))
        before=list(connection.execute(select(series.jobs)))
        with pytest.raises(rm.ProjectionUnavailable):series.advance(connection,current,generation,limit=1)
        assert list(connection.execute(select(series.jobs)))==before


def test_private_input_read_respects_byte_admission_even_with_large_requested_page(model):
    generation=seed(model,{1:segment()}, {})
    seal(model,generation)
    limits=[]
    def record(_c,_cu,sql,parameters,*_args):
        if sql.lower().startswith('select console_source_series_input_rows.entity_id'):
            limits.extend(parameters.values() if isinstance(parameters,dict) else parameters)
    event.listen(model,'before_cursor_execute',record)
    try:
        with root(model) as (connection,current):
            assert len(capture.page(connection,current,generation,capture.KINDS[0],limit=1000)['items'])==1
    finally:event.remove(model,'before_cursor_execute',record)
    assert capture.PAGE_BYTES//capture.MAX_PACKET+1 in limits and 1001 not in limits


def test_expired_begin_rolls_back_header_and_capture_head_together(model,monkeypatch):
    original=rm._upsert
    def expired(connection,table,*args,**kwargs):
        result=original(connection,table,*args,**kwargs)
        if table is capture.heads:connection.info['console_projection_budget']=(connection.get_transaction(),0)
        return result
    monkeypatch.setattr(rm,'_upsert',expired)
    with root(model) as (connection,current):
        before=list(connection.execute(select(capture.heads)))
        with pytest.raises(rm.ProjectionUnavailable):capture.begin(connection,current,1)
        assert list(connection.execute(select(capture.heads)))==before
        assert connection.execute(select(capture.jobs)).first() is None


def test_sealed_capture_cannot_be_cancelled_and_reading_it_never_writes(model):
    generation=seed(model,{1:segment()}, {})
    seal(model,generation)
    statements=[]
    def record(_c,_cu,sql,*_args):statements.append(sql.lstrip().lower())
    event.listen(model,'before_cursor_execute',record)
    try:
        with root(model) as (connection,current):
            with pytest.raises(rm.ProjectionUnavailable):capture.abort(connection,current,generation,ValueError())
            assert capture._get(connection,current,generation)['state']=='SEALED'
            assert len(capture.page(connection,current,generation,capture.KINDS[0])['items'])==1
    finally:event.remove(model,'before_cursor_execute',record)
    assert not any(sql.startswith(('insert ','update ','delete ')) for sql in statements)


def test_postgres_naturally_seeks_only_the_source_membership(model):
    if model.dialect.name!='postgresql':pytest.skip('Natural PostgreSQL query plan')
    generation=seed(model,{1:segment()}, {})
    with root(model) as (connection,current):
        connection.execute(membership.rows.insert(),[dict(tenant_id=current['tenant_id'],entity_type=capture.KINDS[0],
            entity_id=identity,protocol=membership.VERSION,valid=True,source_id=2,wave_id=None) for identity in range(2000,12000)])
        connection.exec_driver_sql('ANALYZE console_completion_membership')
        queries=[]
        def record(_c,_cu,sql,parameters,*_args):
            if sql.lower().startswith('select console_completion_membership.entity_id'):queries.append((sql,parameters))
        event.listen(connection,'before_cursor_execute',record)
        try:
            connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+2)
            assert capture.advance(connection,current,generation,limit=1)==1
        finally:event.remove(connection,'before_cursor_execute',record)
        assert len(queries)==1
        sql,parameters=queries[0]
        plan=connection.exec_driver_sql('EXPLAIN (FORMAT JSON) '+sql,parameters).scalar_one()
        encoded=json.dumps(plan)
        assert 'ix_console_completion_membership_source' in encoded
        assert 'Seq Scan' not in encoded and 'Sort' not in encoded
