"""Throughput replay proves input completeness, not copied output equality."""
import json
import time
from datetime import timedelta

import pytest
from sqlalchemy import delete,event,select,update

from app import console_read_models as rm,console_generation_context as context
from app import console_source_series_inputs as capture,console_source_series_replay as replay
from app import console_source_series as series,console_source_series_driver as driver
from test_console_source_series_inputs import (model as input_model,base_model,context_model,frame_model,receipt_model,
    pricing_postgres,root,seed,seal,segment,payload,mutate,AT,drive as drive_series)


@pytest.fixture
def model(input_model):
    with root(input_model) as (connection,current):
        replay.metadata.create_all(connection);driver.metadata.create_all(connection)
        candidate=dict(connection.execute(select(rm.control)).mappings().one(),id=2,tenant_id='candidate-series',
            generation='b'*32,version=40)
        connection.execute(rm.control.insert().values(**candidate))
    return input_model


def prepared(engine):
    old=seed(engine,{1:segment(1,0,10,2**60+3)},
        {1:dict(observed_at=AT,aggregate_mbps=2000.,active_workers=2)},limit=1500)
    seal(engine,old)
    with root(engine) as (connection,current):new=replay.begin(connection,current,old)
    return old,new


def drive(engine,generation):
    for _ in range(100):
        with root(engine) as (connection,current):
            connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+2)
            used=replay.advance(connection,current,generation,limit=1)
            assert 0<=used<=1
            with context.candidate():row=replay._get(connection,rm.state(connection),generation)
            if row['state'] in {'MATCH','MISMATCH'}:return dict(row)
        if engine.dialect.name=='postgresql':engine.dispose()
    pytest.fail('Certified throughput input replay did not finish')


def test_replay_rebuilds_the_same_dense_certificate_and_series_without_live_ledger(model):
    old,new=prepared(model)
    with root(model) as (connection,current):
        mutate(connection,current,capture.KINDS[0],1,None)
        mutate(connection,current,capture.KINDS[1],1,payload(capture.KINDS[1],1,observed_at=AT,aggregate_mbps=7.,active_workers=1))
        original=capture._get(connection,current,old)
        before=capture.certificates.require(connection,current,original)
        assert replay.protects(connection,current,old)
        series.begin(connection,current,old,resolution=24,input_kind='throughput')
    drive_series(model,old,resolution=24,limit=1)
    with root(model) as (connection,current):reference=series.result(connection,current,old,resolution=24)
    statements=[]
    def record(_c,_cu,sql,*_a):statements.append(' '.join(sql.lower().split()))
    event.listen(model,'before_cursor_execute',record)
    try:
        assert drive(model,new)['state']=='MATCH'
        with root(model) as (connection,current):
            with context.candidate():
                target=rm.state(connection);header=capture._get(connection,target,new)
                after=capture.certificates.require(connection,target,header)
                assert header['source_version']==40 and header['sampled_at']==original['sampled_at']
                assert after['source_version']==40 and after['checksum']!=before['checksum']
                assert all(after[name]==before[name] for name in ('row_count','data_sha256','header_sha256'))
                assert connection.execute(select(series.jobs).where(series.jobs.c.tenant_id==target['tenant_id'])).first() is None
                series.begin(connection,target,new,resolution=24,input_kind='throughput')
        for _ in range(500):
            with root(model) as (connection,current):
                with context.candidate():
                    target=rm.state(connection)
                    if series._get(connection,target,new,24)['phase']=='DONE':
                        assert series.result(connection,target,new,resolution=24)==reference
                        break
                    series.advance(connection,target,new,resolution=24,limit=1)
        else:pytest.fail('Recomputed candidate series did not finish')
    finally:event.remove(model,'before_cursor_execute',record)
    assert not any(' from '+name+' ' in sql for sql in statements for name in (
        'objects','transfer_queue_items','transfer_lane_segments','transfer_lane_measurements',
        'console_read_contributions','console_completion_membership'))


@pytest.mark.parametrize('side',['original','candidate'])
@pytest.mark.parametrize('mutation',['delete','modify'])
def test_deleted_or_modified_frozen_inputs_fail_dense_comparison_even_when_they_do_not_change_graph(model,side,mutation):
    def corrupt(connection,current,generation):
        key=(*capture._key(capture.rows,current,generation),capture.rows.c.entity_type==capture.KINDS[1])
        if mutation=='delete':connection.execute(delete(capture.rows).where(*key))
        else:
            raw=json.loads(connection.scalar(select(capture.rows.c.payload_json).where(*key)))
            raw['completion_input']['active_workers']=2
            connection.execute(update(capture.rows).where(*key).values(payload_json=rm.dumps(raw)))
    old=seed(model,{1:segment()}, {1:dict(observed_at=AT,aggregate_mbps=0.,active_workers=1)})
    seal(model,old)
    with root(model) as (connection,current):
        new=replay.begin(connection,current,old)
        if side=='original':corrupt(connection,current,old)
    if side=='candidate':
        for _ in range(20):
            with root(model) as (connection,current):
                replay.advance(connection,current,new,limit=1)
                with context.candidate():
                    target=rm.state(connection);row=replay._get(connection,target,new)
                    if row['state']=='CERTIFYING':
                        corrupt(connection,target,new)
                        break
        else:pytest.fail('Replay copy did not finish')
    result=drive(model,new)
    assert result['state']=='MISMATCH'
    with root(model) as (connection,current):
        with context.candidate():
            target=rm.state(connection)
            assert capture._get(connection,target,new)['state']=='ABORTED'
            with pytest.raises(rm.ProjectionUnavailable):series.begin(connection,target,new,input_kind='throughput')


def test_replay_page_and_cursor_rollback_together_after_deadline(model,monkeypatch):
    old,new=prepared(model)
    original=capture._decode
    def expired(row,kind):
        result=original(row,kind)
        connection=active[0];connection.info['console_projection_budget']=(connection.get_transaction(),0)
        return result
    active=[];monkeypatch.setattr(capture,'_decode',expired)
    with root(model) as (connection,current):
        active.append(connection)
        with context.candidate():target=rm.state(connection);before=dict(replay._get(connection,target,new))
        with pytest.raises(rm.ProjectionUnavailable):replay.advance(connection,current,new,limit=1)
        assert dict(replay._get(connection,target,new))==before
        assert connection.execute(select(capture.rows).where(*capture._key(capture.rows,target,new))).first() is None
    monkeypatch.setattr(capture,'_decode',original)
    assert drive(model,new)['state']=='MATCH'


def test_replay_pin_delays_retention_then_explicit_release_allows_progress(model):
    old,new=prepared(model)
    with root(model) as (connection,current):
        driver._retire(connection,current,old,1)
        connection.execute(update(driver.retired).values(not_before=rm.now()-timedelta(seconds=1)))
        intent=connection.execute(select(driver.retired)).mappings().one()
        assert driver._retired_page(connection,current,intent,1)==1
        assert connection.scalar(select(driver.retired.c.error_code))=='REPLAY_INPUT_PINNED'
        replay.release(connection,current,new,cancel=True)
        assert not replay.protects(connection,current,old)
        intent=connection.execute(select(driver.retired)).mappings().one()
        assert driver._retired_page(connection,current,intent,1)==1
        assert connection.scalar(select(driver.retired.c.table_index))==1


def test_legacy_seal_is_readable_but_never_claimed_as_certified_replay_input(model):
    old=seed(model,{1:segment()}, {})
    seal(model,old)
    with root(model) as (connection,current):
        connection.execute(update(capture.jobs).where(*capture._key(capture.jobs,current,old)).values(seal_version=0))
        assert capture._get(connection,current,old)['state']=='SEALED'
        with pytest.raises(rm.ProjectionUnavailable,match='DENSE_FENCE_REQUIRED'):replay.begin(connection,current,old)
        assert connection.execute(select(replay.jobs)).first() is None


def test_expired_pin_release_rolls_back_and_preserves_replay_authority(model):
    old,new=prepared(model)
    with root(model) as (connection,current):
        with context.candidate():target=rm.state(connection);before=dict(replay._get(connection,target,new))
        def expire(_c,_cu,sql,*_a):
            if sql.lower().startswith('update console_source_series_input_replays '):
                connection.info['console_projection_budget']=(connection.get_transaction(),0)
        event.listen(connection,'after_cursor_execute',expire)
        try:
            with pytest.raises(rm.ProjectionUnavailable):replay.release(connection,current,new,cancel=True)
        finally:event.remove(connection,'after_cursor_execute',expire)
        assert dict(replay._get(connection,target,new))==before
        assert replay.protects(connection,current,old)


def test_future_replay_is_preserved_and_keeps_original_inputs_pinned(model):
    old,new=prepared(model)
    with root(model) as (connection,current):
        with context.candidate():target=rm.state(connection)
        connection.execute(update(replay.jobs).where(*replay._key(target,new)).values(protocol=999,state='RELEASED'))
        before=list(connection.execute(select(replay.jobs)))
        assert replay.protects(connection,current,old)
        with pytest.raises(rm.ProjectionUnavailable):replay.advance(connection,current,new,limit=1)
        with pytest.raises(rm.ProjectionUnavailable):replay.release(connection,current,new,cancel=True)
        assert list(connection.execute(select(replay.jobs)))==before


def test_postgres_naturally_seeks_replay_pin_among_ten_thousand_released_receipts(model):
    if model.dialect.name!='postgresql':pytest.skip('Natural PostgreSQL partial-index plan')
    old,new=prepared(model)
    with root(model) as (connection,current):
        sample=dict(connection.execute(select(replay.jobs)).mappings().one())
        connection.execute(replay.jobs.insert(),[dict(sample,generation=f'{number:032x}',state='RELEASED')
            for number in range(10000)])
        connection.exec_driver_sql('ANALYZE console_source_series_input_replays')
        queries=[]
        def record(_c,_cu,sql,parameters,*_a):queries.append((sql,parameters))
        event.listen(connection,'before_cursor_execute',record)
        try:assert replay.protects(connection,current,old)
        finally:event.remove(connection,'before_cursor_execute',record)
        assert len(queries)==1
        sql,parameters=queries[0]
        plan=json.dumps(connection.exec_driver_sql('EXPLAIN (FORMAT JSON) '+sql,parameters).scalar_one())
        assert 'ix_source_series_replay_pin' in plan and 'Seq Scan' not in plan and 'Sort' not in plan


def test_postgres_replay_copy_and_dense_seal_seek_only_the_exact_frozen_point(model):
    if model.dialect.name!='postgresql':pytest.skip('Natural PostgreSQL frozen-input seek plan')
    old,new=prepared(model)
    with root(model) as (connection,current):
        sample=dict(connection.execute(select(capture.rows).where(*capture._key(capture.rows,current,old)).limit(1)).mappings().one())
        connection.execute(capture.rows.insert(),[dict(sample,tenant_id='foreign',generation='f'*32,entity_id=identity)
            for identity in range(1,10001)])
        connection.exec_driver_sql('ANALYZE console_source_series_input_rows')
        queries=[]
        def record(_c,_cu,sql,parameters,*_a):
            if sql.lower().startswith('select ') and 'from console_source_series_input_rows ' in ' '.join(sql.lower().split()):
                queries.append((sql,parameters))
        event.listen(connection,'before_cursor_execute',record)
        try:assert replay.advance(connection,current,new,limit=1)==1
        finally:event.remove(connection,'before_cursor_execute',record)
        assert len(queries)==1
        sql,parameters=queries[0]
        plan=json.dumps(connection.exec_driver_sql('EXPLAIN (FORMAT JSON) '+sql,parameters).scalar_one())
        assert 'console_source_series_input_rows_pkey' in plan and 'Seq Scan' not in plan and 'Sort' not in plan
    for _ in range(10):
        with root(model) as (connection,current):
            with context.candidate():target=rm.state(connection);row=replay._get(connection,target,new)
            if row['state']=='CERTIFYING':break
            replay.advance(connection,current,new,limit=1)
    else:pytest.fail('Replay did not reach certification')
    with root(model) as (connection,current):
        assert replay.advance(connection,current,new,limit=1)==1  # Create the certificate receipt.
        queries=[]
        event.listen(connection,'before_cursor_execute',record)
        try:assert replay.advance(connection,current,new,limit=1)==1
        finally:event.remove(connection,'before_cursor_execute',record)
        assert len(queries)==1
        sql,parameters=queries[0]
        plan=json.dumps(connection.exec_driver_sql('EXPLAIN (FORMAT JSON) '+sql,parameters).scalar_one())
        assert 'console_source_series_input_rows_pkey' in plan and 'Seq Scan' not in plan and 'Sort' not in plan
