"""Historical reports are recomputed from sealed inputs in a new namespace."""
from datetime import timedelta
import json
import time

import pytest
from sqlalchemy import delete,event,select,text,update

from app import console_read_models as rm,console_generation_context as scope
from app import console_source_completion_replay as replay,console_source_completion_builds as builds
from test_console_source_completion_document import (model,base_model,context_model,frame_model,receipt_model,
    pricing_postgres,root,seed,finish,mutate,payload,AT)


def prepared(engine):
    old,_=seed(engine,3);finish(engine,old)
    with root(engine) as (connection,current):
        candidate=dict(connection.execute(select(rm.control)).mappings().one(),id=2,
            tenant_id='candidate-source',generation='b'*32)
        connection.execute(rm.control.insert().values(**candidate))
        new=replay.begin(connection,current,old)
    return old,new


def drive(engine,generation,limit=1):
    for _ in range(1200):
        with root(engine) as (connection,current):
            connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+2)
            used=replay.advance(connection,current,generation,limit=limit)
            assert 0<=used<=limit
            with scope.candidate():row=replay._get(connection,rm.state(connection),generation)
            if row['state'] in {'MATCH','MISMATCH'}:return dict(row)
        if engine.dialect.name=='postgresql':engine.dispose()
    pytest.fail('Historical replay did not finish')


def test_sealed_source_is_recomputed_after_live_rediscovery_and_different_namespace_has_no_ledger(model):
    old,new=prepared(model)
    with root(model) as (connection,current):
        mutate(connection,current,'sources',1,payload('sources',status='DISCOVERING'))
        mutate(connection,current,'objects',1,payload('objects',size_bytes=7,state='FAILED'))
        for identity in (1,2,1000):mutate(connection,current,'transfer_lane_segments',identity,None)
        # No precomputed folds may be copied to candidate.
        assert connection.execute(select(builds.jobs).where(builds.jobs.c.tenant_id=='candidate-source')).first() is None
        assert replay.protects(connection,current,old)
    statements=[]
    def record(_c,_cu,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(model,'before_cursor_execute',record)
    try:result=drive(model,new)
    finally:event.remove(model,'before_cursor_execute',record)
    assert result['state']=='MATCH'
    assert not any(' from '+table+' ' in sql for sql in statements for table in (
        'objects','transfer_queue_items','sources','transfer_lane_segments','console_read_contributions','console_read_membership'))
    with root(model) as (connection,current):
        assert replay.protects(connection,current,old)
        replay.release(connection,current,new)
        assert not replay.protects(connection,current,old)
        with scope.candidate():
            target=rm.state(connection)
            assert connection.execute(select(rm.ledger).where(rm.ledger.c.tenant_id==target['tenant_id'])).first() is None
            assert builds._get(connection,target,new)['summary']['current_bytes']==2**60+780


@pytest.mark.parametrize('fault',['crash','deadline'])
def test_copied_input_page_and_cursor_rollback_as_one_unit(model,monkeypatch,fault):
    old,new=prepared(model)
    original=replay._page
    def crash(*args,**kwargs):
        result=original(*args,**kwargs)
        if fault=='crash':raise RuntimeError('after copied input page')
        connection=args[0]
        connection.info['console_projection_budget']=(connection.get_transaction(),0)
        return result
    monkeypatch.setattr(replay,'_page',crash)
    with root(model) as (connection,current):
        with scope.candidate():before=dict(replay._get(connection,rm.state(connection),new))
        with pytest.raises(RuntimeError if fault=='crash' else rm.ProjectionUnavailable):
            replay.advance(connection,current,new,limit=1)
        with scope.candidate():assert dict(replay._get(connection,rm.state(connection),new))==before
        assert connection.execute(select(builds.frames.copies).where(builds.frames.copies.c.tenant_id=='candidate-source')).first() is None
    monkeypatch.setattr(replay,'_page',original)
    assert drive(model,new)['state']=='MATCH'


def test_changed_frozen_input_is_recomputed_and_compared_not_hidden_by_copied_totals(model):
    old,new=prepared(model)
    for _ in range(100):
        with root(model) as (connection,current):
            replay.advance(connection,current,new,limit=2)
            with scope.candidate():row=replay._get(connection,rm.state(connection),new)
            if row['state']=='REPLAYING':break
    else:pytest.fail('Replay did not reach independent folding')
    with root(model) as (connection,current):
        with scope.candidate():
            target=rm.state(connection)
            assert builds._get(connection,target,new)['summary']['current_bytes']==0
            table=builds.contexts.copies
            key=(*builds.contexts._key(table,target,new),table.c.entity_type=='objects',table.c.entity_id==1)
            value=json.loads(connection.scalar(select(table.c.payload_json).where(*key)))
            value['completion_input']['size_bytes']=7
            connection.execute(update(table).where(*key).values(payload_json=rm.dumps(value)))
    assert drive(model,new)['state']=='MISMATCH'
    with root(model) as (connection,current):
        assert builds._get(connection,current,old)['summary']['current_bytes']==2**60+780
        with scope.candidate():assert builds._get(connection,rm.state(connection),new)['summary']['current_bytes']==784


def test_active_or_unknown_replay_pin_prevents_source_retention_until_explicit_cancel(model,monkeypatch):
    from app import console_source_completion_retention as retention
    from app import console_source_completion_driver as driver
    old,new=prepared(model)
    with root(model) as (connection,current):
        driver.metadata.create_all(connection)
        retention.metadata.create_all(connection)
        retention.retire(connection,current,old,1)
        connection.execute(update(retention.retired).values(not_before=AT-timedelta(days=1)))
        assert retention.advance(connection,current,limit=1)==1
        held=connection.execute(select(retention.retired)).mappings().one()
        assert (held['state'],held['table_index'],held['failures'],held['error_code'])==('WORKING',0,0,'REPLAY_INPUT_PINNED')
        with pytest.raises(retention.ReplayInputHeld,match='protege'):
            retention._protected(connection,current,dict(generation=old,source_id=1))
        with scope.candidate():target=rm.state(connection)
        connection.execute(update(replay.jobs).where(*replay._key(target,new)).values(protocol=99,state='RELEASED'))
        assert replay.protects(connection,current,old)
        connection.execute(update(replay.jobs).where(*replay._key(target,new)).values(protocol=1,state='COPYING'))
        replay.release(connection,current,new,cancel=True)
        assert not replay.protects(connection,current,old)
    clock=rm.now();monkeypatch.setattr(rm,'now',lambda:clock+timedelta(seconds=31))
    with root(model) as (connection,current):
        assert retention.advance(connection,current,limit=1)==1
        assert connection.execute(select(driver.document.documents).where(driver.document.documents.c.generation==old)).first() is None


def test_pin_existence_uses_partial_index_among_many_released_attempts(model):
    if model.dialect.name!='postgresql':pytest.skip('PostgreSQL natural planner')
    old,new=prepared(model)
    with root(model) as (connection,current):
        with scope.candidate():target=rm.state(connection)
        template=dict(replay._get(connection,target,new))
        connection.execute(update(replay.jobs).where(*replay._key(target,new)).values(state='RELEASED'))
        for first in range(1,10001,500):
            connection.execute(replay.jobs.insert(),[dict(template,generation=f'{identity:032x}',state='RELEASED')
                for identity in range(first,first+500)])
        connection.execute(replay.jobs.insert().values(**dict(template,generation='c'*32,protocol=99,state='RELEASED')))
        connection.execute(text('ANALYZE console_source_completion_replays'))
        query=select(replay.jobs.c.generation).where(replay.jobs.c.source_tenant==current['tenant_id'],
            replay.jobs.c.source_generation==old,replay.PINNED).limit(1)
        plan=connection.scalar(text('EXPLAIN (FORMAT JSON) '+str(query.compile(dialect=model.dialect,
            compile_kwargs={'literal_binds':True}))))
        encoded=json.dumps(plan)
        assert 'ix_source_completion_replay_pin' in encoded and 'Seq Scan' not in encoded and 'Sort' not in encoded
        assert replay.protects(connection,current,old)


def test_unknown_input_protocol_preserves_original_pin_and_unadvanced_copy_page(model):
    old,new=prepared(model)
    with root(model) as (connection,current):
        table=builds.frames.copies
        connection.execute(update(table).where(table.c.generation==old).values(protocol=99))
        before=list(connection.execute(select(table).where(table.c.generation==old)))
        with scope.candidate():target=rm.state(connection);checkpoint=dict(replay._get(connection,target,new))
        with pytest.raises(ValueError,match='protocol'):replay.advance(connection,current,new,limit=1)
        assert dict(replay._get(connection,target,new))==checkpoint
        assert list(connection.execute(select(table).where(table.c.generation==old)))==before
        assert connection.execute(select(table).where(table.c.generation==new)).first() is None
        assert replay.protects(connection,current,old)


def test_small_context_packets_use_entity_budget_without_paying_source_profile_worst_case(model):
    # Synthetic unrelated COW before-images isolate packing, not graph closure.
    old,new=prepared(model)
    with root(model) as (connection,current):
        builds.contexts._store(connection,current,old,'objects',{
            identity:payload('objects',2,wave_id=55) for identity in range(400,600)})
    for _ in range(20):
        with root(model) as (connection,current):
            with scope.candidate():row=replay._get(connection,rm.state(connection),new)
            if row['table_index']==1:break
            replay.advance(connection,current,new,limit=100)
    else:pytest.fail('Frame copy did not reach context inputs')
    with root(model) as (connection,current):
        before=row['copied']
        assert replay.advance(connection,current,new,limit=100)==100
        with scope.candidate():after=replay._get(connection,rm.state(connection),new)
        assert after['copied']-before==100 and json.loads(after['cursor_json'])[0]=='objects'
