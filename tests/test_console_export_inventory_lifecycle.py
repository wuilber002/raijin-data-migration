"""Real inventory inputs/output/pins retire through the shared lifecycle."""
from copy import copy
from datetime import timedelta
import re
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import event,inspect,select,text,update

from app import console_export_lifecycle as lifecycle,console_export_jobs as jobs
from app import console_export_resources as resources,console_export_inputs as inputs
from app import console_export_store as files,console_export_runtime as runtime,console_read_models as rm
from app import console_export_native_inventory as adapter,console_export_spool as spool
from app import console_export_spool_integrity as spool_integrity
from app import console_export_inventory_snapshot as frozen,console_export_inventory_integrity as frozen_integrity
from app import console_export_object_inputs as bodies
from test_console_export_native_inventory import (inventory,source,original,pricing_postgres,
    expected,step as render_step,complete as render_complete)
from test_console_export_inventory_snapshot import finish as capture,apply_source
from test_console_export_original_versions import unit


@pytest.fixture
def managed(inventory,tmp_path,monkeypatch):
    clock=[jobs.now()];monkeypatch.setattr(jobs,'now',lambda:clock[0])
    store=files.Store(tmp_path/'inventory-lifecycle');store.initialize();store.bind_identity('d'*32)
    config=runtime.Config(store,'a'*64,'b'*32,'d'*32)
    lifecycle.metadata.create_all(inventory.engine)
    with inventory.engine.begin() as connection:
        assert inputs.install(connection) and inputs.retirement_ready(connection)
        assert spool_integrity.install(connection)
        resources.configure(connection,tenant='normalized-rows',binding=config.binding,enabled=True,
            policy=resources.Policy(min_free_bytes=1,retry_seconds=1))
    monkeypatch.setattr(runtime,'configured',lambda:config)
    value=SimpleNamespace(engine=inventory.engine,inventory=inventory,store=store,config=config,clock=clock,
        expected=expected(inventory))
    request(value)
    return value


def request(value):
    with value.engine.begin() as connection:
        row=resources.request(connection,binding=value.config.binding,owner=7,kind='source-inventory',scope=11,
            request_key=uuid4().hex,byte_limit=2*files.PART_BYTES,input_limit=8*files.PART_BYTES,retention_seconds=3600)
        value.identity=row['job_id'];value.lease=jobs.claim(connection,value.identity)


def prepare(value,*,bind=True):
    with unit(value.engine) as (connection,budget):frozen.start(connection,rm.state(connection),value.lease,budget)
    capture(value.inventory,value.lease)
    if bind:
        with unit(value.engine) as (connection,budget):value.lease=adapter.bind(connection,value.lease,budget,_part_bytes=128)


def expire(value):
    with value.engine.begin() as connection:
        assert lifecycle.request_retirement(connection,value.config,value.identity,owner=7)


def turn(value,*,entities=100,shared=False):
    with unit(value.engine,entities=entities) as (connection,budget):
        if shared:
            assert rm._lock(connection)
            runtime.guarded_advance(connection,rm.state(connection),jobs.now(),entities,deadline=budget.deadline)
        else:lifecycle.retire(connection,rm.state(connection),value.identity,value.config,budget)
        return budget.used_entities


def reclaimed(value,*,entities=100,shared=False):
    stages=[]
    for _ in range(100):
        with value.engine.connect() as connection:
            ticket=lifecycle._ticket(connection,value.identity)
            if ticket:stages.append(ticket['stage'])
            row=resources.reservation(connection,value.identity)
            if row['state']=='RELEASED':return stages
            assert row['state']=='RETIRING'
            assert resources.state(connection)['reserved_jobs']>=1
        assert turn(value,entities=entities,shared=shared)<=entities
        value.clock[0]+=timedelta(seconds=2)
    pytest.fail('Inventory lifecycle did not finish: '+str(stages))


@pytest.mark.parametrize('entities',[1,100])
def test_all_physical_inputs_and_outputs_are_gone_before_quota_is_returned(managed,entities):
    value=managed;prepare(value);ready,body=render_complete(value)
    assert body==value.expected and ready['next_part']>1
    expire(value);turn(value,entities=1)
    assert (value.store.root/value.identity).exists()
    stages=reclaimed(value,entities=entities)
    assert {'PARTS','SPOOL','INVENTORY_INPUTS','FINALIZE','DONE'}.issubset(stages)
    with value.engine.connect() as connection:
        assert resources.state(connection)['reserved_jobs']==0
        assert resources._owner(connection,'normalized-rows',7)['input_bytes']==0
        for table in (jobs.parts,spool.buffers,spool.chunks,frozen.frames,frozen.members,bodies.owners,bodies.blocks):
            assert connection.execute(select(table.c.job_id).where(table.c.job_id==value.identity).limit(1)).first() is None
        # Canonical data is not part of generated-artifact retirement.
        assert connection.execute(select(value.inventory.tables['objects'])).first() is not None
    assert value.store.job_absent(value.identity,value.config.storage_identity)
    with unit(value.engine) as (connection,budget),pytest.raises(jobs.Unavailable,match='FENCED'):
        lifecycle.retire(connection,rm.state(connection),value.identity,value.config,budget)
    with value.engine.connect() as connection:assert resources.state(connection)['reserved_jobs']==0


@pytest.mark.parametrize('phase',['requested','capturing','stream-required','sealed','staging','planned','published'])
def test_cancellation_at_each_pre_ready_boundary_can_be_retired_with_quantum_one(managed,phase):
    value=managed
    if phase=='stream-required':
        with value.engine.begin() as connection:
            connection.execute(update(value.inventory.tables['objects']).values(tags_json='x'*40000))
        apply_source(value.inventory)
    if phase in {'capturing','stream-required'}:
        with unit(value.engine) as (connection,budget):frozen.start(connection,rm.state(connection),value.lease,budget)
        with unit(value.engine) as (connection,budget):frozen.advance(connection,rm.state(connection),value.lease,budget)
        if phase=='stream-required':
            with unit(value.engine) as (connection,budget):
                assert frozen.advance(connection,rm.state(connection),value.lease,budget)['phase']=='WAITING'
                assert bodies._owner(connection,value.identity)['next_ordinal']==0
    elif phase!='requested':
        prepare(value,bind=phase!='sealed')
        if phase in {'staging','planned','published'}:render_step(value,entities=1)
        if phase in {'planned','published'}:
            while render_step(value,entities=1)['phase']!='PLANNED':pass
        if phase=='published':assert render_step(value,entities=1)['phase']=='PUBLISHED'
    with value.engine.begin() as connection:
        assert resources.cancel(connection,value.identity,owner=7)
        resources.served(connection,value.identity,next_at=jobs.now(),retiring=True)
    reclaimed(value,entities=1)
    assert value.store.job_absent(value.identity,value.config.storage_identity)


def test_expiry_cleanup_is_executed_by_existing_root_child_without_live_adapter_enrollment(managed):
    value=managed;prepare(value);render_complete(value)
    assert 'source-inventory' not in runtime.ADAPTERS
    value.clock[0]+=timedelta(seconds=3601)
    with value.engine.begin() as connection:assert resources.expire(connection,value.identity)
    reclaimed(value,entities=1,shared=True)
    with value.engine.connect() as connection:assert resources.state(connection)['reserved_jobs']==0


def test_expired_download_pin_does_not_prove_a_live_reader_is_dead(managed):
    value=managed;prepare(value);render_complete(value)
    stream=lifecycle.Download(value.engine,value.config,value.identity,7)
    expire(value);value.clock[0]+=timedelta(seconds=lifecycle.PIN_SECONDS+5)
    try:
        turn(value,entities=1)
        with unit(value.engine) as (connection,budget):lifecycle.reap_pin(connection,stream.pin_id,value.config,budget)
        with value.engine.connect() as connection:
            assert lifecycle._any_pin(connection,value.identity)
            assert resources.state(connection)['reserved_jobs']==1
            assert spool._buffer(connection,value.identity) is not None
        with pytest.raises(inputs.Deferred,match='DOWNLOAD_ACTIVE'):turn(value)
        assert b''.join(stream.chunks())==value.expected
    finally:stream.close()
    reclaimed(value,entities=1)


@pytest.mark.parametrize('stage',['PARTS','SPOOL','INVENTORY_INPUTS'])
def test_outer_rollback_resumes_exact_stage_without_double_credit(managed,stage):
    value=managed;prepare(value)
    if stage=='SPOOL':render_step(value,entities=1)  # Actual staged bytes, not just an empty buffer.
    else:render_complete(value)
    expire(value);turn(value,entities=1)
    for _ in range(30):
        with value.engine.connect() as connection:
            if lifecycle._ticket(connection,value.identity)['stage']==stage:break
        turn(value,entities=1)
    else:pytest.fail('Target retirement stage not reached')
    with pytest.raises(RuntimeError,match='lost retirement acknowledgement'):
        with unit(value.engine,entities=1) as (connection,budget):
            lifecycle.retire(connection,rm.state(connection),value.identity,value.config,budget)
            raise RuntimeError('lost retirement acknowledgement')
    with value.engine.connect() as connection:
        assert lifecycle._ticket(connection,value.identity)['stage']==stage
        assert resources.state(connection)['reserved_jobs']==1
    reclaimed(value,entities=1)


def test_finalizer_cannot_bypass_retained_inputs_or_spool(managed):
    value=managed;prepare(value);render_step(value,entities=1);expire(value);turn(value,entities=1)
    with value.engine.begin() as connection:
        connection.execute(update(lifecycle.retirements).where(lifecycle.retirements.c.job_id==value.identity).values(stage='FINALIZE'))
    with pytest.raises(jobs.Unavailable,match='NOT_EMPTY'):turn(value,entities=1)
    with value.engine.connect() as connection:
        assert resources.state(connection)['reserved_jobs']==1
        assert resources.reservation(connection,value.identity)['state']=='RETIRING'
        assert frozen._frame(connection,value.identity) is not None and spool._buffer(connection,value.identity) is not None


def test_unknown_spool_child_protocol_holds_the_unit_and_all_remaining_quota(managed):
    value=managed;prepare(value);render_step(value,entities=1)
    with value.engine.begin() as connection:
        definition=next(item for item in spool_integrity.definitions(connection) if item[0] is spool.chunks and item[1]=='update')
        name=definition[2]
        connection.exec_driver_sql('ALTER TABLE '+spool.chunks.name+' DISABLE TRIGGER '+name
            if value.engine.dialect.name=='postgresql' else 'DROP TRIGGER '+name)
        connection.execute(update(spool.chunks).values(protocol=999))
        if value.engine.dialect.name=='postgresql':connection.exec_driver_sql('ALTER TABLE '+spool.chunks.name+' ENABLE TRIGGER '+name)
        else:connection.execute(text(definition[4]))
    expire(value);turn(value,entities=1)
    for _ in range(10):
        with value.engine.connect() as connection:
            if lifecycle._ticket(connection,value.identity)['stage']=='SPOOL':break
        turn(value,entities=1)
    with pytest.raises(jobs.Unavailable,match='CHUNK_INCOMPATIBLE'):turn(value)
    with value.engine.connect() as connection:
        assert connection.scalar(select(spool.chunks.c.protocol))==999
        assert resources.state(connection)['reserved_jobs']==1


def test_paused_resources_and_missing_guard_never_trigger_implicit_repair_or_cleanup(managed):
    value=managed;prepare(value);render_complete(value);expire(value)
    with value.engine.begin() as connection:connection.execute(update(resources.control).values(enabled=False))
    with pytest.raises(jobs.Unavailable,match='RESOURCES_UNAVAILABLE'):turn(value)
    with value.engine.begin() as connection:
        connection.execute(update(resources.control).values(enabled=True))
        name=spool.chunks.name+'_delete_guard'
        connection.exec_driver_sql('ALTER TABLE '+spool.chunks.name+' DISABLE TRIGGER '+name
            if value.engine.dialect.name=='postgresql' else 'DROP TRIGGER '+name)
        before=set(inspect(connection).get_table_names())
    with pytest.raises(jobs.Unavailable,match='GUARD_UNAVAILABLE'):turn(value)
    with value.engine.connect() as connection:
        assert not spool_integrity.ready(connection) and set(inspect(connection).get_table_names())==before
        assert resources.state(connection)['reserved_jobs']==1
    assert (value.store.root/value.identity).exists()


def test_retiring_one_job_preserves_the_other_jobs_input_and_reservation(managed):
    first=managed;prepare(first);render_complete(first)
    other=copy(first);request(other);prepare(other,bind=False)
    expire(first);reclaimed(first,entities=1)
    with first.engine.connect() as connection:
        assert resources.state(connection)['reserved_jobs']==1
        assert resources.reservation(connection,other.identity)['state']=='LIVE'
        assert frozen._frame(connection,other.identity)['state']=='SEALED'
        assert bodies._owner(connection,other.identity) is not None
        assert resources.reservation(connection,first.identity)['state']=='RELEASED'


def test_retirement_never_reads_original_inventory_or_retained_mebibyte_bodies(managed):
    value=managed;prepare(value);render_complete(value);expire(value)
    statements=[]
    def observe(_c,_cur,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(value.engine,'before_cursor_execute',observe)
    try:reclaimed(value,entities=1)
    finally:event.remove(value.engine,'before_cursor_execute',observe)
    assert not any(re.search(r'\b(?:from|join) (?:objects|sources|waves|tasks|events)\b',sql) for sql in statements)
    assert not any('console_export_object_blocks.body' in sql for sql in statements if sql.startswith('select'))


def test_future_inventory_frame_is_preserved_before_any_output_deletion(managed):
    value=managed;prepare(value);render_complete(value)
    with value.engine.begin() as connection:
        definition=next(item for item in frozen_integrity.definitions(connection) if item[0] is frozen.frames and item[1]=='update')
        name=definition[2]
        connection.exec_driver_sql('ALTER TABLE '+frozen.frames.name+' DISABLE TRIGGER '+name
            if value.engine.dialect.name=='postgresql' else 'DROP TRIGGER '+name)
        connection.execute(update(frozen.frames).values(protocol=999))
        if value.engine.dialect.name=='postgresql':connection.exec_driver_sql('ALTER TABLE '+frozen.frames.name+' ENABLE TRIGGER '+name)
        else:connection.execute(text(definition[4]))
    expire(value)
    with pytest.raises(jobs.Unavailable,match='FRAME_INCOMPATIBLE'):turn(value)
    with value.engine.connect() as connection:
        assert resources.state(connection)['reserved_jobs']==1
        assert connection.scalar(select(frozen.frames.c.protocol))==999
        assert connection.execute(select(jobs.parts.c.job_id)).first()
    assert (value.store.root/value.identity).exists()


def test_unknown_object_input_shape_holds_cleanup_without_adopting_new_columns(managed):
    value=managed;prepare(value);render_complete(value);expire(value)
    with value.engine.begin() as connection:
        connection.exec_driver_sql('ALTER TABLE console_export_object_blocks ADD COLUMN future_field TEXT')
    with pytest.raises(jobs.Unavailable,match='GUARD_UNAVAILABLE'):turn(value)
    with value.engine.connect() as connection:
        assert not bodies.ready(connection)
        assert resources.state(connection)['reserved_jobs']==1
        assert connection.execute(select(bodies.blocks.c.job_id)).first()
    assert (value.store.root/value.identity).exists()


def test_retirement_remains_valid_after_active_projection_generation_is_replaced(managed):
    value=managed;prepare(value);render_complete(value)
    with value.engine.begin() as connection:
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(
            tenant_id='replacement-root',capture_tenant_id='replacement-root',generation='e'*32,version=99))
    expire(value);reclaimed(value,entities=1,shared=True)
    with value.engine.connect() as connection:assert resources.state(connection)['reserved_jobs']==0
