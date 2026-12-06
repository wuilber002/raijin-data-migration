"""Private inventory jobs use the real shared Root queue, not manual phases."""
from datetime import timedelta
import time
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import delete,inspect,select,text,update

from app import console_export_runtime as runtime,console_export_resources as resources
from app import console_export_jobs as jobs,console_export_store as files,console_export_inputs as inputs
from app import console_export_inventory_snapshot as frozen,console_export_inventory_integrity as integrity
from app import console_export_spool as spool,console_export_spool_integrity as spool_integrity
from app import console_export_lifecycle as lifecycle,console_read_models as rm
from test_console_export_native_inventory import inventory,source,original,pricing_postgres,expected
from test_console_export_inventory_snapshot import apply_source,add


@pytest.fixture
def worker(inventory,tmp_path,monkeypatch,request):
    clock=[jobs.now()];monkeypatch.setattr(jobs,'now',lambda:clock[0])
    store=files.Store(tmp_path/'root-inventory');store.initialize();store.bind_identity('d'*32)
    config=runtime.Config(store,'a'*64,'b'*32,'d'*32)
    lifecycle.metadata.create_all(inventory.engine)
    with inventory.engine.begin() as connection:
        assert inputs.install(connection) and spool_integrity.install(connection)
        resources.configure(connection,tenant='normalized-rows',binding=config.binding,enabled=True,
            policy=resources.Policy(min_free_bytes=1,retry_seconds=1))
        row=resources.request(connection,binding=config.binding,owner=7,kind='source-inventory',scope=11,
            request_key=uuid4().hex,byte_limit=getattr(request,'param',2*files.PART_BYTES),
            input_limit=8*files.PART_BYTES,retention_seconds=3600)
    monkeypatch.setattr(runtime,'configured',lambda:config)
    return SimpleNamespace(engine=inventory.engine,inventory=inventory,store=store,config=config,clock=clock,
        identity=row['job_id'],expected=expected(inventory))


def state(value):
    with value.engine.connect() as connection:return jobs.get(connection,value.identity,tenant='normalized-rows',owner=7)


def tick(value,*,limit=1,boundary=True,rollback=False):
    # Like consume(), explicitly BEGIN on SQLite before any nested savepoint.
    # engine.begin() alone allows SQLite to commit an outermost SAVEPOINT,
    # making an injected outer rollback test a different transaction contract.
    with rm.projection_transaction(value.engine) as connection:
        deadline=time.monotonic()+15
        connection.info['console_projection_budget']=(connection.get_transaction(),deadline)
        assert rm._lock(connection)
        if boundary:connection.info['console_export_capture_boundary']=connection.get_transaction()
        result=runtime.guarded_advance(connection,rm.state(connection),jobs.now(),limit,deadline=deadline)
        assert 0<=result<=limit
        if rollback:raise RuntimeError('lost shared Root acknowledgement')
    value.clock[0]+=timedelta(seconds=2)
    return result


def finish(value,*,limit=1):
    for _ in range(200):
        row=state(value)
        if row['state'] not in jobs.ACTIVE:
            assert row['state']=='READY',row['error_code']
            return row
        assert tick(value,limit=limit)
    pytest.fail('Root inventory did not finish: '+str(state(value)['state']))


def output(value,row):
    return b''.join(jobs.output(value.engine,value.store,row,signing_key=value.config.signing_key,
        signing_generation=value.config.signing_generation))


@pytest.mark.parametrize('limit',[1,100])
def test_real_root_queue_captures_serializes_signs_and_releases_each_writer_lease(worker,limit):
    value=worker;row=finish(value,limit=limit)
    assert output(value,row)==value.expected and row['next_part']==1 and row['point']['rows']==1
    assert row['lease_token'] is None
    assert runtime.ADAPTERS==frozenset({'source-report'}) and 'source-inventory' in runtime.INTERNAL_ADAPTERS
    with value.engine.connect() as connection:
        assert spool._buffer(connection,value.identity)['state']=='DONE'
        assert resources.reservation(connection,value.identity)['state']=='LIVE'
        assert resources.state(connection)['reserved_jobs']==1
        assert connection.execute(select(inputs.frames)).first() is None


def test_capture_waits_for_applied_quiet_boundary_then_stops_reserving_after_freeze(worker):
    value=worker
    assert tick(value,boundary=False)
    with value.engine.connect() as connection:
        assert frozen._frame(connection,value.identity) is None
        allocation=resources.reservation(connection,value.identity)
        assert allocation['wait_code']=='EXPORT_INVENTORY_BOUNDARY_PENDING'
        assert jobs._time(allocation['next_at'])<=jobs._time(allocation['last_served_at'])
        assert runtime.quiet_turn_pending(connection,rm.state(connection),jobs.now())
    for _ in range(20):
        tick(value)
        with value.engine.connect() as connection:
            frame=frozen._frame(connection,value.identity)
            if frame['state']=='FROZEN':
                assert not runtime.quiet_turn_pending(connection,rm.state(connection),jobs.now());break
    else:pytest.fail('Input never froze')
    assert output(value,finish(value))==value.expected


def test_preparation_damage_pauses_without_ddl_or_files_or_implicit_repair(worker):
    value=worker
    with value.engine.begin() as connection:
        name=spool.chunks.name+'_update_guard'
        connection.exec_driver_sql('ALTER TABLE '+spool.chunks.name+' DISABLE TRIGGER '+name
            if value.engine.dialect.name=='postgresql' else 'DROP TRIGGER '+name)
        before=set(inspect(connection).get_table_names())
    tick(value)
    with value.engine.connect() as connection:
        row=state(value)
        assert row['state']=='PREPARING' and row['lease_token'] is None and row['point'] is None
        assert resources.reservation(connection,value.identity)['wait_code']=='EXPORT_INVENTORY_PREPARATION_REQUIRED'
        assert frozen._frame(connection,value.identity) is None and not spool_integrity.ready(connection)
        assert set(inspect(connection).get_table_names())==before
    assert not (value.store.root/value.identity).exists()


def test_pending_large_cell_is_visible_and_resumes_same_job_after_a_supported_revision(worker):
    value=worker
    with value.engine.begin() as connection:
        connection.execute(update(value.inventory.tables['objects']).values(tags_json='x'*40000))
    apply_source(value.inventory)
    for _ in range(10):
        tick(value)
        with value.engine.connect() as connection:
            allocation=resources.reservation(connection,value.identity)
            if allocation['wait_code']=='EXPORT_INVENTORY_STREAM_REQUIRED':break
    else:pytest.fail('Unsupported input was not reported')
    row=state(value)
    assert row['state']=='PREPARING' and row['point'] is None and row['next_part']==0 and row['lease_token'] is None
    assert jobs._time(allocation['next_at'])>jobs._time(allocation['last_served_at'])
    assert not (value.store.root/value.identity).exists()
    with value.engine.begin() as connection:
        connection.execute(update(value.inventory.tables['objects']).values(tags_json='supported new revision'))
    apply_source(value.inventory);value.expected=expected(value.inventory)
    assert output(value,finish(value))==value.expected


def test_future_input_protocol_is_quarantined_without_failing_or_relabeling_job(worker):
    value=worker;tick(value)
    with value.engine.begin() as connection:
        definition=next(item for item in integrity.definitions(connection) if item[0] is frozen.frames and item[1]=='update')
        name=definition[2]
        connection.exec_driver_sql('ALTER TABLE '+frozen.frames.name+' DISABLE TRIGGER '+name
            if value.engine.dialect.name=='postgresql' else 'DROP TRIGGER '+name)
        connection.execute(update(frozen.frames).values(protocol=999))
        if value.engine.dialect.name=='postgresql':connection.exec_driver_sql('ALTER TABLE '+frozen.frames.name+' ENABLE TRIGGER '+name)
        else:connection.execute(text(definition[4]))
    tick(value)
    with value.engine.connect() as connection:
        assert state(value)['state']=='PREPARING'
        assert resources.reservation(connection,value.identity)['wait_code']=='EXPORT_JOURNAL_RETRY'
        assert connection.scalar(select(frozen.frames.c.protocol))==999
    assert not (value.store.root/value.identity).exists()


@pytest.mark.parametrize('worker',[128],indirect=True)
def test_output_quota_failure_never_exposes_partial_csv_and_retires_all_inputs(worker):
    value=worker
    for _ in range(30):
        tick(value)
        if state(value)['state']=='FAILED':break
    else:pytest.fail('Byte admission failure was not fenced')
    row=state(value)
    assert row['error_code']=='EXPORT_BYTE_ADMISSION_EXCEEDED' and row['next_part']==0
    assert not (value.store.root/value.identity).exists()
    for _ in range(40):
        tick(value)
        with value.engine.connect() as connection:
            if resources.reservation(connection,value.identity)['state']=='RELEASED':break
    else:pytest.fail('Failed export retained quota after physical cleanup')
    with value.engine.connect() as connection:
        assert resources.state(connection)['reserved_jobs']==0 and frozen._frame(connection,value.identity) is None


def test_published_part_survives_outer_rollback_and_replays_without_duplicate_bytes(worker):
    value=worker
    for _ in range(30):
        tick(value)
        with value.engine.connect() as connection:
            if jobs._intent(connection,value.identity,0) is not None:break
    else:pytest.fail('Output intent not reached')
    with pytest.raises(RuntimeError,match='lost shared Root'):tick(value,rollback=True)
    assert state(value)['next_part']==0
    assert output(value,finish(value))==value.expected


def test_new_source_waits_for_applied_source_packet_instead_of_certifying_zero(worker):
    value=worker
    with value.engine.begin() as connection:
        connection.execute(value.inventory.tables['sources'].insert().values(id=11))
        connection.execute(delete(rm.ledger).where(rm.ledger.c.entity_type=='sources'))
    tick(value)
    with value.engine.connect() as connection:
        assert state(value)['state']=='PREPARING'
        assert resources.reservation(connection,value.identity)['wait_code']=='EXPORT_INVENTORY_SCOPE_PREPARING'
        connection.rollback()
    with value.engine.begin() as connection:
        connection.execute(rm.ledger.insert().values(tenant_id=rm.state(connection)['tenant_id'],
            entity_type='sources',entity_id=11,payload_json='{}'))
    assert output(value,finish(value))==value.expected


def test_old_json_inputs_cannot_be_mixed_into_a_private_inventory_job(worker):
    value=worker;at=jobs.now()
    with value.engine.begin() as connection:
        connection.execute(inputs.frames.insert().values(input_id=value.identity,protocol=inputs.VERSION,
            tenant_id='normalized-rows',kind='source-report',scope_id=11,root_namespace='inventory-root',
            root_generation='a'*32,root_version=1,root_contract=rm.CONTRACT_VERSION,sampled_at=at,captured_at=at,
            state='NORMALIZING',raw_body='{}',raw_chars=2,raw_bytes=2,next_fragment=0,chain=inputs.INITIAL_CHAIN,
            parser_json='{}',verified_parts=0,verified_bytes=0,verified_chain=inputs.INITIAL_CHAIN,node_count=0))
    tick(value)
    assert state(value)['state']=='FAILED' and state(value)['error_code']=='EXPORT_INPUT_FORMAT_CONFLICT'
    with value.engine.connect() as connection:
        assert frozen._frame(connection,value.identity) is None
        assert connection.execute(select(inputs.frames.c.input_id)).scalar_one()==value.identity
    assert not (value.store.root/value.identity).exists()


def test_default_mebibyte_packing_is_preserved_by_the_shared_root_queue(worker):
    value=worker
    with value.engine.begin() as connection:
        connection.execute(update(value.inventory.tables['objects']).values(tags_json='"'*30000))
    apply_source(value.inventory)
    for identity in range(2,20):add(value.inventory,identity)
    value.expected=expected(value.inventory);assert len(value.expected)>files.PART_BYTES
    ready=finish(value,limit=100)
    assert ready['next_part']==2 and output(value,ready)==value.expected
    with value.engine.connect() as connection:
        assert jobs._intent(connection,value.identity,0)['size_bytes']==files.PART_BYTES
