"""Charged COW captures -> signed CSV -> pinned download -> bounded retirement."""
from datetime import timedelta
import json
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import delete, event, func, select, text, update
from sqlalchemy.exc import DBAPIError

from app import console_export_runtime as runtime, console_export_resources as resources
from app import console_export_jobs as jobs, console_export_inputs as old_inputs, console_export_lifecycle as lifecycle
from app import console_export_store as files, console_export_report_snapshot as frozen
from app import console_export_report_integrity as integrity, console_export_native_report as adapter
from app import console_read_models as rm
from test_console_export_report_snapshot import captured, native, pricing_postgres, unit, AT, cell

KEY='a'*64
GENERATION='d'*32


@pytest.fixture
def worker(captured,tmp_path,monkeypatch):
    for module in (jobs,resources,lifecycle):module.metadata.create_all(captured.engine)
    clock=[AT]
    monkeypatch.setattr(jobs,'now',lambda:clock[0])
    store=files.Store(tmp_path/'native-export-runtime');store.initialize();store.bind_identity('e'*32)
    config=runtime.Config(store,KEY,GENERATION,'e'*32)
    monkeypatch.setattr(runtime,'configured',lambda:config)
    with captured.engine.begin() as connection:
        old_inputs.install(connection)
        assert integrity.install(connection)
        connection.execute(rm.facts.checkpoint.insert().values(tenant_id='native-values',entity_type='sources',cursor_id=0,done=True))
        resources.configure(connection,tenant='logical-owner',binding=config.binding,enabled=True,
            policy=resources.Policy(min_free_bytes=1,retry_seconds=1))
        row=resources.request(connection,binding=config.binding,owner=7,kind='source-report',scope=11,
            request_key=uuid4().hex,byte_limit=4*1024**2,input_limit=16*1024**2,retention_seconds=3600)
    return SimpleNamespace(engine=captured.engine,backend=captured.backend,clock=clock,config=config,store=store,identity=row['job_id'])


def row(worker):
    with worker.engine.connect() as connection:return jobs.get(connection,worker.identity,tenant='logical-owner',owner=7)


def tick(worker,*,limit=1,boundary=True):
    with unit(worker) as (connection,current,budget):
        if boundary:connection.info['console_export_capture_boundary']=connection.get_transaction()
        result=runtime.guarded_advance(connection,current,jobs.now(),limit,deadline=budget.deadline)
        assert 0<=result<=limit
    worker.clock[0]+=timedelta(seconds=2)
    return result


def finish(worker,*,limit=1):
    for _ in range(100):
        result=row(worker)
        if result['state'] not in jobs.ACTIVE:
            assert result['state']=='READY',result['error_code']
            return result
        assert tick(worker,limit=limit)
    pytest.fail('Native Root child did not finish')


@pytest.mark.parametrize('limit',[1,100])
def test_real_native_child_has_no_json_report_input_and_generates_signed_legacy_csv(worker,limit):
    ready=finish(worker,limit=limit)
    body=b''.join(jobs.output(worker.engine,worker.store,ready,signing_key=KEY,signing_generation=GENERATION))
    assert body.startswith(b'source,wave_id,wave_name,') and b'wave-47' in body
    assert ready['checkpoint']['v']==2 and ready['point']['rows']==2
    with worker.engine.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(old_inputs.frames))==0
        assert connection.scalar(select(frozen.frames.c.state).where(frozen.frames.c.input_id==worker.identity))=='SEALED'


def test_new_point_waits_for_explicit_quiet_boundary_not_post_flush_old_version(worker):
    assert tick(worker,boundary=False)
    with worker.engine.connect() as connection:
        assert frozen._frame(connection,worker.identity) is None
        allocation=resources.reservation(connection,worker.identity)
        assert allocation['wait_code']=='EXPORT_REPORT_BOUNDARY_PENDING'
        assert jobs._time(allocation['next_at'])<=jobs._time(allocation['last_served_at'])
    assert finish(worker)['point']['root_version']==17


def test_real_cow_hook_keeps_before_images_and_uses_shared_byte_admission(worker):
    tick(worker)  # PREPARING -> native frame CAPTURING.
    with unit(worker) as (connection,current,budget):
        batch=dict(ledger={('objects',301):dict(w=31,s=11)},previous={('objects',301):dict(w=31,s=11)},
            deltas={('wave',31,'all:DISCOVERED:STANDARD'): {}})
        assert runtime.observe_root(connection,current,batch)>0
        assert 0<runtime._bytes_used(connection)<old_inputs.MAX_UNIT_BYTES
        connection.execute(rm.cells.update().where(rm.cells.c.scope_id==31).values(metrics_json=rm.dumps(dict(objects=99,bytes=990))))
        connection.execute(rm.control.update().values(version=18))
    ready=finish(worker)
    assert ready['point']['root_version']==17
    with worker.engine.connect() as connection:
        stored=json.loads(connection.scalar(select(frozen.rows.c.body).where(frozen.rows.c.input_id==worker.identity,frozen.rows.c.ordinal==0)))
        assert stored[4:6]==[2,20]


def test_cancel_mid_capture_is_fenced_then_retired_without_releasing_quota_early(worker):
    tick(worker)
    with worker.engine.begin() as connection:
        assert resources.cancel(connection,worker.identity,owner=7)
        assert resources.state(connection)['reserved_jobs']==1
    for _ in range(100):
        tick(worker)
        with worker.engine.connect() as connection:
            state=resources.reservation(connection,worker.identity)['state']
            if state=='RELEASED':break
            assert resources.state(connection)['reserved_jobs']==1
    else:pytest.fail('Native cancelled inputs were not retired')
    with worker.engine.connect() as connection:
        assert resources.state(connection)['reserved_jobs']==0
        assert frozen._frame(connection,worker.identity) is None
        assert connection.scalar(select(frozen.control.c.input_id)) is None


def test_ready_removal_waits_for_live_download_pin_and_then_releases_once(worker):
    ready=finish(worker)
    download=lifecycle.Download(worker.engine,worker.config,worker.identity,owner=7)
    try:
        with worker.engine.begin() as connection:
            assert lifecycle.request_retirement(connection,worker.config,worker.identity,owner=7)
        for _ in range(4):tick(worker)
        with worker.engine.connect() as connection:
            assert resources.state(connection)['reserved_jobs']==1
        # The pre-existing reader still owns the exact signed artifact.
        assert b''.join(download.chunks()).startswith(b'source,wave_id,')
    finally:download.close()
    for _ in range(100):
        tick(worker)
        with worker.engine.connect() as connection:
            if resources.reservation(connection,worker.identity)['state']=='RELEASED':break
    else:pytest.fail('Native ready job quota was not released')
    with worker.engine.connect() as connection:
        assert resources.state(connection)['reserved_jobs']==0
        assert frozen._frame(connection,worker.identity) is None
        for table in (frozen.rows,frozen.cells,frozen.waves):
            assert connection.execute(select(table.c.input_id).where(table.c.input_id==worker.identity).limit(1)).first() is None
    assert worker.store.job_absent(worker.identity,worker.config.storage_identity)


def test_copied_cell_before_images_are_erased_by_bounded_composite_keys(worker):
    tick(worker)
    with unit(worker) as (connection,current,budget):
        batch=dict(ledger={('objects',301):dict(w=31,s=11)},previous={},
            deltas={('wave',31,'all:DISCOVERED:STANDARD'): {}})
        runtime.observe_root(connection,current,batch)
        assert connection.scalar(select(func.count()).select_from(frozen.cells))==1
    finish(worker)
    with worker.engine.begin() as connection:
        lifecycle.request_retirement(connection,worker.config,worker.identity,owner=7)
    for _ in range(100):
        tick(worker)
        with worker.engine.connect() as connection:
            if resources.reservation(connection,worker.identity)['state']=='RELEASED':break
    else:pytest.fail('Composite-key COW cells were not retired')
    with worker.engine.connect() as connection:
        assert connection.scalar(select(func.count()).select_from(frozen.cells))==0
        assert resources.state(connection)['reserved_jobs']==0


def test_new_source_waits_for_first_applied_packet_instead_of_failing_or_inventing_zero(worker):
    with worker.engine.begin() as connection:
        raw=connection.scalar(select(rm.ledger.c.payload_json).where(rm.ledger.c.entity_type=='sources'))
        connection.execute(delete(rm.ledger).where(rm.ledger.c.entity_type=='sources'))
        connection.execute(text('CREATE TABLE sources(id BIGINT PRIMARY KEY)'))
        connection.execute(text('INSERT INTO sources(id) VALUES(11)'))
    tick(worker)
    assert row(worker)['state']=='PREPARING'
    with worker.engine.begin() as connection:
        assert resources.reservation(connection,worker.identity)['wait_code']=='EXPORT_REPORT_SCOPE_PREPARING'
        assert frozen._frame(connection,worker.identity) is None
        connection.execute(rm.ledger.insert().values(tenant_id='native-values',entity_type='sources',entity_id=11,payload_json=raw))
    assert finish(worker)['point']['rows']==2


def _frame_guard(connection,worker,*,restore=False,reject=False):
    name=frozen.frames.name+'_update_guard'
    if worker.backend=='postgresql':
        if restore:
            body=next(body for table,operation,_name,body,_create in integrity.definitions(connection)
                if table is frozen.frames and operation=='update')
            connection.execute(text(f'CREATE OR REPLACE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $fn${body}$fn$'))
        elif reject:
            connection.execute(text(f"CREATE OR REPLACE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $fn$BEGIN RAISE EXCEPTION 'operator guard'; END$fn$"))
        else:
            connection.execute(text(f'ALTER TABLE {frozen.frames.name} DISABLE TRIGGER {name}'))
        if restore:connection.execute(text(f'ALTER TABLE {frozen.frames.name} ENABLE TRIGGER {name}'))
    else:
        connection.execute(text(f'DROP TRIGGER IF EXISTS {name}'))
        if restore:
            create=next(create for table,operation,_name,_body,create in integrity.definitions(connection)
                if table is frozen.frames and operation=='update')
            connection.execute(text(create))
        elif reject:
            connection.execute(text(f"CREATE TRIGGER {name} BEFORE UPDATE ON {frozen.frames.name} BEGIN SELECT RAISE(ABORT,'operator guard'); END"))


def test_disabled_guard_fences_capture_before_derived_changes_can_continue(worker):
    tick(worker)
    with worker.engine.begin() as connection:_frame_guard(connection,worker)
    with unit(worker) as (connection,current,budget):
        assert runtime.observe_root(connection,current,dict(ledger={('objects',301):dict(w=31,s=11)},previous={},deltas={}))==0
        connection.execute(rm.control.update().values(version=18))
    with worker.engine.connect() as connection:
        assert frozen._frame(connection,worker.identity)['state']=='ABORTED'
        assert connection.scalar(select(frozen.control.c.input_id)) is None
        assert rm.state(connection)['version']==18


def test_custom_guard_preventing_fence_rolls_back_derived_transaction(worker):
    tick(worker)
    with worker.engine.begin() as connection:_frame_guard(connection,worker,reject=True)
    with pytest.raises(DBAPIError):
        with unit(worker) as (connection,current,budget):
            connection.execute(rm.control.update().values(version=18))
            runtime.observe_root(connection,current,dict(ledger={('objects',301):dict(w=31,s=11)},previous={},deltas={}))
    with worker.engine.connect() as connection:
        assert rm.state(connection)['version']==17
        assert frozen._frame(connection,worker.identity)['state']=='CAPTURING'


def test_future_capture_is_preserved_and_never_adopted_or_auto_failed(worker):
    tick(worker)
    with worker.engine.begin() as connection:
        _frame_guard(connection,worker)
        connection.execute(frozen.frames.update().values(protocol=999))
        _frame_guard(connection,worker,restore=True)
        before=list(connection.execute(select(frozen.frames)))
    tick(worker)
    assert row(worker)['state']=='PREPARING'
    with pytest.raises(jobs.Unavailable,match='CAPTURE_UNSUPPORTED'):
        with unit(worker) as (connection,current,budget):
            runtime.observe_root(connection,current,dict(ledger={('objects',301):dict(w=31,s=11)},previous={},deltas={}))
    with worker.engine.connect() as connection:assert list(connection.execute(select(frozen.frames)))==before


def test_cow_and_producer_share_one_outer_transaction_byte_allowance(worker):
    tick(worker)
    before=row(worker)
    with unit(worker) as (connection,current,budget):
        runtime._pay_bytes(connection,old_inputs.MAX_UNIT_BYTES)
        assert runtime.guarded_advance(connection,current,jobs.now(),100,deadline=budget.deadline)==0
        assert runtime._bytes_used(connection)==old_inputs.MAX_UNIT_BYTES
    assert row(worker)==before


def test_tiny_input_reservation_fails_only_export_not_root(worker):
    with worker.engine.begin() as connection:
        resources.served(connection,worker.identity,next_at=jobs.now()+timedelta(days=1))
        tiny=resources.request(connection,binding=worker.config.binding,owner=7,kind='source-report',scope=11,
            request_key=uuid4().hex,byte_limit=4*1024**2,input_limit=frozen.FRAME_BYTES-1,retention_seconds=3600)
    worker.identity=tiny['job_id']
    assert tick(worker)==1
    assert row(worker)['state']=='FAILED'
    assert row(worker)['error_code']=='EXPORT_INPUT_RESERVATION_EXCEEDED'
    with worker.engine.connect() as connection:
        assert rm.state(connection)['state']=='SHADOW'
        assert frozen._frame(connection,worker.identity) is None
