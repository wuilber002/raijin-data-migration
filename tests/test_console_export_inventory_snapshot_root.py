"""Actual Root apply/flush cooperates with complete inventory materialization."""
from uuid import uuid4
import asyncio
import json

import pytest
from sqlalchemy import delete,select,update

from app import main,console_read_models as rm,console_export_resources as resources
from app import console_export_jobs as jobs,console_export_object_inputs as bodies
from app import console_export_inventory_snapshot as frozen,console_export_inventory_integrity as integrity
from app import console_export_original_versions as originals,console_export_runtime as runtime
from app import console_export_report_integrity as report_integrity
from app import console_export_inputs as inputs
from test_console_export_native_root import root,fixture,pricing_postgres
from test_console_export_original_versions import unit,prepare
from test_console_export_original_root import apply_inbox
from app import console_export_native_inventory as csv_adapter,console_export_spool as spool
from app import console_export_spool_integrity as spool_integrity,console_export_store as files


def install(root):
    engine,_factory,_project,_source=root
    with engine.begin() as connection:
        originals.install_metadata(connection)
        assert bodies.install(connection) and integrity.install(connection)
        resources.configure(connection,tenant='inventory-owner',binding='d'*64,enabled=True,
            policy=resources.Policy(min_free_bytes=1))
    prepare(engine,('objects',))


def begin(root,*,input_limit=16*1024**2):
    engine,_factory,_project,source_id=root
    with unit(engine) as (connection,budget):
        job=resources.request(connection,binding='d'*64,owner=7,kind='source-inventory',scope=source_id,
            request_key=uuid4().hex,byte_limit=1024**2,input_limit=input_limit,retention_seconds=3600)
        lease=jobs.claim(connection,job['job_id'])
        frozen.start(connection,rm.state(connection),lease,budget)
        return lease


def step(root,lease):
    with unit(root[0]) as (connection,budget):return frozen.advance(connection,rm.state(connection),lease,budget)


def test_actual_root_replays_missing_stamps_reconciles_edits_and_retains_full_frozen_rows(root):
    engine,factory,_project,source_id=root;install(root);lease=begin(root)
    assert step(root,lease)['phase']=='SEED' and step(root,lease)['phase']=='CAPTURE'
    with factory.begin() as session:
        obj=session.scalar(select(main.ObjectRecord).where(main.ObjectRecord.source_id==source_id).order_by(main.ObjectRecord.id).limit(1))
        identity=obj.id;obj.tags_json='{"new":"😀, quoted \\"value\\""}'
    apply_inbox(engine)
    for _ in range(50):
        result=step(root,lease)
        if result['phase']=='REPLAY':apply_inbox(engine)
        if result['phase']=='SEALED':break
    else:pytest.fail('Real Root did not seal inventory: '+str(result))
    with unit(engine) as (connection,budget):
        before=frozen.read_rows(connection,lease,budget);point=frozen.point(connection,lease.job_id)
        assert len(before['records'])==point['rows']==3
        changed=next(record for record in before['records'] if record['header']['values']['id']==identity)
        assert changed['texts']['tags_json'].startswith('{"new":"😀')
    with factory.begin() as session:session.execute(delete(main.ObjectRecord).where(main.ObjectRecord.id==identity))
    apply_inbox(engine)
    with unit(engine) as (connection,budget):
        assert frozen.read_rows(connection,lease,budget)==before and frozen.point(connection,lease.job_id)==point
        assert jobs._get(connection,lease.job_id)['state']=='PREPARING'  # Not an artifact/READY certificate.


def test_input_admission_failure_aborts_capture_without_blocking_numeric_root_progress(root):
    engine,factory,_project,source_id=root;install(root)
    lease=begin(root,input_limit=frozen.FRAME_BYTES+3*frozen.MEMBER_BYTES)
    assert step(root,lease)['phase']=='SEED'
    with factory.begin() as session:
        session.add(main.ObjectRecord(id=100,source_id=source_id,object_key='new-arrival',size_bytes=77,storage_class='STANDARD',state='DISCOVERED'))
    apply_inbox(engine)
    with engine.connect() as connection:
        assert frozen._frame(connection,lease.job_id)['state']=='ABORTED' and not frozen.busy(connection)
        packet=json.loads(connection.scalar(select(rm.ledger.c.payload_json).where(
            rm.ledger.c.tenant_id==rm.state(connection)['tenant_id'],rm.ledger.c.entity_type=='objects',rm.ledger.c.entity_id==100)))
        assert packet['b']==77 and rm.state(connection)['last_error_code'] is None
        assert resources.reservation(connection,lease.job_id)['state']=='LIVE'


def test_report_capture_defers_while_inventory_materialization_owns_the_root_capture_slot(root):
    engine,_factory,_project,source_id=root;install(root);begin(root)
    with unit(engine) as (connection,budget):
        assert report_integrity.install(connection)
        job=resources.request(connection,binding='d'*64,owner=7,kind='source-report',scope=source_id,
            request_key=uuid4().hex,byte_limit=1024**2,input_limit=16*1024**2,retention_seconds=3600)
        lease=jobs.claim(connection,job['job_id'])
        with pytest.raises(inputs.Deferred,match='CAPTURE_BUSY'):
            runtime._prepare_native(connection,rm.state(connection),jobs._get(connection,lease.job_id),lease,
                resources.reservation(connection,lease.job_id),budget,None)


def test_complete_csv_matches_real_legacy_serializer_without_reading_changed_originals(root,tmp_path,monkeypatch):
    engine,factory,_project,source_id=root;install(root)
    at=jobs.now();monkeypatch.setattr(jobs,'now',lambda:at)
    with factory.begin() as session:
        obj=session.scalar(select(main.ObjectRecord).where(main.ObjectRecord.source_id==source_id).limit(1))
        obj.tags_json='{"title":"ação 😀, \\"quoted\\""}'
    apply_inbox(engine)
    async def content(response):
        return b''.join([piece.encode('utf-8') if isinstance(piece,str) else piece async for piece in response.body_iterator])
    with factory() as session:expected=asyncio.run(content(main.export_inventory(source_id,session)))
    lease=begin(root)
    for _ in range(50):
        result=step(root,lease)
        if result['phase']=='REPLAY':apply_inbox(engine)
        if result['phase']=='SEALED':break
    else:pytest.fail('Inventory input did not seal')
    with unit(engine) as (connection,budget):
        assert spool_integrity.install(connection)
        lease=csv_adapter.bind(connection,lease,budget)
    with factory.begin() as session:
        session.execute(update(main.ObjectRecord).where(main.ObjectRecord.source_id==source_id).values(tags_json='changed after freeze'))
    apply_inbox(engine)
    store=files.Store(tmp_path/'real-inventory-csv');store.initialize()
    for _ in range(50):
        with unit(engine,entities=1) as (connection,budget):
            frame=spool._buffer(connection,lease.job_id);row=jobs._get(connection,lease.job_id)
            if frame['state'] in {'OPEN','PACKED'}:csv_adapter.advance(connection,lease,budget)
            elif frame['state']=='SEALED':
                if jobs._intent(connection,lease.job_id,row['next_part']) is None:lease=csv_adapter.plan(connection,lease,budget)
                else:lease=csv_adapter.commit(connection,lease,store,budget)
            else:ready=csv_adapter.finish(connection,lease,budget,signing_key='a'*64,signing_generation='b'*32);break
    else:pytest.fail('CSV did not reach READY')
    assert b''.join(jobs.output(engine,store,ready,signing_key='a'*64,signing_generation='b'*32))==expected
