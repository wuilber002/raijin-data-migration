"""Real CSV/parts from retained inventory, with durable packing across units."""
import csv
import io
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import delete,event,select,text,update
from sqlalchemy.exc import DBAPIError

from app import console_export_native_inventory as adapter,console_export_spool as spool
from app import console_export_spool_integrity as integrity,console_export_jobs as jobs,console_export_store as files
from app import console_export_inventory_snapshot as frozen,console_export_resources as resources
from app import console_read_models as rm,console_export_inputs as inputs
from test_console_export_inventory_snapshot import (inventory,source,original,pricing_postgres,
    begin,finish as capture,apply_source,add,retiring)
from test_console_export_original_versions import unit

KEY='a'*64
GENERATION='b'*32


def expected(inventory):
    table=inventory.tables['objects'];output=io.StringIO(newline='');writer=csv.writer(output,lineterminator='\n')
    writer.writerow(['object_key','destination_object_key','version_id','size_bytes','etag','storage_class','archive_status',
        'last_modified','state','delivery_evidence','delivery_evidence_at','wave_id','metadata_json','tags_json'])
    with inventory.engine.connect() as connection:
        for row in connection.execute(select(table).where(table.c.source_id==11,table.c.is_current_revision.is_(True)).order_by(table.c.object_key)).mappings():
            writer.writerow([row['object_key'],row['destination_object_key'] or row['object_key'],row['version_id'] or '',row['size_bytes'],
                row['etag'] or '',row['storage_class'] or '',row['archive_status'] or '',row['last_modified'].isoformat() if row['last_modified'] else '',
                row['state'],row['delivery_integrity_status'] or '',row['delivery_integrity_verified_at'].isoformat() if row['delivery_integrity_verified_at'] else '',
                row['wave_id'] or '',row['metadata_json'],row['tags_json']])
    return output.getvalue().encode('utf-8')


def export(inventory,tmp_path,monkeypatch,*,part_bytes=files.PART_BYTES,byte_limit=files.PART_BYTES,input_limit=8*1024**2):
    at=jobs.now();monkeypatch.setattr(jobs,'now',lambda:at)
    with inventory.engine.begin() as connection:assert integrity.install(connection)
    result=expected(inventory)
    with inventory.engine.begin() as connection:
        job=resources.request(connection,binding='a'*64,owner=7,kind='source-inventory',scope=11,
            request_key=uuid4().hex,byte_limit=byte_limit,input_limit=input_limit,retention_seconds=3600)
        lease=jobs.claim(connection,job['job_id'])
    with unit(inventory.engine) as (connection,budget):frozen.start(connection,rm.state(connection),lease,budget)
    capture(inventory,lease)
    with unit(inventory.engine) as (connection,budget):lease=adapter.bind(connection,lease,budget,_part_bytes=part_bytes)
    store=files.Store(tmp_path/'inventory-artifacts');store.initialize()
    return SimpleNamespace(engine=inventory.engine,lease=lease,identity=lease.job_id,store=store,expected=result,inventory=inventory)


def step(value,*,entities=100):
    with unit(value.engine,entities=entities) as (connection,budget):
        frame=spool._buffer(connection,value.identity);job=jobs._get(connection,value.identity)
        if frame['state'] in {'OPEN','PACKED'}:return adapter.advance(connection,value.lease,budget)
        if frame['state']=='SEALED':
            if jobs._intent(connection,value.identity,job['next_part']) is None:
                value.lease=adapter.plan(connection,value.lease,budget);return dict(phase='PLANNED')
            value.lease=adapter.commit(connection,value.lease,value.store,budget);return dict(phase='PUBLISHED')
        row=adapter.finish(connection,value.lease,budget,signing_key=KEY,signing_generation=GENERATION)
        return dict(phase='READY',row=row)


def complete(value,*,entities=100):
    for _ in range(1000):
        result=step(value,entities=entities)
        if result['phase']=='READY':
            body=b''.join(jobs.output(value.engine,value.store,result['row'],signing_key=KEY,signing_generation=GENERATION))
            return result['row'],body
    pytest.fail('Inventory artifact did not complete: '+str(result))


@pytest.mark.parametrize('entities',[1,100])
def test_real_csv_equals_legacy_and_many_units_make_one_part(inventory,tmp_path,monkeypatch,entities):
    for identity in range(2,9):add(inventory,identity)
    value=export(inventory,tmp_path,monkeypatch)
    row,body=complete(value,entities=entities)
    assert body==value.expected and row['next_part']==1 and row['point']['rows']==8
    with value.engine.connect() as connection:
        assert spool._buffer(connection,value.identity)['state']=='DONE'
        assert connection.execute(select(spool.chunks)).first() is None


def test_unicode_quotes_newlines_nulls_bytes_and_partial_rows_are_lossless(inventory,tmp_path,monkeypatch):
    with inventory.engine.begin() as connection:
        connection.execute(update(inventory.tables['objects']).values(object_key='ação/😀,"file\n.txt',destination_object_key='',
            version_id=None,size_bytes=5*1024**4,etag=None,storage_class=None,archive_status=None,last_modified=None,
            delivery_integrity_status=None,delivery_integrity_verified_at=None,wave_id=None,
            metadata_json='{"v":"😀\\n\"value\""}',tags_json='"quoted",\n'*3000))
    apply_source(inventory);value=export(inventory,tmp_path,monkeypatch,part_bytes=4093)
    row,body=complete(value,entities=1)
    assert body==value.expected and row['next_part']>1
    parsed=list(csv.reader(io.StringIO(body.decode('utf-8'))))
    assert parsed[1][1]==parsed[1][0] and parsed[1][3]==str(5*1024**4)


def test_no_file_is_created_for_each_row_or_before_a_committed_part_intent(inventory,tmp_path,monkeypatch):
    value=export(inventory,tmp_path,monkeypatch)
    assert step(value,entities=1)['phase']=='OPEN'  # Header only; still no filesystem job.
    assert not (value.store.root/value.identity).exists()
    assert step(value,entities=1)['phase']=='PACKED'
    assert step(value,entities=1)['phase']=='SEALED'
    with unit(value.engine,entities=2) as (connection,budget):
        lease=adapter.plan(connection,value.lease,budget)
        with pytest.raises(jobs.Unavailable,match='PLAN_NOT_COMMITTED'):adapter.commit(connection,lease,value.store,budget)
    value.lease=lease
    assert not (value.store.root/value.identity).exists()
    assert complete(value,entities=1)[1]==value.expected


def test_rollback_of_output_append_and_cursor_is_atomic(inventory,tmp_path,monkeypatch):
    value=export(inventory,tmp_path,monkeypatch)
    with value.engine.connect() as connection:before=spool._buffer(connection,value.identity)
    with pytest.raises(RuntimeError,match='abort append'):
        with unit(value.engine) as (connection,budget):
            adapter.advance(connection,value.lease,budget)
            raise RuntimeError('abort append')
    with value.engine.connect() as connection:
        assert spool._buffer(connection,value.identity)==before and connection.execute(select(spool.chunks)).first() is None
    assert complete(value)[1]==value.expected


def test_lost_publication_response_reuses_fsynced_file_without_double_confirmation(inventory,tmp_path,monkeypatch):
    value=export(inventory,tmp_path,monkeypatch)
    while True:
        if step(value)['phase']=='PLANNED':break
    with pytest.raises(RuntimeError,match='lost response'):
        with unit(value.engine) as (connection,budget):
            adapter.commit(connection,value.lease,value.store,budget)
            raise RuntimeError('lost response')
    with value.engine.connect() as connection:
        assert jobs._get(connection,value.identity)['next_part']==0
        assert spool._buffer(connection,value.identity)['state']=='SEALED'
    assert complete(value)[1]==value.expected


def test_rendering_never_reloads_native_data_after_snapshot(inventory,tmp_path,monkeypatch):
    value=export(inventory,tmp_path,monkeypatch)
    with value.engine.begin() as connection:connection.execute(delete(inventory.tables['objects']))
    queries=[]
    def observe(_c,_cur,sql,*_a):queries.append(sql.lower())
    event.listen(value.engine,'before_cursor_execute',observe)
    try:assert complete(value)[1]==value.expected
    finally:event.remove(value.engine,'before_cursor_execute',observe)
    assert not any('from objects ' in sql or 'join objects ' in sql for sql in queries)


def test_default_mebibyte_parts_pack_many_rows_and_sql_chunks(inventory,tmp_path,monkeypatch):
    # Quotes expand the CSV beyond 1MiB without making any input cell large.
    with inventory.engine.begin() as connection:
        connection.execute(update(inventory.tables['objects']).values(tags_json='"'*30000))
    apply_source(inventory)
    for identity in range(2,20):add(inventory,identity)
    value=export(inventory,tmp_path,monkeypatch,byte_limit=2*files.PART_BYTES)
    assert len(value.expected)>files.PART_BYTES
    row,body=complete(value)
    assert body==value.expected and row['next_part']==2
    with value.engine.connect() as connection:
        assert jobs._intent(connection,value.identity,0)['size_bytes']==files.PART_BYTES
        assert connection.execute(select(spool.chunks)).first() is None


def test_output_quota_never_truncates_or_declares_a_partial_csv_ready(inventory,tmp_path,monkeypatch):
    with inventory.engine.begin() as connection:
        connection.execute(update(inventory.tables['objects']).values(tags_json='x'*4000))
    apply_source(inventory);value=export(inventory,tmp_path,monkeypatch,byte_limit=512)
    assert step(value)['phase']=='OPEN'
    assert step(value)['phase']=='OPEN'
    with pytest.raises(jobs.Unavailable,match='BYTE_ADMISSION'):step(value)
    with value.engine.connect() as connection:
        frame=spool._buffer(connection,value.identity);job=jobs._get(connection,value.identity)
        assert frame['size_bytes']==512 and job['state']=='BUILDING' and job['next_part']==0
        assert adapter.verifier(value.identity)(connection,job['point'],job['checkpoint'],complete=True) is False
    with value.engine.begin() as connection,pytest.raises(DBAPIError):
        connection.execute(update(spool.buffers).values(size_bytes=513))
    assert not (value.store.root/value.identity).exists()


def test_guards_reject_rewrite_live_delete_and_write_after_cancel(inventory,tmp_path,monkeypatch):
    value=export(inventory,tmp_path,monkeypatch);step(value)
    for statement in (update(spool.chunks).values(body=b'x'),delete(spool.chunks),delete(spool.buffers),
            update(spool.buffers).values(point_sha256='f'*64)):
        with value.engine.begin() as connection,pytest.raises(DBAPIError):connection.execute(statement)
    with value.engine.connect() as connection:
        tail=connection.execute(select(spool.chunks)).mappings().one()
    with value.engine.begin() as connection:assert resources.cancel(connection,value.identity,owner=7)
    with value.engine.begin() as connection,pytest.raises(DBAPIError):
        connection.execute(update(spool.chunks).values(body=tail['body']+b'x',size_bytes=tail['size_bytes']+1))
    with pytest.raises(jobs.Unavailable):step(value)


def test_sealed_bytes_and_cursor_are_immutable(inventory,tmp_path,monkeypatch):
    value=export(inventory,tmp_path,monkeypatch)
    while step(value)['phase']!='SEALED':pass
    for statement in (update(spool.chunks).values(body=b'x'),update(spool.buffers).values(state='OPEN',sha256=None),
            update(spool.buffers).values(cursor_json='{}'),delete(spool.buffers)):
        with value.engine.begin() as connection,pytest.raises(DBAPIError):connection.execute(statement)
    assert complete(value)[1]==value.expected


def test_disabled_or_missing_guards_pause_without_implicit_repair(inventory,tmp_path,monkeypatch):
    value=export(inventory,tmp_path,monkeypatch)
    with value.engine.begin() as connection:connection.execute(update(resources.control).values(enabled=False))
    with pytest.raises(inputs.Deferred,match='DISABLED'):step(value)
    with value.engine.begin() as connection:
        connection.execute(update(resources.control).values(enabled=True))
        name=spool.chunks.name+'_update_guard'
        connection.exec_driver_sql('ALTER TABLE '+spool.chunks.name+' DISABLE TRIGGER '+name
            if value.engine.dialect.name=='postgresql' else 'DROP TRIGGER '+name)
        assert not integrity.ready(connection) and not integrity.install(connection)
    with pytest.raises(jobs.Unavailable,match='GUARD_UNAVAILABLE'):step(value)
    assert not (value.store.root/value.identity).exists()


def test_terminal_retirement_is_quantum_one_and_does_not_release_job_quota(inventory,tmp_path,monkeypatch):
    with inventory.engine.begin() as connection:
        connection.execute(update(inventory.tables['objects']).values(tags_json='x'*30000))
    apply_source(inventory);value=export(inventory,tmp_path,monkeypatch);step(value);step(value)
    with unit(value.engine) as (connection,budget),pytest.raises(jobs.Unavailable,match='FENCE_REQUIRED'):
        spool.retire(connection,value.identity,budget)
    retiring(inventory,value.lease)
    with value.engine.begin() as connection:
        before=resources.state(connection);connection.execute(update(resources.control).values(enabled=False))
    with unit(value.engine) as (connection,budget),pytest.raises(inputs.Deferred,match='DISABLED'):
        spool.retire(connection,value.identity,budget)
    with value.engine.begin() as connection:connection.execute(update(resources.control).values(enabled=True))
    for _ in range(10):
        with unit(value.engine,entities=1) as (connection,budget):
            result=spool.retire(connection,value.identity,budget,limit=1)
            assert result['processed']<=1 and budget.used_entities<=1
        if result['done']:break
    else:pytest.fail('Spool retirement did not finish')
    with value.engine.connect() as connection:
        assert resources.state(connection)==before and resources.reservation(connection,value.identity)['state']=='RETIRING'
        assert spool._buffer(connection,value.identity) is None and connection.execute(select(spool.chunks)).first() is None
        assert frozen._frame(connection,value.identity)['state']=='SEALED'


def test_unknown_chunk_protocol_rolls_back_cleanup_without_deleting_known_prefix(inventory,tmp_path,monkeypatch):
    with inventory.engine.begin() as connection:
        connection.execute(update(inventory.tables['objects']).values(tags_json='x'*30000))
    apply_source(inventory);value=export(inventory,tmp_path,monkeypatch);step(value);step(value)
    with value.engine.begin() as connection:
        definition=next(item for item in integrity.definitions(connection) if item[0] is spool.chunks and item[1]=='update')
        name=definition[2]
        connection.exec_driver_sql('ALTER TABLE '+spool.chunks.name+' DISABLE TRIGGER '+name
            if value.engine.dialect.name=='postgresql' else 'DROP TRIGGER '+name)
        connection.execute(update(spool.chunks).where(spool.chunks.c.ordinal==1).values(protocol=999))
        connection.exec_driver_sql('ALTER TABLE '+spool.chunks.name+' ENABLE TRIGGER '+name) if value.engine.dialect.name=='postgresql' else connection.execute(text(definition[4]))
    retiring(inventory,value.lease)
    with unit(value.engine) as (connection,budget),pytest.raises(jobs.Unavailable,match='CHUNK_INCOMPATIBLE'):
        spool.retire(connection,value.identity,budget)
    with value.engine.connect() as connection:
        assert list(connection.scalars(select(spool.chunks.c.ordinal).order_by(spool.chunks.c.ordinal)))==[0,1]


def test_input_allowance_also_reserves_the_bounded_output_staging_copy(inventory,tmp_path,monkeypatch):
    with pytest.raises(jobs.Unavailable,match='SPOOL_ADMISSION'):
        export(inventory,tmp_path,monkeypatch,input_limit=files.PART_BYTES)
    with inventory.engine.connect() as connection:
        job=connection.execute(select(jobs.jobs)).mappings().one()
        assert job['state']=='PREPARING' and job['point_json'] is None
        assert spool._buffer(connection,job['job_id']) is None
        assert frozen._frame(connection,job['job_id'])['state']=='SEALED'


def test_interleaved_input_blocks_yield_before_budget_without_repeating_rows(inventory,tmp_path,monkeypatch):
    table=inventory.tables['objects']
    with inventory.engine.begin() as connection:
        row=dict(connection.execute(select(table)).mappings().one())
        connection.execute(update(table).values(object_key='0017'))
        connection.execute(table.insert(),[dict(row,id=identity,object_key=f'{identity*17%49:04d}') for identity in range(2,50)])
    apply_source(inventory,tuple(range(1,50)))
    value=export(inventory,tmp_path,monkeypatch)
    row,body=complete(value)
    assert body==value.expected and row['point']['rows']==49 and row['next_part']==1


def test_complete_empty_inventory_still_has_exactly_one_csv_header(inventory,tmp_path,monkeypatch):
    with inventory.engine.begin() as connection:connection.execute(delete(inventory.tables['objects']))
    apply_source(inventory)
    value=export(inventory,tmp_path,monkeypatch)
    row,body=complete(value,entities=1)
    assert body==value.expected==adapter.HEADER_BODY and row['point']['rows']==0 and row['next_part']==1


def test_stale_worker_cannot_append_or_publish_after_lease_reclaim(inventory,tmp_path,monkeypatch):
    value=export(inventory,tmp_path,monkeypatch);stale=value.lease
    with value.engine.begin() as connection:
        jobs.release(connection,stale);value.lease=jobs.claim(connection,value.identity)
    with unit(value.engine) as (connection,budget),pytest.raises(jobs.Unavailable):
        adapter.advance(connection,stale,budget)
    while step(value)['phase']!='PLANNED':pass
    with unit(value.engine) as (connection,budget),pytest.raises(jobs.Unavailable):
        adapter.commit(connection,stale,value.store,budget)
    assert not (value.store.root/value.identity).exists()
    assert complete(value)[1]==value.expected


def test_global_spool_tables_are_never_namespace_gc_targets():
    from app import console_generation_cleanup as cleanup
    for table in spool.metadata.sorted_tables:
        assert table.name not in cleanup.TABLES
        with pytest.raises(ValueError):cleanup._table(table.name)


def test_bind_without_complete_input_is_explicitly_unavailable_not_an_empty_artifact(inventory):
    lease=begin(inventory)
    with unit(inventory.engine) as (connection,budget),pytest.raises(jobs.Unavailable,match='POINT_UNAVAILABLE'):
        adapter.bind(connection,lease,budget)
    with inventory.engine.connect() as connection:
        row=jobs._get(connection,lease.job_id)
        assert row['state']=='PREPARING' and row['point'] is None
        assert connection.execute(select(jobs.parts)).first() is None
