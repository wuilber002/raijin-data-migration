"""Real quotas/leases and immutable row blocks, not a source/CSV EOF gate."""
import json
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import event,select,text,update,delete
from sqlalchemy.exc import DBAPIError

from app import console_export_object_inputs as captured,console_export_object_block as codec
from app import console_export_resources as resources,console_export_jobs as jobs,console_export_inputs as inputs
from test_console_export_original_versions import original,pricing_postgres,unit,prepare


@pytest.fixture
def source(original):
    engine,tables=original;prepare(engine,('objects',))
    jobs.metadata.create_all(engine);resources.metadata.create_all(engine)
    with engine.begin() as connection:
        assert captured.install(connection)
        resources.configure(connection,tenant='normalized-rows',binding='a'*64,enabled=True,
            policy=resources.Policy(min_free_bytes=1))
    return SimpleNamespace(engine=engine,tables=tables)


def requested(source,*,input_limit=8*1024**2,scope=11):
    with source.engine.begin() as connection:
        job=resources.request(connection,binding='a'*64,owner=7,kind='source-inventory',scope=scope,
            request_key=uuid4().hex,byte_limit=1024**2,input_limit=input_limit,retention_seconds=3600)
        return jobs.claim(connection,job['job_id'])


def append(source,lease,ordinal=0,identities=(1,),**options):
    entities=options.pop('entities',100)
    with unit(source.engine,entities=entities) as (connection,budget):
        return captured.append(connection,lease,ordinal,identities,budget,**options)


def read(source,lease,receipt):
    with unit(source.engine) as (connection,budget):
        return captured.read(connection,lease,receipt['ordinal'],receipt['sha256'],budget)


def add(source,identity):
    table=source.tables['objects']
    with source.engine.begin() as connection:
        row=dict(connection.execute(select(table).where(table.c.id==1)).mappings().one())
        connection.execute(table.insert().values(**dict(row,id=identity)))


def test_install_empty_and_metadata_guards_do_not_capture_originals_or_admit_jobs(source):
    with source.engine.begin() as connection:
        assert captured.ready(connection) and captured.install(connection)
        assert connection.execute(select(captured.owners)).first() is None
        assert connection.execute(select(captured.blocks)).first() is None
        assert connection.execute(select(jobs.jobs)).first() is None


def test_real_lease_quota_prefix_capture_and_read_keep_old_rows_after_original_changes(source):
    lease=requested(source);receipt=append(source,lease,entities=1)
    before=read(source,lease,receipt)
    assert receipt['state']=='CAPTURED' and receipt['object_ids']==[1] and receipt['remaining_ids']==[]
    with source.engine.begin() as connection:
        connection.execute(update(source.tables['objects']).values(object_key='new-key',state='changed',metadata_json='new metadata'))
    assert read(source,lease,receipt)==before
    assert before[0]['texts']['metadata_json']=='initial'
    with source.engine.connect() as connection:
        job=jobs._get(connection,lease.job_id);owner=captured._owner(connection,lease.job_id)
        assert job['state']=='PREPARING' and job['point'] is None  # A retained block is NOT a complete-source point.
        assert owner['used_bytes']==captured.FRAME_BYTES+captured.META_BYTES+receipt['size_bytes']


def test_lost_response_retry_returns_old_block_without_rereading_originals_or_recharging(source):
    lease=requested(source);first=append(source,lease)
    with source.engine.begin() as connection:connection.execute(update(source.tables['objects']).values(metadata_json='changed'))
    queries=[]
    def observe(_c,_cur,sql,*_a):queries.append(' '.join(sql.lower().split()))
    event.listen(source.engine,'before_cursor_execute',observe)
    try:second=append(source,lease)
    finally:event.remove(source.engine,'before_cursor_execute',observe)
    assert first==second and not any('from objects ' in sql for sql in queries)
    with source.engine.connect() as connection:assert captured._owner(connection,lease.job_id)['next_ordinal']==1
    with pytest.raises(jobs.Unavailable,match='REQUEST_CONFLICT'):append(source,lease,identities=(1,2))


def test_missing_and_large_cells_stay_explicit_and_never_advance_beyond_a_gap(source):
    lease=requested(source)
    waiting=append(source,lease,identities=(99,))
    assert waiting['state']=='WAITING' and waiting['stop']['reason']=='MISSING'
    with source.engine.begin() as connection:
        connection.execute(update(source.tables['objects']).values(tags_json='x'*40000))
    waiting=append(source,lease)
    assert waiting['state']=='WAITING' and waiting['stop']['reason']=='STREAM_REQUIRED'
    with source.engine.begin() as connection:
        assert connection.execute(select(captured.blocks)).first() is None
        assert captured._owner(connection,lease.job_id)['next_ordinal']==0
        connection.execute(update(source.tables['objects']).values(tags_json='{}'))
    receipt=append(source,lease,identities=(1,99))
    assert receipt['object_ids']==[1] and receipt['remaining_ids']==[99]


def test_block_byte_prefix_preserves_unconsumed_ids_and_completes_in_later_blocks(source):
    add(source,2);lease=requested(source)
    with unit(source.engine) as (connection,budget):
        page=captured.values.object_records(connection,[1,2],budget)
        minimum=len(codec.pack(page['records'][:1],budget)['body'])
    first=append(source,lease,identities=(1,2),maximum=minimum)
    second=append(source,lease,ordinal=1,identities=(2,))
    assert first['object_ids']==[1] and first['remaining_ids']==[2] and second['object_ids']==[2]
    assert [row['header']['values']['id'] for row in read(source,lease,first)+read(source,lease,second)]==[1,2]


def test_quota_and_wrong_source_roll_back_directory_and_keep_global_reservation(source):
    lease=requested(source,input_limit=captured.FRAME_BYTES+captured.META_BYTES)
    with pytest.raises(jobs.Unavailable,match='BYTE_ADMISSION'):append(source,lease)
    with source.engine.connect() as connection:
        assert captured._owner(connection,lease.job_id) is None
        assert resources.reservation(connection,lease.job_id)['state']=='LIVE'
    other=requested(source,scope=12)
    with pytest.raises(jobs.Unavailable,match='SOURCE_MISMATCH'):append(source,other)
    with source.engine.connect() as connection:assert captured._owner(connection,other.job_id) is None


def test_second_job_cannot_read_another_jobs_block_and_disabled_resources_hold_work(source):
    lease=requested(source);receipt=append(source,lease);other=requested(source)
    with pytest.raises(jobs.Unavailable):read(source,other,receipt)
    with source.engine.begin() as connection:connection.execute(update(resources.control).values(enabled=False))
    with pytest.raises(inputs.Deferred,match='DISABLED'):append(source,lease,ordinal=1)


def test_database_guards_refuse_body_update_and_live_deletion(source):
    lease=requested(source);append(source,lease)
    for operation in (lambda: update(captured.blocks).values(body=b'changed'),lambda:delete(captured.blocks),
            lambda:delete(captured.owners),lambda:update(captured.owners).values(used_bytes=0)):
        with source.engine.connect() as connection:
            transaction=connection.begin()
            with pytest.raises(DBAPIError):connection.execute(operation())
            transaction.rollback()


def test_input_retirement_is_bounded_terminal_fenced_and_never_releases_job_quota(source):
    lease=requested(source);append(source,lease);append(source,lease,ordinal=1)
    with unit(source.engine) as (connection,budget),pytest.raises(jobs.Unavailable,match='FENCE_REQUIRED'):
        captured.retire(connection,lease.job_id,budget)
    with source.engine.begin() as connection:
        assert resources.cancel(connection,lease.job_id,owner=7)
    with unit(source.engine) as (connection,budget),pytest.raises(jobs.Unavailable,match='FENCE_REQUIRED'):
        captured.retire(connection,lease.job_id,budget)
    with source.engine.begin() as connection:
        resources.served(connection,lease.job_id,next_at=jobs.now(),retiring=True)
        before=dict(resources.state(connection))
    with unit(source.engine,entities=1) as (connection,budget):
        first=captured.retire(connection,lease.job_id,budget,limit=1)
    assert first==dict(processed=1,done=False)
    with unit(source.engine,entities=1) as (connection,budget):
        second=captured.retire(connection,lease.job_id,budget,limit=1)
    assert second==dict(processed=1,done=True)
    with source.engine.connect() as connection:
        assert resources.state(connection)==before
        assert resources.reservation(connection,lease.job_id)['state']=='RETIRING'
        assert captured._owner(connection,lease.job_id) is None


def test_operator_disabled_or_changed_guards_are_not_repaired_on_read_or_install(source):
    lease=requested(source);append(source,lease)
    name=captured.blocks.name+'_update_guard'
    with source.engine.begin() as connection:
        if source.engine.dialect.name=='postgresql':connection.exec_driver_sql('ALTER TABLE '+captured.blocks.name+' DISABLE TRIGGER '+name)
        else:connection.exec_driver_sql('DROP TRIGGER '+name)
        assert not captured.ready(connection) and captured.install(connection) is False
    with pytest.raises(jobs.Unavailable,match='GUARD_UNAVAILABLE'):append(source,lease,ordinal=1)


def test_outer_rollback_keeps_block_directory_and_quota_acknowledgement_atomic(source):
    lease=requested(source)
    with pytest.raises(RuntimeError,match='abort caller'):
        with unit(source.engine) as (connection,budget):
            captured.append(connection,lease,0,[1],budget)
            raise RuntimeError('abort caller')
    with source.engine.connect() as connection:
        assert captured._owner(connection,lease.job_id) is None
        assert connection.execute(select(captured.blocks)).first() is None
        assert resources.reservation(connection,lease.job_id)['state']=='LIVE'
    assert append(source,lease)['ordinal']==0


def test_disabled_resources_also_pause_input_cleanup(source):
    lease=requested(source);append(source,lease)
    with source.engine.begin() as connection:
        resources.cancel(connection,lease.job_id,owner=7)
        resources.served(connection,lease.job_id,next_at=jobs.now(),retiring=True)
        connection.execute(update(resources.control).values(enabled=False))
    with unit(source.engine) as (connection,budget),pytest.raises(inputs.Deferred,match='DISABLED'):
        captured.retire(connection,lease.job_id,budget)
    with source.engine.connect() as connection:assert connection.execute(select(captured.blocks)).first() is not None


def test_unknown_input_protocol_holds_cleanup_and_rolls_back_earlier_deletes(source):
    lease=requested(source);append(source,lease);append(source,lease,ordinal=1)
    with source.engine.connect() as connection:
        definition=next(item for item in captured._definitions(connection)
            if item[0] is captured.blocks and item[1]=='update')
    with source.engine.begin() as connection:
        name=definition[2]
        if source.engine.dialect.name=='postgresql':
            connection.exec_driver_sql('ALTER TABLE '+captured.blocks.name+' DISABLE TRIGGER '+name)
        else:connection.exec_driver_sql('DROP TRIGGER '+name)
        connection.execute(update(captured.blocks).where(captured.blocks.c.ordinal==1).values(protocol=999))
        if source.engine.dialect.name=='postgresql':
            connection.exec_driver_sql('ALTER TABLE '+captured.blocks.name+' ENABLE TRIGGER '+name)
        else:connection.execute(text(definition[4]))
        resources.cancel(connection,lease.job_id,owner=7)
        resources.served(connection,lease.job_id,next_at=jobs.now(),retiring=True)
    with unit(source.engine) as (connection,budget),pytest.raises(jobs.Unavailable,match='BLOCK_INCOMPATIBLE'):
        captured.retire(connection,lease.job_id,budget,limit=8)
    with source.engine.connect() as connection:
        assert list(connection.scalars(select(captured.blocks.c.ordinal).order_by(captured.blocks.c.ordinal)))==[0,1]
