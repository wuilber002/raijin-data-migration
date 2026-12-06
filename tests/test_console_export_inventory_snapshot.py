"""Retain/reconcile full inventory before freezing; not public CSV enrollment."""
import json
import time
from types import SimpleNamespace

import pytest
from sqlalchemy import delete,event,select,text,update
from sqlalchemy.exc import DBAPIError

from app import console_export_inventory_snapshot as frozen,console_export_inventory_integrity as integrity
from app import console_export_original_versions as originals,console_export_object_inputs as bodies
from app import console_read_models as rm,console_export_jobs as jobs,console_export_inputs as inputs
from app import console_export_resources as resources
from test_console_export_object_inputs import source,original,pricing_postgres,requested
from test_console_export_original_versions import unit


def apply_source(source,identities=(1,)):
    """Minimal applied packets, same scalar/stamp SELECT, same TX as observer.

    Actual Root flush integration is exercised separately with full models.
    No text is loaded by this fixture's numeric producer.
    """
    table=source.tables['objects']
    with rm.projection_transaction(source.engine) as connection:
        assert rm._lock(connection);current=rm.state(connection)
        connection.info['console_projection_budget']=(connection.get_transaction(),time.monotonic()+15)
        rows={row['id']:row for row in connection.execute(select(table.c.id,table.c.source_id,table.c.wave_id,
            table.c.is_current_revision,*originals.columns('objects',table)).where(table.c.id.in_(identities))).mappings()}
        changes={('objects',identity):dict(s=rows[identity]['source_id'],w=rows[identity]['wave_id'],
            c=rows[identity]['is_current_revision'],**{originals.APPLIED_KEY:originals.packet('objects',identity,rows[identity])})
            if identity in rows else None for identity in identities}
        frozen.observe_root(connection,current,dict(ledger=changes))
        for (_kind,identity),payload in changes.items():
            key=dict(tenant_id=current['tenant_id'],entity_type='objects',entity_id=identity)
            condition=(rm.ledger.c.tenant_id==current['tenant_id'])&(rm.ledger.c.entity_type=='objects')&(rm.ledger.c.entity_id==identity)
            connection.execute(delete(rm.ledger).where(condition))
            connection.execute(delete(rm.inventory.live).where(rm.inventory.live.c.tenant_id==current['tenant_id'],
                rm.inventory.live.c.object_id==identity))
            if payload:
                connection.execute(rm.ledger.insert().values(**key,payload_json=rm.dumps(payload)))
                if payload['c']:connection.execute(rm.inventory.live.insert().values(tenant_id=current['tenant_id'],
                    object_id=identity,source_id=payload['s'],payload_json='{}'))
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(version=current['version']+1,updated_at=jobs.now()))


@pytest.fixture
def inventory(source):
    for owner in (rm.metadata,rm.inventory.metadata,rm.scopes.metadata):owner.create_all(source.engine)
    with source.engine.begin() as connection:
        connection.execute(rm.control.insert().values(id=1,tenant_id='inventory-root',capture_tenant_id='inventory-root',
            capture_enabled=True,baseline_complete=True,state='SHADOW',generation='a'*32,version=1,updated_at=jobs.now()))
        connection.execute(rm.inventory.checkpoint.insert().values(tenant_id='inventory-root',object_cursor=1,source_cursor=11,
            objects_done=True,sources_done=True))
        connection.execute(rm.ledger.insert().values(tenant_id='inventory-root',entity_type='sources',entity_id=11,payload_json='{}'))
        assert integrity.install(connection)
    apply_source(source)
    return source


def begin(inventory,**options):
    lease=requested(inventory,**options)
    with unit(inventory.engine) as (connection,budget):frozen.start(connection,rm.state(connection),lease,budget)
    return lease


def step(inventory,lease,*,entities=64,limit=16):
    with unit(inventory.engine,entities=entities) as (connection,budget):
        return frozen.advance(connection,rm.state(connection),lease,budget,limit=limit)


def finish(inventory,lease,*,entities=64):
    for _ in range(100):
        result=step(inventory,lease,entities=entities)
        if result['phase']=='SEALED':return
    pytest.fail('Inventory did not seal: '+str(result))


def read(inventory,lease,**options):
    with unit(inventory.engine) as (connection,budget):return frozen.read_rows(connection,lease,budget,**options)


def add(inventory,identity,**fields):
    table=inventory.tables['objects']
    with inventory.engine.begin() as connection:
        row=dict(connection.execute(select(table).order_by(table.c.id).limit(1)).mappings().one())
        connection.execute(table.insert().values(**dict(row,id=identity,object_key=f'key-{identity:04d}',**fields)))
    apply_source(inventory,(identity,))


def test_install_is_empty_inactive_and_idempotent(inventory):
    with inventory.engine.begin() as connection:
        assert integrity.ready(connection) and integrity.install(connection)
        assert not frozen.busy(connection)
        assert connection.execute(select(frozen.frames)).first() is None
        assert connection.execute(select(frozen.members)).first() is None
        assert connection.execute(select(jobs.jobs)).first() is None


def test_complete_frozen_inventory_keeps_full_rows_after_native_delete_and_generation_change(inventory):
    lease=begin(inventory);finish(inventory,lease)
    before=read(inventory,lease)
    assert before['done'] and before['after']==1 and before['records'][0]['texts']['tags_json']=='initial'
    with inventory.engine.begin() as connection:
        point=frozen.point(connection,lease.job_id);assert point['rows']==1
        assert jobs._get(connection,lease.job_id)['state']=='PREPARING' and jobs._get(connection,lease.job_id)['point'] is None
        owner=bodies._owner(connection,lease.job_id);frame=frozen._frame(connection,lease.job_id)
        assert owner['used_bytes']+frame['meta_bytes']<=frame['input_limit']
        connection.execute(delete(inventory.tables['objects']))
        connection.execute(update(rm.control).where(rm.control.c.id==1).values(generation='b'*32,version=123))
    queries=[]
    def observe(_c,_cur,sql,*_a):queries.append(sql.lower())
    event.listen(inventory.engine,'before_cursor_execute',observe)
    try:assert read(inventory,lease)==before
    finally:event.remove(inventory.engine,'before_cursor_execute',observe)
    assert not any('from objects ' in sql or 'join objects ' in sql for sql in queries)
    with inventory.engine.connect() as connection:assert frozen.point(connection,lease.job_id)==point


def test_native_text_edit_before_first_capture_never_creates_a_fake_old_point(inventory):
    lease=begin(inventory);assert step(inventory,lease)['phase']=='SEED'
    with inventory.engine.begin() as connection:connection.execute(update(inventory.tables['objects']).values(tags_json='new 😀 tags'))
    assert step(inventory,lease)['phase']=='CAPTURE'
    with inventory.engine.connect() as connection,pytest.raises(jobs.Unavailable):frozen.point(connection,lease.job_id)
    apply_source(inventory)
    with inventory.engine.connect() as connection:
        row=frozen._get_member(connection,lease.job_id,1);assert row['state']=='READY'
        expected=rm.state(connection)['version']
    finish(inventory,lease)
    assert read(inventory,lease)['records'][0]['texts']['tags_json']=='new 😀 tags'
    with inventory.engine.connect() as connection:assert frozen.point(connection,lease.job_id)['root_version']==expected


def test_low_id_insert_and_unseen_delete_are_accounted_for_behind_finite_seed_cursor(inventory):
    add(inventory,10);add(inventory,40)
    with inventory.engine.begin() as connection:connection.execute(delete(inventory.tables['objects']).where(inventory.tables['objects'].c.id==1))
    apply_source(inventory,(1,))
    lease=begin(inventory)
    assert step(inventory,lease,entities=1)['phase']=='SEED'
    add(inventory,5)
    with inventory.engine.begin() as connection:connection.execute(delete(inventory.tables['objects']).where(inventory.tables['objects'].c.id==40))
    apply_source(inventory,(40,))
    finish(inventory,lease,entities=1)
    result=read(inventory,lease)
    assert [row['header']['values']['id'] for row in result['records']]==[5,10]
    with inventory.engine.connect() as connection:
        frame=frozen._frame(connection,lease.job_id);assert frame['live_count']==frame['seal_count']==2 and frame['dirty_count']==0


def test_reparent_and_revision_invalidation_remove_prepared_members_without_negative_counters(inventory):
    add(inventory,2);lease=begin(inventory)
    assert step(inventory,lease)['phase']=='SEED'
    assert step(inventory,lease)['phase']=='CAPTURE'
    with inventory.engine.begin() as connection:
        connection.execute(update(inventory.tables['objects']).where(inventory.tables['objects'].c.id==1).values(source_id=12))
        connection.execute(update(inventory.tables['objects']).where(inventory.tables['objects'].c.id==2).values(is_current_revision=False))
    apply_source(inventory,(1,2));finish(inventory,lease)
    assert read(inventory,lease)==dict(records=[],after=0,done=True)


def test_full_protocol_advances_with_one_entity_budget_and_survives_reopened_connections(inventory):
    lease=begin(inventory);finish(inventory,lease,entities=1)
    if inventory.engine.dialect.name=='postgresql':inventory.engine.dispose()
    with unit(inventory.engine,entities=1) as (connection,budget):
        assert frozen.read_rows(connection,lease,budget)['done'] and budget.used_entities==1


def test_large_cell_is_pending_and_never_sealed_or_replaced_by_empty_text(inventory):
    lease=begin(inventory);step(inventory,lease)
    with inventory.engine.begin() as connection:connection.execute(update(inventory.tables['objects']).values(metadata_json='x'*40000))
    apply_source(inventory)
    assert step(inventory,lease)==dict(phase='WAITING',reason='STREAM_REQUIRED')
    with inventory.engine.connect() as connection:
        assert frozen._frame(connection,lease.job_id)['dirty_count']==1
        with pytest.raises(jobs.Unavailable):frozen.point(connection,lease.job_id)
        assert connection.execute(select(bodies.blocks)).first() is None


def test_input_quota_includes_frame_members_keys_and_immutable_blocks_atomically(inventory):
    limit=frozen.FRAME_BYTES+frozen.MEMBER_BYTES+bodies.FRAME_BYTES+bodies.META_BYTES
    lease=begin(inventory,input_limit=limit);step(inventory,lease)
    with pytest.raises(jobs.Unavailable,match='BYTE_ADMISSION|INPUT_QUOTA'):step(inventory,lease)
    with inventory.engine.connect() as connection:
        assert bodies._owner(connection,lease.job_id) is None
        assert connection.execute(select(bodies.blocks)).first() is None
        assert frozen._get_member(connection,lease.job_id,1)['state']=='DIRTY'


def test_database_rejects_frozen_members_and_new_input_writes_after_freeze(inventory):
    lease=begin(inventory);finish(inventory,lease)
    for statement in (update(frozen.members).values(object_key='changed'),delete(frozen.members),
            update(frozen.frames).values(root_version=999)):
        with inventory.engine.connect() as connection:
            transaction=connection.begin()
            with pytest.raises(DBAPIError):connection.execute(statement)
            transaction.rollback()
    with unit(inventory.engine) as (connection,budget),pytest.raises(DBAPIError):
        bodies.append(connection,lease,1,[1],budget)


def test_guard_disable_is_not_repaired_and_root_change_aborts_only_unfrozen_capture(inventory):
    lease=begin(inventory);step(inventory,lease)
    with inventory.engine.begin() as connection:connection.execute(update(rm.control).where(rm.control.c.id==1).values(generation='b'*32))
    apply_source(inventory)
    with inventory.engine.connect() as connection:
        assert frozen._frame(connection,lease.job_id)['state']=='ABORTED' and not frozen.busy(connection)
    name=frozen.members.name+'_update_guard'
    with inventory.engine.begin() as connection:
        connection.exec_driver_sql('ALTER TABLE '+frozen.members.name+' DISABLE TRIGGER '+name
            if inventory.engine.dialect.name=='postgresql' else 'DROP TRIGGER '+name)
        assert not integrity.ready(connection) and not integrity.install(connection)


def retiring(inventory,lease):
    with inventory.engine.begin() as connection:
        assert resources.cancel(connection,lease.job_id,owner=7)
        resources.served(connection,lease.job_id,next_at=jobs.now(),retiring=True)


def test_input_retirement_releases_no_quota_and_advances_with_quantum_one(inventory):
    lease=begin(inventory);finish(inventory,lease)
    with unit(inventory.engine) as (connection,budget),pytest.raises(jobs.Unavailable,match='FENCE_REQUIRED'):
        frozen.retire(connection,lease.job_id,budget)
    retiring(inventory,lease)
    with inventory.engine.connect() as connection:before=dict(resources.state(connection))
    for _ in range(10):
        with unit(inventory.engine,entities=1) as (connection,budget):
            result=frozen.retire(connection,lease.job_id,budget,limit=1)
            assert result['processed']<=1 and budget.used_entities<=1
        if result['done']:break
    else:pytest.fail('Input retirement did not finish')
    with inventory.engine.connect() as connection:
        assert frozen._frame(connection,lease.job_id) is None and bodies._owner(connection,lease.job_id) is None
        assert resources.state(connection)==before and resources.reservation(connection,lease.job_id)['state']=='RETIRING'


def test_raw_block_retirement_cannot_bypass_member_references(inventory):
    lease=begin(inventory);finish(inventory,lease);retiring(inventory,lease)
    with unit(inventory.engine) as (connection,budget),pytest.raises(DBAPIError):
        bodies.retire(connection,lease.job_id,budget)
    with inventory.engine.connect() as connection:assert connection.execute(select(bodies.blocks)).first()


def test_disabled_resources_pause_retirement_and_outer_rollback_keeps_materialization_atomic(inventory):
    lease=begin(inventory);step(inventory,lease)
    with pytest.raises(RuntimeError,match='abort capture'):
        with unit(inventory.engine) as (connection,budget):
            frozen.advance(connection,rm.state(connection),lease,budget)
            raise RuntimeError('abort capture')
    with inventory.engine.connect() as connection:
        assert bodies._owner(connection,lease.job_id) is None
        assert frozen._get_member(connection,lease.job_id,1)['state']=='DIRTY'
    finish(inventory,lease);retiring(inventory,lease)
    with inventory.engine.begin() as connection:connection.execute(update(resources.control).values(enabled=False))
    with unit(inventory.engine) as (connection,budget),pytest.raises(inputs.Deferred,match='DISABLED'):
        frozen.retire(connection,lease.job_id,budget)
    with inventory.engine.connect() as connection:assert frozen._frame(connection,lease.job_id)['state']=='SEALED'


def test_old_applied_packets_without_stamp_request_the_same_root_replay_and_do_not_freeze(inventory):
    with inventory.engine.begin() as connection:
        connection.execute(update(rm.ledger).where(rm.ledger.c.entity_type=='objects').values(payload_json='{"s":11,"c":true}'))
    lease=begin(inventory);step(inventory,lease);step(inventory,lease)
    assert step(inventory,lease)['phase']=='VALIDATE'
    with inventory.engine.connect() as connection:
        assert frozen._get_member(connection,lease.job_id,1)['state']=='REPLAY'
        assert connection.execute(select(rm.changes)).first() is None
    assert step(inventory,lease)['phase']=='REPLAY'
    with inventory.engine.connect() as connection:assert connection.execute(select(rm.changes)).first()
    apply_source(inventory);finish(inventory,lease)
    assert read(inventory,lease)['done']


def test_stored_member_future_protocol_holds_retirement_without_deleting_input_block(inventory):
    lease=begin(inventory);finish(inventory,lease)
    name=frozen.members.name+'_update_guard'
    with inventory.engine.begin() as connection:
        definition=next(item for item in integrity.definitions(connection) if item[2]==name)
        if inventory.engine.dialect.name=='postgresql':connection.exec_driver_sql('ALTER TABLE '+frozen.members.name+' DISABLE TRIGGER '+name)
        else:connection.exec_driver_sql('DROP TRIGGER '+name)
        connection.execute(update(frozen.members).values(protocol=999))
        if inventory.engine.dialect.name=='postgresql':connection.exec_driver_sql('ALTER TABLE '+frozen.members.name+' ENABLE TRIGGER '+name)
        else:connection.execute(text(definition[4]))
    retiring(inventory,lease)
    with unit(inventory.engine) as (connection,budget),pytest.raises(jobs.Unavailable,match='MEMBER_INCOMPATIBLE'):
        frozen.retire(connection,lease.job_id,budget)
    with inventory.engine.connect() as connection:
        assert frozen._frame(connection,lease.job_id)['state']=='SEALED'
        assert connection.execute(select(bodies.blocks)).first()


def test_many_interleaved_blocks_return_bounded_prefixes_in_legacy_key_order(inventory):
    for identity in range(2,9):add(inventory,identity)
    lease=begin(inventory);finish(inventory,lease,entities=1)
    after=0;records=[]
    while True:
        page=read(inventory,lease,after=after)
        records.extend(page['records']);assert page['after']>after
        after=page['after']
        if page['done']:break
    assert len(records)==8
    assert [record['header']['values']['object_key'] for record in records]==sorted(record['header']['values']['object_key'] for record in records)


def test_global_inventory_inputs_are_never_namespace_gc_targets():
    from app import console_generation_cleanup as cleanup
    for table in frozen.metadata.tables.values():
        assert table.name not in cleanup.TABLES
        with pytest.raises(ValueError):cleanup._table(table.name)


def test_postgres_pending_queue_uses_partial_ordered_index_with_generic_plan(inventory):
    if inventory.engine.dialect.name!='postgresql':pytest.skip('PostgreSQL actual generic prepared plan')
    lease=begin(inventory,input_limit=32*1024**2)
    with inventory.engine.begin() as connection:
        frame=frozen._frame(connection,lease.job_id)
        connection.execute(update(frozen.frames).where(frozen.frames.c.job_id==lease.job_id).values(
            live_count=1,dirty_count=1,meta_bytes=frozen.FRAME_BYTES+10000*frozen.MEMBER_BYTES))
        connection.execute(frozen.members.insert(),[dict(job_id=lease.job_id,object_id=identity,protocol=1,
            frame_number=frame['frame_number'],state='DIRTY' if identity==10000 else 'ABSENT',ready=False,key_charge=0)
            for identity in range(1,10001)])
        connection.exec_driver_sql('ANALYZE console_export_inventory_members')
        connection.exec_driver_sql('SET LOCAL plan_cache_mode=force_generic_plan')
        connection.exec_driver_sql("PREPARE inventory_pending_probe(text) AS SELECT object_id FROM console_export_inventory_members "
            "WHERE job_id=$1 AND state IN ('DIRTY','CAPTURED','REPLAY') ORDER BY object_id LIMIT 16")
        try:
            plan='\n'.join(connection.exec_driver_sql("EXPLAIN (COSTS OFF) EXECUTE inventory_pending_probe('"+lease.job_id+"')").scalars())
        finally:connection.exec_driver_sql('DEALLOCATE inventory_pending_probe')
        assert 'ix_export_inventory_pending' in plan and 'Sort' not in plan and 'Seq Scan' not in plan
        assert connection.execute(frozen._pending_query(lease.job_id,16)).mappings().one()['object_id']==10000
        compiled=frozen._pending_query(lease.job_id,16).compile(dialect=connection.dialect)
        assert not any(value in ('DIRTY','CAPTURED','REPLAY') for value in compiled.params.values())
        predicate=connection.scalar(text("SELECT pg_get_expr(indpred,indrelid) FROM pg_index WHERE indexrelid=to_regclass('ix_export_inventory_pending')"))
        print('inventory_pending_predicate='+predicate)


def test_missing_pending_index_holds_capture_without_automatic_repair(inventory):
    with inventory.engine.begin() as connection:
        connection.exec_driver_sql('DROP INDEX ix_export_inventory_pending')
        assert not integrity.ready(connection) and not integrity.install(connection)
    lease=requested(inventory)
    with unit(inventory.engine) as (connection,budget),pytest.raises(jobs.Unavailable,match='GUARD_UNAVAILABLE'):
        frozen.start(connection,rm.state(connection),lease,budget)


def test_contract_change_aborts_unfrozen_capture_without_relabelling_old_inputs(inventory,monkeypatch):
    lease=begin(inventory);step(inventory,lease)
    monkeypatch.setattr(rm,'CONTRACT_VERSION',rm.CONTRACT_VERSION+1)
    with unit(inventory.engine) as (connection,budget),pytest.raises(jobs.Unavailable,match='ROOT_CHANGED'):
        frozen.advance(connection,rm.state(connection),lease,budget)
    apply_source(inventory)
    with inventory.engine.connect() as connection:
        assert frozen._frame(connection,lease.job_id)['state']=='ABORTED' and not frozen.busy(connection)
