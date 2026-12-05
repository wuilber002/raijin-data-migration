"""Schema 52 metadata-only upgrade and bounded, namespace-safe proof cleanup."""

import pytest
from sqlalchemy import delete, event, insert, select, text, update

from app import main, console_read_models as rm, console_batch_validation as batch
from app import console_generation_cleanup as cleanup, console_generation_rebuild as rebuild
from app import production_migrations as migrations
from test_console_batch_validation import pair, seed
from test_restored_transfer_priority import session


def test_schema52_installs_only_empty_proof_metadata_and_keeps_applied_state(pair):
    migrations.migrate(pair.engine,main.Base.metadata)
    seed(pair,amount=1)
    with pair.engine.begin() as connection:
        for family,table in (('counts','console_read_cells'),('reasons','console_batch_reason_groups')):
            if connection.dialect.name=='postgresql':
                connection.execute(text('DROP TRIGGER console_batch_validation_'+family+' ON '+table))
            else:
                for op in ('insert','update','delete'):
                    connection.execute(text('DROP TRIGGER console_batch_validation_'+family+'_'+op))
        for table in reversed(batch.metadata.sorted_tables):
            table.drop(connection)
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=54'))
        before={table.name:list(connection.execute(select(table))) for table in (rm.control,rm.cells,rm.snapshots,rebuild.jobs)}
        history=list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<54 ORDER BY version')))
    statements=[]
    def record(_c,_cu,sql,*_):statements.append(' '.join(sql.lower().split()))
    event.listen(pair.engine,'before_cursor_execute',record)
    try:
        assert migrations.migrate(pair.engine,main.Base.metadata)==migrations.PRODUCTION_SCHEMA_VERSION
        assert migrations.migrate(pair.engine,main.Base.metadata)==migrations.PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(pair.engine,'before_cursor_execute',record)
    with pair.engine.connect() as connection:
        assert all(list(connection.execute(select(table)))==before[table.name]
            for table in (rm.control,rm.cells,rm.snapshots,rebuild.jobs))
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<54 ORDER BY version')))==history
        assert batch.triggers_ready(connection)
        for table in batch.metadata.sorted_tables:
            assert connection.execute(select(table).limit(1)).first() is None
    assert not any(' from '+table in sql or ' join '+table in sql for sql in statements
        for table in ('objects','restore_object_results','restore_attempts','waves','transfer_queue_items'))
    assert not any(sql.startswith(('update console_read_control ','insert into console_read_changes ',
        'update console_read_cells ','delete from console_read_cells ','insert into console_batch_validation_')) for sql in statements)


@pytest.mark.parametrize('phase,cursor,state,upgrade', [
    ('table','["wave",7]','WORKING',True),('pins','[7]','WORKING',True),
    ('proof','["source",7]','WORKING',True),('summary','[]','WORKING',True),
    ('private','[]','WORKING',True),('summary','[7]','WORKING',False),
    ('private','[7]','WORKING',False),('after','[]','WORKING',False),
    ('negative','[]','WORKING',False),('table','[]','DONE',False),
    ('table','[]','FUTURE',False),('table','[]','PENDING',True)])
def test_v10_cleanup_contract_remains_immutable_and_only_known_live_cursors_move(pair,monkeypatch,phase,cursor,state,upgrade):
    assert cleanup.V10_TABLE_CONTRACT=='0e742639df7710c4e691e8c04fd9bf0cd2b9f7c8b7e4d2122a6ae449e8bcbb4e'
    assert cleanup.NAMESPACE_TABLES_V11[:len(cleanup.NAMESPACE_TABLES_V10)]==cleanup.NAMESPACE_TABLES_V10
    count=len(cleanup.NAMESPACE_TABLES_V10)
    index=dict(table=0,pins=count,proof=count+1,summary=count+2,private=count+3,after=count+4,negative=-1)[phase]
    with pair.engine.begin() as connection:
        stamp=rm.now()
        connection.execute(insert(cleanup.checkpoints),dict(execution_id=pair.job['execution_id'],namespace=pair.right,
            purpose='CANCEL',state=state,table_index=index,cursor_json=cursor,table_contract=cleanup.V10_TABLE_CONTRACT,
            not_before=stamp,created_at=stamp,updated_at=stamp))
        monkeypatch.setattr(cleanup,'TABLE_CONTRACT','future-policy')
        cleanup.migrate_v10_checkpoints(connection)
        row=dict(connection.execute(select(cleanup.checkpoints)).mappings().one())
        assert row['table_contract']==(cleanup.V11_TABLE_CONTRACT if upgrade else cleanup.V10_TABLE_CONTRACT)
        assert row['table_index']==index+(2 if upgrade and index>=count else 0)
        assert row['cursor_json']==cursor
        cleanup.migrate_v10_checkpoints(connection)
        assert dict(connection.execute(select(cleanup.checkpoints)).mappings().one())==row


def test_cancellation_removes_private_proof_in_small_pages_without_touching_active_or_physical_capture(pair):
    from app import console_batch_activation as activation
    seed(pair,amount=5)
    with pair.engine.begin() as connection:
        batch.prepare(connection,pair.job)
        activation._record(connection,rm.state(connection),False)
        physical=dict(activation.state(connection))
        before=list(connection.execute(select(rm.cells).where(rm.cells.c.tenant_id==pair.left)))
    cleanup.cancel(pair.engine,pair.job['execution_id'])
    for _ in range(200):
        with pair.engine.begin() as connection:
            assert rm._lock(connection)
            assert 0<cleanup.advance(connection,rm.state(connection),rebuild.current(connection),2)<=2
            if rebuild.current(connection)['state']=='CANCELLED':break
    else:pytest.fail('Private Batch proof cleanup did not finish')
    with pair.engine.connect() as connection:
        for table in batch.metadata.sorted_tables:
            assert connection.execute(select(table).where(table.c.tenant_id==pair.right).limit(1)).first() is None
        assert list(connection.execute(select(rm.cells).where(rm.cells.c.tenant_id==pair.left)))==before
        assert dict(activation.state(connection))==physical
        assert rm.state(connection)['tenant_id']==pair.left


def test_proof_cleanup_page_and_cursor_rollback_together(pair):
    seed(pair,amount=5)
    with pair.engine.begin() as connection:
        batch.prepare(connection,pair.job)
    cleanup.cancel(pair.engine,pair.job['execution_id'])
    with pair.engine.begin() as connection:
        connection.execute(update(cleanup.checkpoints).values(table_index=cleanup.TABLES.index(batch.dirty.name),cursor_json='[]'))
        before=list(connection.execute(select(batch.dirty)))
        checkpoint=dict(connection.execute(select(cleanup.checkpoints)).mappings().one())
    with pytest.raises(RuntimeError,match='crash'):
        with pair.engine.begin() as connection:
            assert rm._lock(connection)
            assert cleanup.advance(connection,rm.state(connection),rebuild.current(connection),2)==2
            assert len(list(connection.execute(select(batch.dirty))))==len(before)-2
            raise RuntimeError('crash')
    with pair.engine.connect() as connection:
        assert list(connection.execute(select(batch.dirty)))==before
        assert dict(connection.execute(select(cleanup.checkpoints)).mappings().one())==checkpoint
