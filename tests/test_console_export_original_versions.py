"""Only transactional original revisions; not a frozen/exported inventory."""
from contextlib import contextmanager
from datetime import datetime,timedelta,timezone
import time

import pytest
from sqlalchemy import BigInteger,Boolean,Column,DateTime,MetaData,Table,Text,create_engine,event,select,text,update,delete
from sqlalchemy.exc import DBAPIError

from app import console_export_original_versions as versions,console_export_inputs as inputs,console_export_jobs as jobs
from test_cost_pricing_reads_postgres import pricing_postgres


AT=datetime(2026,12,5,18,tzinfo=timezone.utc)


def test_guard_comparison_never_collapses_distinct_quoted_schema_or_literal_names():
    assert versions._normal('SELECT "a  b"')!=versions._normal('SELECT "a b"')
    assert versions._normal("SELECT 'a  b'")!=versions._normal("SELECT 'a b'")


def field_type(name):
    if name=='is_current_revision':return Boolean()
    if name in {'id','source_id','wave_id','migration_project_id','successor_run_id','size_bytes','attempts'}:return BigInteger()
    if name.endswith('_at') or name=='last_modified':return DateTime(timezone=True)
    return Text()


def field_value(name,*,changed=False):
    kind=field_type(name)
    if isinstance(kind,Boolean):return not changed
    if isinstance(kind,BigInteger):return 12 if changed else 11
    if isinstance(kind,DateTime):return AT+timedelta(seconds=int(changed))
    return 'changed' if changed else 'initial'


@pytest.fixture(params=['sqlite','postgresql'])
def original(request):
    engine=create_engine('sqlite+pysqlite:///:memory:') if request.param=='sqlite' else request.getfixturevalue('pricing_postgres')
    metadata=MetaData()
    tables={kind:Table(kind,metadata,Column(versions.PK[kind],BigInteger,primary_key=True),
        *(Column(field,field_type(field)) for field in fields if field!=versions.PK[kind]),Column('untracked',Text))
        for kind,fields in versions.TRACKED.items()}
    metadata.create_all(engine)
    with engine.begin() as connection:
        for kind,table in tables.items():
            connection.execute(table.insert().values(**{versions.PK[kind]:1,
                **{field:field_value(field) for field in versions.TRACKED[kind] if field!=versions.PK[kind]}}))
        versions.install_metadata(connection)
    yield engine,tables
    if request.param=='sqlite':engine.dispose()


@contextmanager
def unit(engine,*,entities=100,bytes=inputs.MAX_UNIT_BYTES):
    with engine.begin() as connection:
        deadline=time.monotonic()+15
        connection.info['console_projection_budget']=(connection.get_transaction(),deadline)
        yield connection,inputs.Budget(entities,bytes,deadline)


def stamp(engine,kind='objects',identity=1):
    with unit(engine) as (connection,budget):return versions.stamp(connection,kind,identity,budget)


def prepare(engine,kinds=tuple(versions.TRACKED)):
    with unit(engine) as (connection,budget):return versions.prepare(connection,budget,kinds=kinds)


def test_install_is_empty_inactive_and_never_reads_or_updates_original_rows(original):
    engine,_tables=original
    statements=[]
    def observe(_c,_cur,sql,*_a):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',observe)
    try:
        with engine.begin() as connection:
            versions.install_metadata(connection)
            assert not versions.ready(connection)
            assert connection.execute(select(versions.control)).first() is None
            assert connection.execute(select(versions.epochs)).first() is None
    finally:event.remove(engine,'before_cursor_execute',observe)
    assert not any('create trigger' in sql or any('from '+kind+' ' in sql or 'update '+kind+' ' in sql
        for kind in versions.TRACKED) for sql in statements)


def test_prepare_all_supported_kinds_is_idempotent_metadata_only_and_existing_rows_use_zero(original):
    engine,tables=original
    first=prepare(engine)
    assert set(first['prepared'])==set(versions.TRACKED)
    assert prepare(engine)['prepared']==[]
    with engine.connect() as connection:assert connection.execute(select(versions.epochs)).first() is None
    for kind in tables:
        value=stamp(engine,kind)
        assert value==dict(protocol=versions.VERSION,kind=kind,identity_id=1,tracking=first['tracking'],revision=versions.ZERO)
        assert stamp(engine,kind,999) is None


@pytest.mark.parametrize('kind',tuple(versions.TRACKED))
def test_every_relevant_update_delete_and_low_id_reinsert_changes_revision(original,kind):
    engine,tables=original;table=tables[kind];pk=versions.PK[kind]
    prepare(engine,(kind,))
    previous=stamp(engine,kind)
    for field in versions.TRACKED[kind][1:]:
        with engine.begin() as connection:connection.execute(update(table).where(table.c[pk]==1).values(**{field:field_value(field,changed=True)}))
        current=stamp(engine,kind)
        assert current['tracking']==previous['tracking'] and current['revision'] not in {versions.ZERO,previous['revision']}
        previous=current
    with engine.begin() as connection:connection.execute(update(table).where(table.c[pk]==1).values(untracked='ignored'))
    assert stamp(engine,kind)==previous
    with engine.begin() as connection:connection.execute(delete(table).where(table.c[pk]==1))
    assert stamp(engine,kind) is None
    with engine.connect() as connection:
        tombstone=connection.scalar(select(versions.epochs.c.revision).where(versions.epochs.c.kind==kind,
            versions.epochs.c.identity_id==1))
    assert tombstone!=previous['revision']
    with engine.begin() as connection:connection.execute(table.insert().values(**{pk:1}))
    assert stamp(engine,kind)['revision'] not in {versions.ZERO,previous['revision'],tombstone}


def test_primary_key_move_invalidates_both_identities_without_losing_tombstone(original):
    engine,tables=original;prepare(engine,('objects',))
    with engine.begin() as connection:connection.execute(update(tables['objects']).values(id=101))
    assert stamp(engine,identity=1) is None
    assert stamp(engine,identity=101)['revision']!=versions.ZERO
    with engine.connect() as connection:
        assert {row.identity_id for row in connection.execute(select(versions.epochs))}=={1,101}


def test_rollback_preserves_original_and_revision_atomically(original):
    engine,tables=original;prepare(engine,('objects',))
    previous=stamp(engine)
    with engine.connect() as connection:
        transaction=connection.begin()
        connection.execute(update(tables['objects']).values(state='rolled-back'))
        assert connection.scalar(select(versions.epochs.c.revision))!=versions.ZERO
        transaction.rollback()
    assert stamp(engine)==previous
    with engine.connect() as connection:assert connection.scalar(select(tables['objects'].c.state))=='initial'


def test_stamp_and_inline_columns_never_materialize_unbounded_original_text(original):
    engine,tables=original;prepare(engine,('objects',));table=tables['objects']
    body='do-not-export-from-a-stamp 😀"\n'*50000
    with engine.begin() as connection:connection.execute(update(table).values(metadata_json=body,tags_json=body))
    statements=[]
    def observe(_c,_cur,sql,*_a):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',observe)
    try:
        current=stamp(engine)
        with engine.connect() as connection:
            row=connection.execute(select(table.c.id,*versions.columns('objects',table)).where(table.c.id==1)).mappings().one()
            assert versions.packet('objects',1,row)==current
    finally:event.remove(engine,'before_cursor_execute',observe)
    originals=[sql for sql in statements if 'from objects ' in sql]
    assert originals and all('metadata_json' not in sql and 'tags_json' not in sql for sql in originals)
    assert len(str(current))<512 and body[:100] not in str(current)
    with engine.connect() as connection:assert connection.scalar(select(table.c.metadata_json))==body


def test_extension_preserves_old_stamps_and_unknown_or_missing_guards_are_never_repaired(original):
    engine,_tables=original
    first=prepare(engine,('objects',));before=stamp(engine)
    assert prepare(engine,('sources',))['tracking']==first['tracking']
    assert stamp(engine)==before
    with engine.begin() as connection:
        connection.exec_driver_sql('DROP TRIGGER '+versions.PREFIX+'objects_update'+
            (' ON objects' if engine.dialect.name=='postgresql' else ''))
    with unit(engine) as (connection,budget),pytest.raises(jobs.Unavailable,match='GUARD_UNAVAILABLE'):
        versions.stamp(connection,'objects',1,budget)
    with unit(engine) as (connection,budget),pytest.raises(jobs.Unavailable,match='GUARD_INCOMPATIBLE'):
        versions.prepare(connection,budget,kinds=('objects',))
    with engine.connect() as connection:
        assert not versions.ready(connection,kinds=('objects',))
        assert versions.ready(connection,kinds=('sources',))
        assert connection.scalar(select(versions.control.c.tracking))==first['tracking']


def test_custom_definition_is_rejected_and_left_intact(original):
    engine,_tables=original;prepare(engine,('objects',))
    name=versions.PREFIX+'objects_update'
    with engine.begin() as connection:
        if engine.dialect.name=='postgresql':
            connection.exec_driver_sql('ALTER TABLE objects DISABLE TRIGGER '+name)
        else:
            connection.exec_driver_sql('DROP TRIGGER '+name)
            connection.exec_driver_sql('CREATE TRIGGER '+name+' AFTER UPDATE ON objects BEGIN SELECT 1; END')
    with engine.connect() as connection:assert not versions.ready(connection)
    with unit(engine) as (connection,budget),pytest.raises(jobs.Unavailable,match='INCOMPATIBLE'):
        versions.prepare(connection,budget,kinds=('objects',))
    with engine.connect() as connection:assert not versions.ready(connection)


def test_no_paid_root_or_insufficient_resources_cannot_install_or_read_tracking(original):
    engine,_tables=original
    with engine.begin() as connection:
        with pytest.raises(jobs.Unavailable,match='ROOT_UNIT_REQUIRED'):
            versions.prepare(connection,inputs.Budget(100,inputs.MAX_UNIT_BYTES,time.monotonic()+10),kinds=('objects',))
    with unit(engine,bytes=1) as (connection,budget),pytest.raises(inputs.Deferred):
        versions.prepare(connection,budget,kinds=('objects',))
    with engine.connect() as connection:assert connection.execute(select(versions.control)).first() is None


def test_future_control_is_not_adopted_or_reset(original):
    engine,_tables=original;prepare(engine,('objects',))
    with engine.begin() as connection:connection.execute(update(versions.control).values(protocol=999))
    with unit(engine) as (connection,budget),pytest.raises(jobs.Unavailable,match='CONTROL_INCOMPATIBLE'):
        versions.prepare(connection,budget,kinds=('objects',))
    with engine.connect() as connection:assert connection.scalar(select(versions.control.c.protocol))==999


def test_same_length_body_changes_and_deletion_invalidate_saved_row_fence(original):
    engine,tables=original;prepare(engine,('objects',))
    previous=stamp(engine)
    with unit(engine) as (connection,budget):assert versions.unchanged(connection,previous,budget)
    with engine.begin() as connection:connection.execute(update(tables['objects']).values(metadata_json='updated'))
    with unit(engine) as (connection,budget):assert not versions.unchanged(connection,previous,budget)
    current=stamp(engine)
    with engine.begin() as connection:connection.execute(delete(tables['objects']))
    with unit(engine) as (connection,budget):assert not versions.unchanged(connection,current,budget)
    for invalid in (dict(previous,protocol=True),dict(previous,kind='other'),dict(previous,identity_id=True),
            dict(previous,revision='bad'),dict(previous,extra='not-allowed')):
        with pytest.raises(jobs.Unavailable,match='STAMP_INCOMPATIBLE'):versions.validate(invalid)


def test_unclaimed_custom_guard_or_function_is_preserved_not_adopted(original):
    engine,_tables=original
    with engine.begin() as connection:
        if engine.dialect.name=='postgresql':
            connection.exec_driver_sql('CREATE FUNCTION '+versions.PREFIX+'objects() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RETURN NULL; END;$$')
        else:
            connection.exec_driver_sql('CREATE TRIGGER '+versions.PREFIX+'objects_update AFTER UPDATE ON objects BEGIN SELECT 1; END')
    with unit(engine) as (connection,budget),pytest.raises(jobs.Unavailable,match='ALREADY_EXISTS'):
        versions.prepare(connection,budget,kinds=('objects','sources'))
    with engine.connect() as connection:
        assert connection.execute(select(versions.control)).first() is None
        assert connection.execute(select(versions.epochs)).first() is None
        if engine.dialect.name=='postgresql':
            assert connection.scalar(text('SELECT prosrc FROM pg_proc WHERE oid=to_regprocedure(:function)'),
                dict(function=versions.PREFIX+'objects()'))=='BEGIN RETURN NULL; END;'


def test_changed_enabled_postgres_function_body_is_not_a_known_guard(original):
    engine,_tables=original
    if engine.dialect.name!='postgresql':pytest.skip('PostgreSQL function-body/tgenabled contract')
    prepare(engine,('objects',))
    with engine.begin() as connection:
        connection.exec_driver_sql('CREATE OR REPLACE FUNCTION '+versions.PREFIX+'objects() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN RETURN NULL; END;$$')
        assert connection.scalar(text('SELECT tgenabled FROM pg_trigger WHERE tgrelid=\'objects\'::regclass AND tgname=:name'),
            dict(name=versions.PREFIX+'objects_update'))=='O'
    with engine.connect() as connection:assert not versions.ready(connection)
    with unit(engine) as (connection,budget),pytest.raises(jobs.Unavailable,match='INCOMPATIBLE'):
        versions.prepare(connection,budget,kinds=('objects',))


def test_postgres_prepare_yields_to_active_original_writer_and_rolls_back_all_ddl(original):
    engine,tables=original
    if engine.dialect.name!='postgresql':pytest.skip('Real PostgreSQL original-table DDL lock contention')
    with engine.connect() as locker:
        transaction=locker.begin()
        locker.execute(update(tables['objects']).values(state='writing'))
        started=time.monotonic()
        with unit(engine) as (connection,budget),pytest.raises(DBAPIError):
            versions.prepare(connection,budget,kinds=('objects','sources'))
        assert time.monotonic()-started<3
        transaction.rollback()
    with engine.connect() as connection:
        assert connection.execute(select(versions.control)).first() is None
        assert connection.execute(select(versions.epochs)).first() is None
    assert prepare(engine,('objects',))['prepared']==['objects']


def test_expired_budget_after_first_trigger_rolls_back_ddl_and_removes_sql_guard(original):
    engine,_tables=original
    with unit(engine) as (connection,budget):
        observed=[]
        def expire(_c,_cursor,sql,*_args):
            if sql.lower().startswith('create trigger'):
                observed.append(sql);budget.deadline=time.monotonic()-1
        event.listen(connection,'after_cursor_execute',expire)
        try:
            with pytest.raises(inputs.Deferred):versions.prepare(connection,budget,kinds=('objects',))
        finally:event.remove(connection,'after_cursor_execute',expire)
        assert len(observed)==1
        assert connection.scalar(text('SELECT 1'))==1  # An expired guard must not poison rollback/cleanup.
        assert connection.execute(select(versions.control)).first() is None
        assert connection.execute(select(versions.epochs)).first() is None
    assert prepare(engine,('objects',))['prepared']==['objects']
