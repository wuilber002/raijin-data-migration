"""v103: inactive journals, durable absence fencing, no enrollment or repairs."""
from types import SimpleNamespace
from uuid import uuid4

import pytest
from sqlalchemy import create_engine, event, inspect, select, text

from app import main, console_read_models as rm
from app import console_export_pg_attempts as attempts, console_export_jobs as jobs
from app import console_export_resources as resources, console_export_runtime as runtime
from app import console_export_store as files
from app import console_export_pg_supervisor as supervisor, console_export_setup as setup
from app.production_migrations import migrate, PRODUCTION_SCHEMA_VERSION, ProductionMigrationError
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.fixture(params=['sqlite','postgresql'])
def schema(request):
    engine=create_engine('sqlite+pysqlite:///:memory:') if request.param=='sqlite' else request.getfixturevalue('pricing_postgres')
    assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    yield engine
    if request.param=='sqlite':engine.dispose()


def snapshot(connection):
    return {table.name:list(connection.execute(select(table))) for group in
        (rm.metadata,jobs.metadata,resources.metadata,attempts.metadata) for table in group.sorted_tables
        if connection.dialect.has_table(connection,table.name)}


def no_runtime(monkeypatch):
    def forbid(*_args,**_kwargs):pytest.fail('Migration admitted work or touched artifacts')
    for module,names in ((attempts,('enroll','begin','cleanup')),(resources,('configure','request','served')),
            (runtime,('configured','guarded_advance')),(files.Store,('initialize','create_job','write_part','cleanup_part'))):
        for name in names:monkeypatch.setattr(module,name,forbid)


def test_postgres_int4_is_never_accepted_as_a_native_bigint_counter(pricing_postgres):
    with pricing_postgres.begin() as connection:
        attempts.install(connection)
        connection.execute(text('ALTER TABLE console_export_pg_attempts ALTER COLUMN epoch TYPE INTEGER'))
        assert not attempts.ready(connection)
        with pytest.raises(jobs.Unavailable,match='SCHEMA_UNAVAILABLE'):
            attempts.preflight(connection,mandatory=True)


def test_upgrade_from102_is_metadata_only_and_keeps_all_flags_and_jobs_unenrolled(schema,monkeypatch):
    with schema.begin() as connection:
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=103'))
        attempts.metadata.drop_all(connection)
        before=snapshot(connection)
        history=list(connection.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')))
    no_runtime(monkeypatch)
    statements=[]
    def observe(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(schema,'before_cursor_execute',observe)
    try:
        assert migrate(schema,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
        assert migrate(schema,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(schema,'before_cursor_execute',observe)
    with schema.connect() as connection:
        assert attempts.deployment_ready(connection)
        assert connection.execute(select(attempts.attempts)).first() is None
        assert tuple(connection.execute(select(attempts.control)).one())==(1,1)
        assert {key:rows for key,rows in snapshot(connection).items() if key in before}==before
        assert list(connection.execute(text('SELECT * FROM raijin_schema_revisions WHERE version<103 ORDER BY version')))==history
    assert not any(sql.startswith(prefix) for sql in statements for prefix in (
        'select objects.','select tasks.','select waves.','update objects ','update sources ','update waves ',
        'insert into objects ','insert into sources ','insert into waves ','delete from objects '))
    assert not any(' from objects' in sql or ' from transfer_queue_items' in sql for sql in statements)


def test_existing_known_private_attempt_and_disabled_quotas_are_preserved_without_adoption(schema,monkeypatch):
    config=SimpleNamespace(binding='a'*64,storage_identity='e'*32)
    with schema.begin() as connection:
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=103'))
        resources.configure(connection,tenant='known-native',binding=config.binding,enabled=True,
            policy=resources.Policy(min_free_bytes=1))
        identity=resources.request(connection,binding=config.binding,owner=7,kind='source-inventory',scope=1,
            request_key=uuid4().hex,byte_limit=1024,input_limit=attempts.META_BYTES,retention_seconds=3600)['job_id']
        attempts.enroll(connection,identity,config)
        resources.configure(connection,tenant='known-native',binding=config.binding,enabled=False,
            policy=resources.Policy(min_free_bytes=1))
        before=snapshot(connection)
    no_runtime(monkeypatch)
    assert migrate(schema,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    with schema.connect() as connection:assert snapshot(connection)==before


@pytest.mark.parametrize('receipt,damage',[(False,'future'),(False,'partial'),(True,'missing'),
    (True,'future'),(True,'extra-column'),(True,'nullable')])
def test_unknown_or_lost_native_schema_never_gets_repaired_or_relabelled(schema,monkeypatch,receipt,damage):
    with schema.begin() as connection:
        if not receipt:connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=103'))
        if damage=='missing':attempts.metadata.drop_all(connection)
        elif damage=='partial':attempts.attempts.drop(connection)
        elif damage=='future':connection.execute(attempts.control.update().values(protocol=999))
        elif damage=='extra-column':connection.execute(text('ALTER TABLE console_export_pg_attempts ADD COLUMN future_payload TEXT'))
        else:
            attempts.control.drop(connection)
            connection.execute(text('CREATE TABLE console_export_pg_attempt_control (id INTEGER NOT NULL PRIMARY KEY,protocol INTEGER)'))
            connection.execute(text('INSERT INTO console_export_pg_attempt_control VALUES (1,1)'))
        before=snapshot(connection)
        columns={name:inspect(connection).get_columns(name) for name in attempts.metadata.tables
            if connection.dialect.has_table(connection,name)}
        history=list(connection.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')))
    no_runtime(monkeypatch)
    statements=[]
    def observe(_c,_cursor,sql,*_args):statements.append(' '.join(sql.lower().split()))
    event.listen(schema,'before_cursor_execute',observe)
    try:
        with pytest.raises(ProductionMigrationError,match='Native detailed export schema'):
            migrate(schema,main.Base.metadata)
    finally:event.remove(schema,'before_cursor_execute',observe)
    with schema.connect() as connection:
        assert snapshot(connection)==before
        assert list(connection.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')))==history
        for name,expected in columns.items():
            actual=inspect(connection).get_columns(name)
            assert [(row['name'],row['nullable'],str(row['type'])) for row in actual]==[
                (row['name'],row['nullable'],str(row['type'])) for row in expected]
    assert not any(sql.startswith(('alter ','update ','insert ','delete ','drop ')) for sql in statements)


def test_v103_receipt_blocks_root_fallback_even_if_both_native_tables_disappear(schema):
    config=SimpleNamespace(binding='a'*64,storage_identity='e'*32)
    with schema.begin() as connection:
        resources.configure(connection,tenant='native',binding=config.binding,enabled=True,
            policy=resources.Policy(min_free_bytes=1))
        identity=resources.request(connection,binding=config.binding,owner=7,kind='source-inventory',scope=1,
            request_key=uuid4().hex,byte_limit=1024,input_limit=attempts.META_BYTES,retention_seconds=3600)['job_id']
        attempts.enroll(connection,identity,config)
        attempts.metadata.drop_all(connection)
        owner=resources.state(connection)
        assert attempts.required(connection)
        for native in (True,False):
            with pytest.raises(jobs.Unavailable,match='SCHEMA_UNAVAILABLE'):
                resources.next_job(connection,owner,jobs.now(),native=native)
        with pytest.raises(jobs.Unavailable,match='SCHEMA_UNAVAILABLE'):attempts.optional(connection,identity)
        assert jobs._get(connection,identity)['state']=='PREPARING'
        assert resources.state(connection)['reserved_jobs']==1


def test_service_preflight_uses_actual_migrated_receipt_and_does_not_admit_or_enable(schema,tmp_path,monkeypatch):
    if schema.dialect.name!='postgresql':
        with pytest.raises(jobs.Unavailable,match='POSTGRES_REQUIRED'):
            supervisor.service_preflight(schema,object(),supervisor.Limits())
        return
    root=tmp_path/'native-output';key=tmp_path/'key.json'
    setup.initialize(root,key)
    config=runtime.read_config(root,key)
    with schema.begin() as connection:
        resources.configure(connection,tenant='deployed-native',binding=config.binding,enabled=False,
            policy=resources.Policy(min_free_bytes=1))
        before=snapshot(connection)
    no_runtime(monkeypatch)
    supervisor.service_preflight(schema,config,supervisor.Limits())
    with schema.connect() as connection:assert snapshot(connection)==before
    assert supervisor.run_once(schema,config).state in {'HELD','IDLE'}
    with schema.begin() as connection:
        connection.execute(text("UPDATE raijin_schema_revisions SET checksum='bad' WHERE version=103"))
    with pytest.raises(jobs.Unavailable,match='DEPLOYMENT_SCHEMA_UNAVAILABLE'):
        supervisor.service_preflight(schema,config,supervisor.Limits())
