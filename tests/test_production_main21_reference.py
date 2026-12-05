"""Frozen approved main, not the feature ORM pretending to be an old schema."""
from pathlib import Path
import hashlib

import pytest
from sqlalchemy import create_engine,event,inspect,text

from app.production_migrations import current_revision,migration_checksum
from app.production_migrations import migrate,validate_existing_revision_history,MIGRATION_DESCRIPTIONS,PRODUCTION_SCHEMA_VERSION,ProductionMigrationError
from app import main
from test_cost_pricing_reads_postgres import pricing_postgres

COMMIT='69dc6a20f7386210b88735eb73239891bf4de74d'
CHECKSUMS={
    'postgresql':'f3444f0a44c1f419fc4f6004cc1b04590f592bd41b571e193e1e5619f0932c15',
    'sqlite':'faf9294296f2182fd9beb1a1181a25df93a17d9db89bc84f1584a7579b0dfe66',
}
DESCRIPTIONS={
    20:'Persist scoped AWS STS authentication blocks with explicit validated administrative unlock',
    21:'Persist source wave configurations, serial pipeline admission and generation completion',
}


@pytest.fixture(params=['sqlite','postgresql'])
def main21(request):
    engine=create_engine('sqlite+pysqlite:///:memory:') if request.param=='sqlite' else request.getfixturevalue('pricing_postgres')
    source=Path('tests/fixtures/main21-'+request.param+'.sql').read_text()
    assert hashlib.sha256(source.encode()).hexdigest()==CHECKSUMS[request.param]
    assert COMMIT in source.splitlines()[0]
    with engine.begin() as connection:
        # The PG pricing fixture owns only these two disposable stub tables.
        # This immutable baseline must create its OWN actual main definitions.
        for table in ('cost_pricing','aws_connections'):
            if inspect(connection).has_table(table):connection.exec_driver_sql('DROP TABLE '+table)
        # Trusted generated DDL/scalars; no functions or semicolons in strings.
        statements='\n'.join(line for line in source.splitlines() if not line.lstrip().startswith('--'))
        for statement in statements.split(';'):
            if statement.strip():connection.exec_driver_sql(statement)
    yield engine
    if request.param=='sqlite':engine.dispose()


def test_frozen_reference_has_real_main21_history_domain_rows_and_no_read_model(main21):
    assert current_revision(main21)==21
    with main21.connect() as connection:
        rows=connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')).mappings().all()
        assert [row['version'] for row in rows]==list(range(1,22))
        for row in rows:
            assert row['checksum']==migration_checksum(row['version'],row['description'])
            if row['version'] in DESCRIPTIONS:assert row['description']==DESCRIPTIONS[row['version']]
        tables=inspect(connection).get_table_names()
        assert 'console_read_control' not in tables
        assert 'wave_creation_configurations' in tables
        assert connection.execute(text('SELECT id,object_key,size_bytes,metadata_json,tags_json FROM objects')).one()==(
            1,'fixture-object',722,'{"fixture":"main21"}','{}')
        assert connection.execute(text('SELECT id,creation_configuration_id FROM waves')).one()==(1,1)
        assert connection.scalar(text('SELECT count(*) FROM wave_creation_configurations'))==1


def test_main21_upgrades_without_rewriting_history_or_domain_and_keeps_readers_off(main21):
    from app import console_read_models as rm
    with main21.connect() as connection:
        before=list(connection.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')))
        tables=set(inspect(connection).get_table_names())
        columns={table:[column['name'] for column in inspect(connection).get_columns(table)] for table in tables}
        def domain(connection):
            return {table:list(connection.execute(text('SELECT '+','.join('"'+name+'"' for name in names)+' FROM "'+table+'"')))
                for table,names in columns.items() if table!='raijin_schema_revisions'}
        originals=domain(connection)
    statements=[]
    def record(_c,_cu,sql,*_a):statements.append(' '.join(sql.lower().split()))
    event.listen(main21,'before_cursor_execute',record)
    try:
        assert migrate(main21,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
        assert migrate(main21,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(main21,'before_cursor_execute',record)
    with main21.connect() as connection:
        assert list(connection.execute(text('SELECT * FROM raijin_schema_revisions WHERE version<=21 ORDER BY version')))==before
        assert domain(connection)==originals
        assert tables<=set(inspect(connection).get_table_names())
        control=rm.state(connection)
        assert control['state']=='OFF' and not control['capture_enabled'] and not control['baseline_complete']
        assert connection.execute(rm.routes.select()).first() is None
        assert connection.execute(rm.changes.select()).first() is None
    assert not any(sql.startswith(('update objects ','delete from objects ','insert into objects ',
        'update sources ','delete from sources ','insert into sources ','update waves ','insert into waves ',
        'delete from waves ','update wave_creation_configurations ','delete from wave_creation_configurations '))
        for sql in statements)
    assert not any(sql.startswith('select ') and (' from objects' in sql or ' from transfer_queue_items' in sql)
        for sql in statements)


def test_old_experimental_numbering_is_not_relabelled_or_repaired(main21):
    description = 'Add opt-in incremental console projections, coalesced transactional outbox and resumable bootstrap'
    with main21.begin() as connection:
        connection.execute(text('UPDATE raijin_schema_revisions SET description=:description,checksum=:checksum WHERE version=20'),
            dict(description=description, checksum=migration_checksum(20, description)))
        before = list(connection.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')))
        tables = set(inspect(connection).get_table_names())
    statements = []
    def record(_c, _cu, sql, *_a):
        statements.append(' '.join(sql.lower().split()))
    event.listen(main21, 'before_cursor_execute', record)
    try:
        with pytest.raises(ProductionMigrationError, match='revision 20'):
            migrate(main21, main.Base.metadata)
    finally:
        event.remove(main21, 'before_cursor_execute', record)
    with main21.connect() as connection:
        assert list(connection.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version'))) == before
        assert set(inspect(connection).get_table_names()) == tables
    assert not any(sql.startswith(('alter ', 'update ', 'insert ', 'delete ', 'create index ')) for sql in statements)


@pytest.mark.parametrize('backend',['sqlite','postgresql'])
def test_preflight_is_readonly_and_allows_missing_legacy_checksum_column(backend,request):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    with engine.begin() as connection:
        connection.exec_driver_sql('CREATE TABLE raijin_schema_revisions(version INTEGER PRIMARY KEY,description TEXT NOT NULL)')
        connection.execute(text('INSERT INTO raijin_schema_revisions(version,description) VALUES(1,:description)'),
            dict(description=MIGRATION_DESCRIPTIONS[1]))
    with engine.connect() as connection:
        transaction=connection.begin()
        if backend=='postgresql':connection.exec_driver_sql('SET TRANSACTION READ ONLY')
        else:connection.exec_driver_sql('PRAGMA query_only=ON')
        validate_existing_revision_history(connection)
        assert 'checksum' not in {column['name'] for column in inspect(connection).get_columns('raijin_schema_revisions')}
        transaction.rollback()
    if backend=='sqlite':engine.dispose()
