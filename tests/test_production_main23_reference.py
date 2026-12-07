"""Canonical main23 and private projection23 remain distinct immutable receipts."""
from pathlib import Path
import hashlib

import pytest
from sqlalchemy import event,inspect,select,text

from app import main,console_read_models as rm
from app.production_migrations import (migrate,current_revision,migration_checksum,
    PRODUCTION_SCHEMA_VERSION,MIGRATION_DESCRIPTIONS,ProductionMigrationError)
from test_production_main22_reference import main22,original_rows
from test_production_main21_reference import main21
from test_cost_pricing_reads_postgres import pricing_postgres

MAIN23='Add exact-key import discovery drafts, per-key checkpoints and expiring inventory holds'
CHECKSUMS={'sqlite':'b1241402c218019ebe0b934ce22b50259c17bfe880c8655dd55b58a3f6960498',
    'postgresql':'12e5c5fa535503be24855c3d475a9a6d28e472cfdeebe1567bef1c4d797e053a'}
TABLES=('import_discovery_drafts','import_discovery_items','import_discovery_holds')


@pytest.fixture
def main23(main22):
    path=Path('tests/fixtures/main23-'+main22.dialect.name+'.sql');data=path.read_text()
    assert hashlib.sha256(data.encode()).hexdigest()==CHECKSUMS[main22.dialect.name]
    assert 'b0afce96a1c385e1b6f03db23492a453f244337b' in data.splitlines()[0]
    with main22.begin() as connection:
        sql='\n'.join(line for line in data.splitlines() if not line.startswith('--'))
        for statement in sql.split(';'):
            if statement.strip():connection.exec_driver_sql(statement)
        # An in-flight import's ownership/checkpoint/hold MUST survive the
        # projection upgrade. These are accepted metadata, not SDK fixtures.
        connection.execute(text("INSERT INTO import_discovery_drafts VALUES"
            " ('aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa',1,7,9001,'content','source','COMPLETED',1,1,1,"
            "'2026-12-07 01:20:00','2099-12-07 01:50:00')"))
        connection.execute(text("INSERT INTO import_discovery_items VALUES"
            " ('aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa',0,'fixture-object','FOUND',NULL,1)"))
        connection.execute(text("INSERT INTO import_discovery_holds VALUES"
            " (1,'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa','2099-12-07 01:50:00')"))
    return main22


def test_main23_installs_skipped_projection_foundation_and_preserves_all_receipts_and_holds(main23):
    assert current_revision(main23)==23
    with main23.connect() as connection:
        before=original_rows(connection)
        imports={name:list(connection.execute(text('SELECT * FROM '+name+' ORDER BY 1'))) for name in TABLES}
        history=list(connection.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')))
        assert history[-1].description==MAIN23
        assert 'console_read_control' not in inspect(connection).get_table_names()
    queries=[]
    def capture(_c,_cur,sql,*_args):queries.append(' '.join(sql.lower().split()))
    event.listen(main23,'before_cursor_execute',capture)
    try:
        assert migrate(main23,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
        assert migrate(main23,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(main23,'before_cursor_execute',capture)
    with main23.connect() as connection:
        assert original_rows(connection)==before
        assert {name:list(connection.execute(text('SELECT * FROM '+name+' ORDER BY 1'))) for name in TABLES}==imports
        assert list(connection.execute(text('SELECT * FROM raijin_schema_revisions WHERE version<=23 ORDER BY version')))==history
        control=rm.state(connection)
        assert control['state']=='OFF' and not control['capture_enabled'] and not control['baseline_complete']
        assert connection.execute(select(rm.routes)).first() is None
        assert connection.execute(select(rm.changes)).first() is None
        assert 'console_inventory_members' in inspect(connection).get_table_names()
    assert not any(sql.startswith('select ') and (' from objects' in sql or ' from transfer_queue_items' in sql
        or ' from import_discovery_' in sql) for sql in queries)
    assert not any(sql.startswith(('update objects ','update sources ','update waves ',
        'update import_discovery_','delete from import_discovery_')) for sql in queries)


@pytest.mark.parametrize('damage',['checksum','mixed22','one-table','no-tables','index','type',
    'unique-index','partial-index'])
def test_main23_corruption_is_rejected_before_any_ddl_or_history_repair(main23,damage):
    from app.production_migrations import LEGACY_FEATURE_22_DESCRIPTION
    with main23.begin() as connection:
        if damage=='checksum':
            connection.execute(text("UPDATE raijin_schema_revisions SET checksum='wrong' WHERE version=23"))
        elif damage=='mixed22':
            connection.execute(text('UPDATE raijin_schema_revisions SET description=:d,checksum=:c WHERE version=22'),
                dict(d=LEGACY_FEATURE_22_DESCRIPTION,c=migration_checksum(22,LEGACY_FEATURE_22_DESCRIPTION)))
        elif damage in ('one-table','no-tables'):
            connection.execute(text('DROP TABLE import_discovery_holds'))
            if damage=='no-tables':
                connection.execute(text('DROP TABLE import_discovery_items'))
                connection.execute(text('DROP TABLE import_discovery_drafts'))
        elif damage=='index':connection.execute(text('DROP INDEX ix_import_discovery_pending'))
        elif damage in ('unique-index','partial-index'):
            connection.execute(text('DROP INDEX ix_import_discovery_drafts_source_id'))
            unique='UNIQUE ' if damage=='unique-index' else ''
            predicate=' WHERE source_id>0' if damage=='partial-index' else ''
            connection.execute(text('CREATE '+unique+'INDEX ix_import_discovery_drafts_source_id '
                'ON import_discovery_drafts (source_id)'+predicate))
        else:connection.execute(text('ALTER TABLE import_discovery_items RENAME COLUMN object_key TO unknown_key'))
        history=list(connection.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')))
        tables=set(inspect(connection).get_table_names())
    queries=[]
    def capture(_c,_cur,sql,*_args):queries.append(' '.join(sql.lower().split()))
    event.listen(main23,'before_cursor_execute',capture)
    try:
        with pytest.raises(ProductionMigrationError):migrate(main23,main.Base.metadata)
    finally:event.remove(main23,'before_cursor_execute',capture)
    with main23.connect() as connection:
        assert list(connection.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')))==history
        assert set(inspect(connection).get_table_names())==tables
    assert not any(sql.startswith(('alter ','insert ','update ','delete ','create index ')) for sql in queries)


def test_private107_adds_empty_import_family_without_relabelling_its_original23(main22):
    assert migrate(main22,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    with main22.begin() as connection:
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=108'))
        for name in ('import_discovery_holds','import_discovery_items','import_discovery_drafts'):
            connection.execute(text('DROP TABLE '+name))
        before=list(connection.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')))
        assert before[22].description==MIGRATION_DESCRIPTIONS[23] and before[22].description!=MAIN23
    assert migrate(main22,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    assert migrate(main22,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    with main22.connect() as connection:
        assert list(connection.execute(text('SELECT * FROM raijin_schema_revisions WHERE version<108 ORDER BY version')))==before
        for name in TABLES:assert connection.execute(text('SELECT * FROM '+name+' LIMIT 1')).first() is None
    # On this lineage receipt23 is NOT main's import receipt. Once108 has
    # receipted the family, losing ALL three tables must still fail closed.
    with main22.begin() as connection:
        for name in ('import_discovery_holds','import_discovery_items','import_discovery_drafts'):
            connection.execute(text('DROP TABLE '+name))
        receipts=list(connection.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')))
        tables=set(inspect(connection).get_table_names())
    queries=[]
    def capture(_c,_cur,sql,*_args):queries.append(' '.join(sql.lower().split()))
    event.listen(main22,'before_cursor_execute',capture)
    try:
        with pytest.raises(ProductionMigrationError,match='Exact-key import discovery schema'):
            migrate(main22,main.Base.metadata)
    finally:event.remove(main22,'before_cursor_execute',capture)
    with main22.connect() as connection:
        assert list(connection.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')))==receipts
        assert set(inspect(connection).get_table_names())==tables
    assert not any(sql.startswith(('alter ','insert ','update ','delete ','create index ',
        'create table import_discovery_')) for sql in queries)
