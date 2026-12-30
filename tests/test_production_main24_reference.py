"""Published main24 is not private projection24; preserve both proven lineages."""
from datetime import datetime,timezone,timedelta
import hashlib
from pathlib import Path

import pytest
from sqlalchemy import event,inspect,select,text

from app import main,console_read_models as rm,import_missing_reports as reports
from app.production_migrations import (migrate,current_revision,MIGRATION_DESCRIPTIONS,
    PRODUCTION_SCHEMA_VERSION,ProductionMigrationError,migration_checksum,MAIN_24_DESCRIPTION)
from test_production_main23_reference import main23
from test_production_main22_reference import main22,original_rows
from test_production_main21_reference import main21
from test_cost_pricing_reads_postgres import pricing_postgres

CHECKSUMS={'sqlite':'14fe6d092cde5c01d8e7df77b671e962580666106aa53d069fc6757690cb12f4',
    'postgresql':'cc4a279eae50614a530c09f321101b49dec11e3f69bbb51f2700c37171a07582'}


@pytest.fixture
def main24(main23):
    raw=Path('tests/fixtures/main24-'+main23.dialect.name+'.sql').read_text()
    assert hashlib.sha256(raw.encode()).hexdigest()==CHECKSUMS[main23.dialect.name]
    assert 'b6b7699e9a35f3565f90d517657c1096098f9949' in raw.splitlines()[0]
    with main23.begin() as c:
        for statement in '\n'.join(line for line in raw.splitlines() if not line.startswith('--')).split(';'):
            if statement.strip():c.exec_driver_sql(statement)
        stamp=datetime(2026,12,7,tzinfo=timezone.utc)
        row=dict(id='aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee',source_id=1,owner_id=7,
            owner_label='operator',mode='import-pipeline',content_hash='a'*64,source_hash='b'*64,
            storage_class='',missing_hash='c'*64,selection_hash='d'*64,csv_hash='e'*64,
            csv_size_bytes=3,csv_body=b'csv',missing_count=4,accepted_count=1284,accepted_bytes=239,
            created_at=stamp,expires_at=stamp+timedelta(minutes=30),delivered_at=stamp,
            confirmed_at=stamp,consumed_at=stamp,configuration_id=1)
        c.execute(reports.reports.insert().values(**row))
    return main23


def test_published_main24_converges_without_rewriting_audit_or_domain_or_receipts(main24):
    assert current_revision(main24)==24
    with main24.connect() as c:
        domain=original_rows(c);audit=c.execute(select(reports.reports)).all()
        receipts=c.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')).all()
    statements=[]
    def trace(c,cursor,sql,*args):statements.append(' '.join(sql.lower().split()))
    event.listen(main24,'before_cursor_execute',trace)
    try:
        assert migrate(main24,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
        assert migrate(main24,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(main24,'before_cursor_execute',trace)
    with main24.connect() as c:
        assert original_rows(c)==domain
        assert c.execute(select(reports.reports)).all()==audit
        assert c.execute(text('SELECT * FROM raijin_schema_revisions WHERE version<=24 ORDER BY version')).all()==receipts
        assert c.scalar(text('SELECT description FROM raijin_schema_revisions WHERE version=24'))==MAIN_24_DESCRIPTION
        assert rm.state(c)['state']=='OFF' and not rm.state(c)['capture_enabled']
        assert c.execute(select(rm.routes)).first() is None
        assert c.execute(select(rm.changes)).first() is None
    assert not any(sql.startswith(('update objects ','update sources ','update waves ',
        'update import_missing_reports','delete from import_missing_reports','select objects.')) for sql in statements)


@pytest.mark.parametrize('damage',['checksum','mixed23','missing-table','column','index','partial-index','unique-index'])
def test_damaged_canonical_main24_is_rejected_before_mutation(main24,damage):
    with main24.begin() as c:
        if damage=='checksum':c.execute(text("UPDATE raijin_schema_revisions SET checksum='bad' WHERE version=24"))
        elif damage=='mixed23':c.execute(text('UPDATE raijin_schema_revisions SET description=:d,checksum=:s WHERE version=23'),
            dict(d=MIGRATION_DESCRIPTIONS[23],s=migration_checksum(23,MIGRATION_DESCRIPTIONS[23])))
        elif damage=='missing-table':c.execute(text('DROP TABLE import_missing_reports'))
        elif damage=='column':c.execute(text('ALTER TABLE import_missing_reports RENAME COLUMN csv_body TO lost_body'))
        else:
            c.execute(text('DROP INDEX ix_import_missing_reports_source_id'))
            if damage!='index':
                unique='UNIQUE ' if damage=='unique-index' else ''
                suffix=' WHERE source_id>0' if damage=='partial-index' else ''
                c.execute(text('CREATE '+unique+'INDEX ix_import_missing_reports_source_id ON import_missing_reports (source_id)'+suffix))
        receipts=c.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')).all()
        tables=set(inspect(c).get_table_names())
    statements=[]
    def trace(c,cursor,sql,*args):statements.append(' '.join(sql.lower().split()))
    event.listen(main24,'before_cursor_execute',trace)
    try:
        with pytest.raises(ProductionMigrationError):migrate(main24,main.Base.metadata)
    finally:event.remove(main24,'before_cursor_execute',trace)
    with main24.connect() as c:
        assert c.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')).all()==receipts
        assert set(inspect(c).get_table_names())==tables
    assert not any(sql.startswith(('alter ','insert ','update ','delete ','create ')) for sql in statements)


def test_private117_adds_only_empty_audit_family_without_resetting_capture_or_progress(main22):
    migrate(main22,main.Base.metadata)
    with main22.begin() as c:
        reports.metadata.drop_all(c)
        c.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=118'))
        c.execute(rm.control.update().values(capture_enabled=True,baseline_complete=True,state='SHADOW',version=41))
        current=rm.state(c)
        c.execute(rm.routes.insert().values(tenant_id=current['tenant_id'],route='transfer-queue',
            scope_id=0,enabled=True,verified_version=41,verified_at=rm.now()))
        c.execute(rm.bootstrap.insert().values(tenant_id=current['tenant_id'],entity_type='objects',cursor_id=7654322,enumerated=True))
        tables=(rm.control,rm.routes,rm.bootstrap,rm.changes,rm.facts.panel_jobs)
        before={table.name:c.execute(select(table)).all() for table in tables}
        receipts=c.execute(text('SELECT * FROM raijin_schema_revisions ORDER BY version')).all()
    statements=[]
    def trace(c,cursor,sql,*args):statements.append(' '.join(sql.lower().split()))
    event.listen(main22,'before_cursor_execute',trace)
    try:migrate(main22,main.Base.metadata)
    finally:event.remove(main22,'before_cursor_execute',trace)
    with main22.connect() as c:
        from queue_migration_checks import assert_queue_republication
        assert_queue_republication(c, tables, before)
        assert c.execute(text('SELECT * FROM raijin_schema_revisions WHERE version<118 ORDER BY version')).all()==receipts
        assert c.scalar(select(reports.reports.c.id)) is None
    assert len([sql for sql in statements if sql.startswith(('create ','alter ','drop '))])==2
    assert not any(' from '+name in sql for sql in statements for name in ('objects','transfer_queue_items','console_read_ledger','console_read_cells'))
    with main22.begin() as c:reports.metadata.drop_all(c)
    with pytest.raises(ProductionMigrationError):migrate(main22,main.Base.metadata)
