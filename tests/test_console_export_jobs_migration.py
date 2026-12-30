"""Schema95 is an inactive journal, not a capture/worker/filesystem request."""
import re

import pytest
from sqlalchemy import create_engine,event,select,text,update

from app import main,console_read_models as rm,console_export_jobs as jobs,console_export_store as store
from app import console_generation_cleanup as cleanup
from app.production_migrations import migrate,PRODUCTION_SCHEMA_VERSION
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.mark.parametrize('backend',['sqlite','postgresql'])
@pytest.mark.parametrize('future_rows',[False,True])
def test_schema95_only_installs_empty_journal_or_preserves_future_rows(backend,future_rows,request,monkeypatch):
    engine=create_engine('sqlite+pysqlite:///:memory:') if backend=='sqlite' else request.getfixturevalue('pricing_postgres')
    assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    with engine.begin() as connection:
        if future_rows:
            jobs.request(connection,tenant='installation-owner',owner=7,kind='tasks',scope=0,
                request_key='a'*32,byte_limit=1024,retention_seconds=3600)
            connection.execute(update(jobs.jobs).values(protocol=999))
            originals={table.name:list(connection.execute(select(table))) for table in jobs.metadata.sorted_tables}
        else:
            jobs.metadata.drop_all(connection)
            originals={table.name:[] for table in jobs.metadata.sorted_tables}
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=95'))
        history=list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        control=rm.state(connection)
        flags=list(connection.execute(select(rm.routes)))
        inbox=list(connection.execute(select(rm.changes)))
        contract=cleanup.TABLE_CONTRACT
    def no_filesystem(*_a,**_k):pytest.fail('Migration initialized/exported files')
    for method in ('initialize','create_job','write_part','delete_part'):
        monkeypatch.setattr(store.Store,method,no_filesystem)
    statements=[]
    def record(_c,_cu,sql,*_a):statements.append(' '.join(sql.lower().split()))
    event.listen(engine,'before_cursor_execute',record)
    try:
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
        assert migrate(engine,main.Base.metadata)==PRODUCTION_SCHEMA_VERSION
    finally:event.remove(engine,'before_cursor_execute',record)
    with engine.connect() as connection:
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<95 ORDER BY version')))==history
        assert rm.state(connection)==control
        assert list(connection.execute(select(rm.routes)))==flags
        assert list(connection.execute(select(rm.changes)))==inbox
        for table in jobs.metadata.sorted_tables:assert list(connection.execute(select(table)))==originals[table.name]
        assert cleanup.TABLE_CONTRACT==contract==cleanup.V55_TABLE_CONTRACT
    from test_console_flight_capacity_inputs_migration import without_runtime_capture_ddl
    assert not any(re.search(r'\b(?:from|join|update|into)\s+(?:objects|sources|waves|tasks|events|transfer_queue_items)\b',sql)
        or sql.startswith(('create trigger ','create or replace function ','insert into console_export_',
            'update console_export_','update console_read_control ','insert into console_read_changes '))
        for sql in without_runtime_capture_ddl(statements))
    assert not set(jobs.metadata.tables)&set(rm.ENTITY_TABLES)
    assert not set(jobs.metadata.tables)&set(cleanup.TABLES)
    if backend=='sqlite':engine.dispose()
