"""Schema97 registers empty quota/directory metadata without runtime actions."""
import re

import pytest
from sqlalchemy import create_engine, event, select, text

from app import (main, console_read_models as rm, console_export_jobs as jobs,
    console_export_resources as resources, console_export_runtime as runtime,
    console_export_store as files, console_generation_cleanup as cleanup)
from app.production_migrations import migrate, PRODUCTION_SCHEMA_VERSION
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.mark.parametrize('backend', ['sqlite', 'postgresql'])
@pytest.mark.parametrize('future', [False, True])
def test_schema97_has_no_enrollment_admission_files_or_quota_release(backend, future, request, monkeypatch):
    engine = create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    assert migrate(engine, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with engine.begin() as connection:
        if future:
            connection.execute(resources.control.insert().values(id=1, protocol=999, tenant_id='future-installation', enabled=True,
                revision=55, binding='f'*64, policy_json='{}', policy_sha256='e'*64, reserved_jobs=99,
                output_bytes=99999, input_bytes=11111, updated_at=jobs.now()))
            connection.execute(resources.owners.insert().values(tenant_id='future-installation', owner_id=7,
                protocol=999, reserved_jobs=99, output_bytes=99999, input_bytes=11111))
            connection.execute(resources.reservations.insert().values(job_id='a'*32, protocol=999,
                tenant_id='future-installation', owner_id=7, output_bytes=99999, input_bytes=11111,
                state='FUTURE', next_at=jobs.now(), last_served_at=jobs.now(), last_served_revision=10))
        else:
            resources.metadata.drop_all(connection)
        original = {table.name: list(connection.execute(select(table))) if future else [] for table in resources.metadata.sorted_tables}
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=97'))
        history = list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        root, flags, inbox = rm.state(connection), list(connection.execute(select(rm.routes))), list(connection.execute(select(rm.changes)))
    def forbid(*_a, **_k):
        pytest.fail('Migration invoked export runtime or filesystem')
    for name in ('configure', 'request', 'cancel', 'expire', 'served'):
        monkeypatch.setattr(resources, name, forbid)
    monkeypatch.setattr(runtime, 'guarded_advance', forbid)
    monkeypatch.setattr(runtime, 'configured', forbid)
    for name in ('initialize', 'create_job', 'write_part', 'delete_part', 'available_bytes'):
        monkeypatch.setattr(files.Store, name, forbid)
    statements = []
    def record(_c, _cur, statement, *_args):
        statements.append(' '.join(statement.lower().split()))
    event.listen(engine, 'before_cursor_execute', record)
    try:
        assert migrate(engine, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine, 'before_cursor_execute', record)
    with engine.connect() as connection:
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<97 ORDER BY version'))) == history
        assert rm.state(connection) == root
        assert list(connection.execute(select(rm.routes))) == flags
        assert list(connection.execute(select(rm.changes))) == inbox
        for table in resources.metadata.sorted_tables:
            assert list(connection.execute(select(table))) == original[table.name]
    assert not any(re.search(r'\b(?:from|join|update|into) (?:objects|sources|waves|tasks|events|transfer_queue_items)\b', sql)
        or sql.startswith(('insert into console_export_', 'update console_export_', 'update console_read_control ',
            'insert into console_read_changes ')) for sql in statements)
    assert not set(resources.metadata.tables) & set(rm.ENTITY_TABLES)
    assert not set(resources.metadata.tables) & set(cleanup.TABLES)
    assert cleanup.TABLE_CONTRACT == cleanup.V42_TABLE_CONTRACT
    if backend == 'sqlite':
        engine.dispose()
