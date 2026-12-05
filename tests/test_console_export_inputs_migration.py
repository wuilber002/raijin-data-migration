"""Schema96 adds empty native export inputs, never a producer or activation."""
import re

import pytest
from sqlalchemy import create_engine, event, select, text

from app import main, console_export_inputs as inputs, console_export_jobs as jobs, console_read_models as rm
from app import console_generation_cleanup as cleanup
from app.production_migrations import migrate, PRODUCTION_SCHEMA_VERSION
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.mark.parametrize('backend', ['sqlite', 'postgresql'])
@pytest.mark.parametrize('future', [False, True])
def test_schema96_only_installs_empty_inputs_or_preserves_future_rows(backend, future, request, monkeypatch):
    engine = create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    assert migrate(engine, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    with engine.begin() as connection:
        if future:
            connection.execute(inputs.frames.insert().values(input_id='a'*32, protocol=999,
                tenant_id='future-logical-owner', kind='future-kind', scope_id=11,
                root_namespace='future-root-namespace', root_generation='b'*32, root_version=100,
                root_contract=999, sampled_at=jobs.now(), captured_at=jobs.now(), state='FUTURE',
                raw_body='{}', raw_chars=2, raw_bytes=2, next_fragment=0, chain='c'*64,
                parser_json='{}', verified_parts=0, verified_bytes=0, verified_chain='d'*64, node_count=0))
        else:
            inputs.metadata.drop_all(connection)
        originals = {table.name: list(connection.execute(select(table))) if future else [] for table in inputs.metadata.sorted_tables}
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=96'))
        history = list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
        control = rm.state(connection)
        flags = list(connection.execute(select(rm.routes)))
        inbox = list(connection.execute(select(rm.changes)))
        core = {table.name: list(connection.execute(select(table))) for table in jobs.metadata.sorted_tables}
    def forbid(*_a, **_k):
        pytest.fail('Migration invoked a native input producer')
    monkeypatch.setattr(inputs, 'capture_source_report', forbid)
    monkeypatch.setattr(inputs, 'advance', forbid)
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
        assert inputs.ready(connection)
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<96 ORDER BY version'))) == history
        for table in inputs.metadata.sorted_tables:
            assert list(connection.execute(select(table))) == originals[table.name]
        for table in jobs.metadata.sorted_tables:
            assert list(connection.execute(select(table))) == core[table.name]
        assert rm.state(connection) == control
        assert list(connection.execute(select(rm.routes))) == flags
        assert list(connection.execute(select(rm.changes))) == inbox
    assert not any(re.search(r'\b(?:from|join|update|into) (?:objects|sources|waves|tasks|events|transfer_queue_items)\b', statement)
        or statement.startswith(('insert into console_export_', 'update console_export_',
            'update console_read_control ', 'insert into console_read_changes ')) for statement in statements)
    assert not set(inputs.metadata.tables) & set(rm.ENTITY_TABLES)
    assert not set(inputs.metadata.tables) & set(cleanup.TABLES)
    assert cleanup.TABLE_CONTRACT == cleanup.V42_TABLE_CONTRACT
    if backend == 'sqlite':
        engine.dispose()
