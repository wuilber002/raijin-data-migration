"""Revision98 is empty metadata + exact known guard hardening, no filesystem."""
import pytest
from sqlalchemy import create_engine, event, select, text

from app import (main, console_export_lifecycle as lifecycle, console_export_inputs as inputs,
    console_export_resources as resources, console_export_runtime as runtime,
    console_export_store as files, console_export_jobs as jobs, console_read_models as rm,
    console_generation_cleanup as cleanup)
from app.production_migrations import migrate, PRODUCTION_SCHEMA_VERSION
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.mark.parametrize('backend', ['sqlite', 'postgresql'])
@pytest.mark.parametrize('guard', ['legacy', 'hardened', 'disabled', 'custom'])
def test_schema98_preserves_future_rows_and_only_hardens_known_enabled_guard(backend, guard, request, monkeypatch):
    engine = create_engine('sqlite+pysqlite:///:memory:') if backend == 'sqlite' else request.getfixturevalue('pricing_postgres')
    assert migrate(engine, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    name = inputs.frames.name+'_delete_guard'
    with engine.begin() as connection:
        if guard in {'legacy', 'custom'}:
            body = inputs._delete_guard_body(connection, hardened=False)
            if guard == 'custom':
                body = body.replace('RETIRING', 'retiring')  # Literal case is semantic, not formatting.
            if backend == 'postgresql':
                connection.execute(text(f'CREATE OR REPLACE FUNCTION {name}() RETURNS trigger LANGUAGE plpgsql AS $fn${body}$fn$'))
            else:
                connection.execute(text(f'DROP TRIGGER {name}'))
                connection.execute(text(body))
        elif guard == 'disabled':
            if backend == 'postgresql':
                connection.execute(text(f'ALTER TABLE {inputs.frames.name} DISABLE TRIGGER {name}'))
            else:
                connection.execute(text(f'DROP TRIGGER {name}'))
        before_guard = inputs._delete_guard(connection)
        connection.execute(lifecycle.pins.insert().values(pin_id='a'*32, token='b'*32, protocol=999,
            tenant_id='future', owner_id=7, job_id='c'*32, state='FUTURE', expires_at=jobs.now(), next_at=jobs.now()))
        connection.execute(lifecycle.retirements.insert().values(job_id='c'*32, protocol=999, binding='d'*64,
            storage_identity='e'*32, stage='FUTURE', transaction_id='future-transaction', updated_at=jobs.now()))
        original = {table.name: list(connection.execute(select(table))) for table in lifecycle.metadata.sorted_tables}
        counters = {table.name: list(connection.execute(select(table))) for table in resources.metadata.sorted_tables}
        root, flags, inbox = rm.state(connection), list(connection.execute(select(rm.routes))), list(connection.execute(select(rm.changes)))
        connection.execute(text('DELETE FROM raijin_schema_revisions WHERE version>=98'))
        history = list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions ORDER BY version')))
    def forbidden(*_a, **_k):
        pytest.fail('Schema98 invoked runtime, erasure or filesystem')
    for name_method in ('retire', 'reap_pin', 'plan_download', 'request_retirement'):
        monkeypatch.setattr(lifecycle, name_method, forbidden)
    monkeypatch.setattr(runtime, 'configured', forbidden)
    for method in ('initialize', 'bind_identity', 'cleanup_part', 'remove_empty_job', 'reader', 'verify_identity'):
        monkeypatch.setattr(files.Store, method, forbidden)
    statements = []
    def observe(_c, _cur, sql, *_args):
        statements.append(' '.join(sql.lower().split()))
    event.listen(engine, 'before_cursor_execute', observe)
    try:
        assert migrate(engine, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
        assert migrate(engine, main.Base.metadata) == PRODUCTION_SCHEMA_VERSION
    finally:
        event.remove(engine, 'before_cursor_execute', observe)
    with engine.connect() as connection:
        assert inputs.retirement_ready(connection) == (guard in {'legacy', 'hardened'})
        if guard in {'disabled', 'custom', 'hardened'}:
            assert inputs._delete_guard(connection) == before_guard
        assert rm.state(connection) == root
        assert list(connection.execute(select(rm.routes))) == flags
        assert list(connection.execute(select(rm.changes))) == inbox
        assert list(connection.execute(text('SELECT version,description,checksum FROM raijin_schema_revisions WHERE version<98 ORDER BY version'))) == history
        for table in lifecycle.metadata.sorted_tables:
            assert list(connection.execute(select(table))) == original[table.name]
        for table in resources.metadata.sorted_tables:
            assert list(connection.execute(select(table))) == counters[table.name]
    assert not any(sql.startswith(('insert into console_export_', 'update console_export_', 'delete from console_export_',
        'update console_read_control ', 'insert into console_read_changes ')) for sql in statements)
    assert not set(lifecycle.metadata.tables) & set(rm.ENTITY_TABLES)
    assert not set(lifecycle.metadata.tables) & set(cleanup.TABLES)
    assert cleanup.TABLE_CONTRACT == cleanup.V42_TABLE_CONTRACT
    if backend == 'sqlite':
        engine.dispose()
