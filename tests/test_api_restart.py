"""Restart the same web container while an independent worker owns a write lock."""
import pytest
from sqlalchemy import event, text
from sqlalchemy.orm import sessionmaker

from app import main, api_restart, production_migrations as migrations
from test_cost_pricing_reads_postgres import pricing_postgres


def test_managed_restart_avoids_worker_tables_and_rechecks_auth(pricing_postgres, tmp_path, monkeypatch):
    engine = pricing_postgres
    monkeypatch.setenv('RAIJIN_MANAGED_WEB', '1')
    assert api_restart.container_receipt(engine).parent.as_posix() == '/app'
    receipt = tmp_path / 'receipt'
    monkeypatch.setattr(api_restart, 'container_receipt', lambda _: receipt)
    monkeypatch.setattr(main, 'engine', engine)
    monkeypatch.setattr(main, 'SessionLocal', sessionmaker(bind=engine))
    monkeypatch.setattr(main.cloud_backend, 'readiness', lambda **kw: None)
    calls = []
    monkeypatch.setattr(main, 'ensure_console_auth_bootstrap', lambda: calls.append('auth'))
    monkeypatch.setattr(main, 'migrate_legacy_mfa_authenticators', lambda: calls.append('mfa'))
    monkeypatch.setattr(main, 'start_console_change_listener', lambda: calls.append('listen'))
    monkeypatch.setattr(main.platform_uptime, 'begin', lambda *_: calls.append('uptime'))
    main.Base.metadata.create_all(engine)
    main.create_schema()
    assert receipt.is_file()
    assert calls == ['auth', 'mfa', 'uptime', 'listen']
    calls.clear()
    sql = []
    def track(_conn, _cursor, statement, *_):
        sql.append(statement.lower())
    with engine.begin() as worker:
        worker.execute(text('LOCK TABLE objects, transfer_queue_items IN ROW EXCLUSIVE MODE'))
        event.listen(engine, 'before_cursor_execute', track)
        try:
            monkeypatch.setattr(main, 'prepare_application_schema', lambda: pytest.fail('Replayed DDL'))
            main.create_schema()
        finally:
            event.remove(engine, 'before_cursor_execute', track)
    assert calls == ['auth', 'mfa', 'uptime', 'listen']
    assert not any('objects' in query or 'transfer_queue_items' in query for query in sql)
    assert all(query.strip().startswith(('select', 'set ')) for query in sql)
    calls.clear()
    receipt.write_text('different database')
    with pytest.raises(migrations.ProductionMigrationError):
        main.create_schema()
    assert not calls


def test_unmanaged_api_never_uses_a_receipt(monkeypatch):
    monkeypatch.delenv('RAIJIN_MANAGED_WEB', raising=False)
    assert api_restart.container_receipt(None) is None
