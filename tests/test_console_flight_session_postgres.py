"""Exercise real session renewal and capture against a fixed published DTO."""
from datetime import timedelta

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import select, text, update
from sqlalchemy.orm import sessionmaker

from app import main
from app import console_flight_private_reader as reader
from app import console_read_models as rm
from app.web_auth import load_web_auth_settings
from test_console_flight_private_publications import (
    CANDIDATE, CURRENT, comparisons, insert_matches, patch_owner, private_public,
    publications, raw,
)
from test_cost_pricing_reads_postgres import pricing_postgres


def test_renewal_is_captured_without_blocking_a_published_read(pricing_postgres, monkeypatch):
    engine = pricing_postgres
    factory = sessionmaker(bind=engine)
    monkeypatch.setattr(main, 'SessionLocal', factory)
    monkeypatch.setattr(main, 'web_auth_settings', load_web_auth_settings({
        'RAIJIN_WEB_AUTH_MODE': 'local', 'RAIJIN_WEB_BIND_HOST': '127.0.0.1',
        'RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED': 'false'}))
    monkeypatch.setattr(main, 'source_or_404', lambda *_: type('Source', (), {'name': 'source-a'}))
    monkeypatch.setattr(main.console_read_admission, 'try_admit',
                        lambda *_: pytest.fail('Unexpected fallback'))
    patch_owner(monkeypatch)
    monkeypatch.setattr(private_public, '_load_owner', lambda *a, **kw: dict(CANDIDATE))
    main.Base.metadata.create_all(engine)
    now = rm.now()
    token = 'timeline-viewer'
    with factory.begin() as session:
        user = main.ConsoleUser(username=token, role='VIEWER', password_hash='unused',
                                must_change_password=False)
        session.add(user)
        session.flush()
        session.add(main.ConsoleSession(user_id=user.id, token_hash=main.hash_opaque_token(token),
            csrf_hash=main.hash_opaque_token('csrf'), last_seen_at=now - timedelta(minutes=2),
            idle_expires_at=now + timedelta(hours=1), expires_at=now + timedelta(hours=1)))
    with engine.begin() as connection:
        rm.metadata.create_all(connection)
        rm.scopes.metadata.create_all(connection)
        raw.metadata.create_all(connection)
        comparisons.install(connection)
        publications.install(connection)
        connection.execute(rm.control.insert().values(**CURRENT, id=1,
            capture_tenant_id=CURRENT['tenant_id'], capture_enabled=False,
            baseline_complete=True, state='SHADOW', updated_at=now, consecutive_failures=0))
        rm.install_capture(connection, entities=['console_sessions'])
        connection.exec_driver_sql('ALTER TABLE console_sessions ENABLE TRIGGER console_capture')
        connection.execute(rm.control.update().values(capture_enabled=True))
        insert_matches(connection)
        publications.promote(connection, CURRENT, source_id=7)
        reader.configure(connection, CURRENT, source_id=7, promote=True)

    path = '/api/flight-board?source_id=7&managed_read=true&published_only=true'
    client = TestClient(main.app)
    assert client.get(path).status_code == 401
    client.cookies.set(main.CONSOLE_SESSION_COOKIE, token)
    response = client.get(path)
    assert response.status_code == 200, response.text
    assert response.headers['X-Raijin-Read-Version'] == str(CURRENT['version'])
    with engine.begin() as connection:
        assert connection.scalar(select(main.ConsoleSession.last_seen_at)) >= now
        assert connection.scalars(select(rm.changes.c.entity_type)).all() == ['console_sessions']
        connection.execute(text("""
            INSERT INTO console_read_changes
                (tenant_id, entity_type, entity_id, bootstrap, queued_at, changed_at)
            SELECT :tenant, 'console_sessions', n, false, now(), now()
            FROM generate_series(100, 10099) AS n
        """), {'tenant': CURRENT['tenant_id']})
        connection.exec_driver_sql('ANALYZE console_read_changes')
    assert client.get(path).status_code == 200
    with engine.begin() as connection:
        connection.execute(rm.changes.insert().values(
            tenant_id=CURRENT['tenant_id'], entity_type='transfer_queue_items',
            entity_id=1, bootstrap=False, queued_at=now, changed_at=now))
    blocked = client.get(path)
    assert blocked.status_code == 503
    assert blocked.headers['X-Raijin-Error-Code'] == 'FLIGHT_PRIVATE_PUBLICATION_ROOT_PENDING'
    with engine.begin() as connection:
        connection.execute(update(main.ConsoleSession).values(revoked_at=rm.now()))
    assert client.get(path).status_code == 401
