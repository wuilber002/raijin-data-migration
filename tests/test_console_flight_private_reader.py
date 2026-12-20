"""Inactive flight reader rollout is exact, reversible and fail closed."""
from copy import deepcopy

import pytest
from sqlalchemy import event, update

from app import console_flight_private_public as private_public
from app import console_flight_private_publications as publications
from app import console_flight_private_reader as reader
from app import console_flight_lane_builds as lanes
from app import console_read_models as rm
from app import console_source_raw_epochs as raw
from app import console_read_panels as panels
from test_console_flight_private_publications import (
    CANDIDATE, CURRENT, NOW, database, insert_matches, patch_owner,
)


@pytest.mark.parametrize('state,version', [
    ('BUILDING', 11), ('ABORTED', 11), ('DONE', 10)])
def test_sealed_read_requires_current_complete_lane(monkeypatch, state, version):
    monkeypatch.setattr(lanes, '_read_checkpoint',
                        lambda *_: dict(state=state, source_version=version))
    with pytest.raises(rm.ProjectionUnavailable, match='not sealed'):
        lanes.sealed(None, CURRENT, 'a' * 32)


def test_publication_only_refresh_cannot_fall_back_to_legacy(monkeypatch):
    from fastapi import HTTPException
    from app import main
    monkeypatch.setattr(reader, 'read', lambda *a, **kw: None)
    monkeypatch.setattr(main.console_read_admission, 'try_admit',
                        lambda *a: pytest.fail('unexpected legacy query'))
    with pytest.raises(HTTPException) as error:
        main.flight_board(source_id=None, run_id=None, session=object(),
                          managed_read=True, published_only=True)
    assert error.value.status_code == 409
    monkeypatch.setattr(reader, 'read', lambda *a, **kw: CANDIDATE)
    assert main.flight_board(source_id=None, run_id=None, session=object(),
                             managed_read=True, published_only=True) == CANDIDATE


def prepared(monkeypatch):
    engine = database()
    patch_owner(monkeypatch)
    monkeypatch.setattr(private_public, '_load_owner',
                        lambda *_args, **_kwargs: deepcopy(CANDIDATE))
    with engine.begin() as connection:
        insert_matches(connection)
        publications.promote(connection, CURRENT, source_id=7)
    return engine


def test_reader_is_unregistered_off_by_default_and_rollback_is_immediate(
        monkeypatch):
    engine = prepared(monkeypatch)
    assert not set(reader.FAMILIES.values()) & panels.READERS
    with engine.begin() as connection:
        assert not reader.enabled(connection, CURRENT, source_id=7)
        with pytest.raises(rm.ProjectionUnavailable, match='DISABLED'):
            reader.payload(connection, CURRENT, now=NOW, source_id=7)
        proof = reader.configure(connection, CURRENT, source_id=7)
        assert not proof['enabled'] and not proof['promoted']
        enabled = reader.configure(connection, CURRENT, source_id=7,
                                   promote=True)
        assert enabled['enabled'] and enabled['promoted']
        assert reader.payload(connection, CURRENT, now=NOW,
                              source_id=7) == CANDIDATE
        disabled = reader.configure(connection, CURRENT, source_id=7,
                                    demote=True)
        assert not disabled['enabled'] and not disabled['promoted']
        with pytest.raises(rm.ProjectionUnavailable, match='DISABLED'):
            reader.payload(connection, CURRENT, now=NOW, source_id=7)


def test_exact_scope_policy_never_inherits_across_scope_kinds(monkeypatch):
    engine = prepared(monkeypatch)
    with engine.begin() as connection:
        reader.configure(connection, CURRENT, source_id=7, promote=True)
        assert reader.enabled(connection, CURRENT, source_id=7)
        assert not reader.enabled(connection, CURRENT)
        assert not reader.enabled(connection, CURRENT, run_id=7)
        assert not reader.enabled(connection, CURRENT, project_id=7)
        with pytest.raises(ValueError, match='Invalid private'):
            reader.enabled(connection, CURRENT, source_id=7, run_id=8)


def test_proof_change_rolls_back_flag_and_demotion_needs_no_candidate(
        monkeypatch):
    engine = prepared(monkeypatch)
    original = publications.authorized
    calls = 0

    def changed(*args, **kwargs):
        nonlocal calls
        calls += 1
        pointer, owner = original(*args, **kwargs)
        if calls == 2:
            pointer = dict(pointer, material_generation='f' * 32)
        return pointer, owner

    monkeypatch.setattr(publications, 'authorized', changed)
    with pytest.raises(rm.ProjectionUnavailable, match='PROOF_CHANGED'):
        with engine.begin() as connection:
            reader.configure(connection, CURRENT, source_id=7, promote=True)
    with engine.connect() as connection:
        assert not reader.enabled(connection, CURRENT, source_id=7)

    monkeypatch.setattr(publications, 'authorized',
        lambda *_args, **_kwargs: pytest.fail(
            'Rollback must not require the candidate'))
    with engine.begin() as connection:
        # An exact False row is useful even when the interrupted promotion did
        # not commit: later broad policies still cannot override this scope.
        assert not reader.configure(connection, CURRENT, source_id=7,
                                    demote=True)['enabled']


@pytest.mark.parametrize('remove', [False, True])
def test_pointer_changed_after_authorization_cannot_become_new_baseline(
        monkeypatch, remove):
    engine = prepared(monkeypatch)
    original = publications.authorized

    def replace(connection, *args, **kwargs):
        proof = original(connection, *args, **kwargs)
        table = publications.pointers
        connection.execute(table.delete() if remove else
                           table.update().values(match_count=4))
        return proof

    with engine.begin() as connection:
        reader.configure(connection, CURRENT, source_id=7, promote=True)
        monkeypatch.setattr(publications, 'authorized', replace)
        with pytest.raises(raw.Unavailable, match='PUBLICATION_CHANGED'):
            reader.payload(connection, CURRENT, now=NOW, source_id=7)


def test_policy_change_during_read_never_returns_mixed_result(monkeypatch):
    engine = prepared(monkeypatch)
    with engine.begin() as connection:
        reader.configure(connection, CURRENT, source_id=7, promote=True)

    def changed(active, *_args, **_kwargs):
        active.execute(update(rm.routes).where(
            rm.routes.c.route == reader.FAMILIES['SOURCE'],
            rm.routes.c.scope_id == 7).values(enabled=False))
        return deepcopy(CANDIDATE)

    monkeypatch.setattr(publications, 'load', changed)
    with engine.begin() as connection:
        with pytest.raises(rm.ProjectionUnavailable, match='READER_CHANGED'):
            reader.payload(connection, CURRENT, now=NOW, source_id=7)


@pytest.mark.parametrize('change', ['heartbeat', 'scope'])
def test_http_reader_rechecks_health_and_full_scope_before_reporting_success(monkeypatch, change):
    from datetime import timedelta
    from fastapi import HTTPException
    from sqlalchemy.orm import Session

    engine = prepared(monkeypatch)
    with engine.begin() as connection:
        rm.scopes.metadata.create_all(connection)
        connection.execute(update(rm.control).values(capture_enabled=True, updated_at=rm.now()))
        reader.configure(connection, CURRENT, source_id=7, promote=True)
    notes = []
    monkeypatch.setattr(panels, 'note_http_read', notes.append)

    def change_during_load(connection, *args, **kwargs):
        if change == 'heartbeat':
            monkeypatch.setattr(rm, 'now', lambda stamp=rm.now(): stamp + timedelta(seconds=61))
        else:
            connection.execute(rm.scopes.activation.insert().values(
                tenant_id=CURRENT['tenant_id'], kind='SOURCE', identity=7))
        return deepcopy(CANDIDATE)

    monkeypatch.setattr(private_public, '_load_owner', change_during_load)
    with Session(engine) as session, pytest.raises(HTTPException) as error:
        reader.read(session, now=rm.now(), source_id=7)
    assert error.value.status_code == 503
    assert error.value.headers['X-Raijin-Error-Code'] == 'FLIGHT_CAPTURE_INCOMPLETE'
    assert not notes


def test_enabled_payload_is_read_only_and_never_touches_operational_tables(
        monkeypatch):
    engine = prepared(monkeypatch)
    with engine.begin() as connection:
        reader.configure(connection, CURRENT, source_id=7, promote=True)
    statements = []
    event.listen(engine, 'before_cursor_execute',
        lambda _c, _cursor, statement, _params, _context, _many:
        statements.append(' '.join(statement.lower().split())))
    with engine.connect() as connection:
        transaction = connection.begin()
        assert reader.payload(connection, CURRENT, now=NOW,
                              source_id=7) == CANDIDATE
        assert transaction.is_active
        transaction.rollback()
    assert not any(value.startswith(('insert ', 'update ', 'delete '))
                   for value in statements)
    assert not any(f' from {table} ' in value for value in statements
                   for table in ('waves', 'objects', 'transfer_queue_items',
                                 'tasks', 'restore_attempts'))


def test_http_promoted_reader_preserves_contract_and_never_recalculates(monkeypatch):
    import asyncio
    import httpx
    from sqlalchemy.orm import Session
    from sqlalchemy.pool import StaticPool
    from app import main

    engine = database(poolclass=StaticPool, connect_args={'check_same_thread': False})
    patch_owner(monkeypatch)
    monkeypatch.setattr(private_public, '_load_owner', lambda *a, **kw: deepcopy(CANDIDATE))
    monkeypatch.setattr(main, 'source_or_404', lambda *_: type('Source', (), {'name': 'source-a'}))
    monkeypatch.setattr(main.console_read_admission, 'try_admit',
                        lambda *_: pytest.fail('promoted read attempted legacy admission'))
    def sessions():
        with Session(engine) as session:
            yield session
    monkeypatch.setitem(main.app.dependency_overrides, main.get_session, sessions)
    with engine.begin() as connection:
        rm.scopes.metadata.create_all(connection)
        connection.execute(update(rm.control).values(capture_enabled=True, updated_at=rm.now()))
        insert_matches(connection)
        publications.promote(connection, CURRENT, source_id=7)
        reader.configure(connection, CURRENT, source_id=7, promote=True)

    async def scenario():
        async with httpx.AsyncClient(transport=httpx.ASGITransport(app=main.app),
                                     base_url='http://test') as client:
            path = '/api/flight-board?source_id=7&managed_read=true'
            response = await client.get(path)
            assert response.status_code == 200, response.text
            assert response.json()['source_id'] == 7
            assert response.headers['X-Raijin-Read-Version'] == '11'
            assert response.headers['X-Raijin-Read-State'] == 'AVAILABLE'
            guarded = await client.get(path + '&published_only=true')
            assert guarded.status_code == 200 and guarded.json() == response.json()
            with engine.begin() as connection:
                connection.execute(rm.changes.insert().values(
                    tenant_id=CURRENT['tenant_id'], entity_type='console_sessions',
                    entity_id=1, bootstrap=False, queued_at=NOW, changed_at=NOW))
            renewed = await client.get(path)
            assert renewed.status_code == 200 and renewed.json() == response.json()
            with engine.begin() as connection:
                connection.execute(rm.changes.insert().values(
                    tenant_id=CURRENT['tenant_id'], entity_type='transfer_queue_items',
                    entity_id=1, bootstrap=False, queued_at=NOW, changed_at=NOW))
            pending = await client.get(path)
            assert pending.status_code == 503
            assert pending.headers['X-Raijin-Error-Code'] == 'FLIGHT_PRIVATE_PUBLICATION_ROOT_PENDING'
            assert pending.headers['Cache-Control'] == 'no-store'
            with engine.begin() as connection:
                connection.execute(rm.changes.delete())
            with monkeypatch.context() as failures:
                def invalid(*args, **kwargs):
                    raise ValueError('private payload')
                failures.setattr(reader, 'payload', invalid)
                failed = await client.get(path)
                assert failed.status_code == 503
                assert failed.headers['X-Raijin-Error-Code'] == 'FLIGHT_READ_UNAVAILABLE'
                assert 'private payload' not in failed.text + str(failed.headers)
            with engine.begin() as connection:
                connection.execute(publications.pointers.delete())
            response = await client.get(path)
            assert response.status_code == 503
            assert response.headers['X-Raijin-Error-Code'] == 'FLIGHT_PRIVATE_PUBLICATION_UNAVAILABLE'
            assert response.headers['Retry-After'] == '5'
            with engine.begin() as connection:
                reader.configure(connection, CURRENT, source_id=7, demote=True)
            assert (await client.get(path + '&published_only=true')).status_code == 409
    asyncio.run(scenario())
