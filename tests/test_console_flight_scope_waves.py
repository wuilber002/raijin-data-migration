from datetime import datetime, timezone
import json

import pytest
from sqlalchemy import create_engine

from app import console_flight_dto_inputs as inputs
from app import console_flight_scope_waves as scope
from app import console_read_facts as facts
from app import console_read_models as rm
from app import console_source_raw_epochs as raw


CURRENT = {'tenant_id': 'tenant-a', 'generation': 'a' * 32, 'version': 1}


def source(project):
    return inputs.encode('sources', {'name': 'source',
                                     'migration_project_id': project})


def project(name):
    return inputs.encode('migration_projects', {'name': name})


def wave(source_id, run_id, created, mode='DYNAMIC'):
    return inputs.encode('waves', {'source_id': source_id, 'name': 'wave',
        'status': 'RESTORE_SCHEDULED', 'created_at': created.isoformat(),
        'pipeline_run_id': run_id, 'planned_restore_at': None,
        'planned_transfer_start_at': None,
        'predicted_restore_first_seconds': None,
        'predicted_transfer_seconds': None, 'restore_observed_at': None,
        'first_restore_available_at': None,
        'last_restore_available_at': None,
        'transfer_observed_started_at': None,
        'transfer_observed_completed_at': None,
        'restore_submission_deadline_at': None, 'restore_tier': 'BULK',
        'planner_mode': mode})


def test_membership_flush_skips_copy_packets_but_processes_deletions(monkeypatch):
    from app import console_flight_run_waves as runs
    calls = []
    for module in (scope, runs):
        monkeypatch.setattr(module, 'preflight',
            lambda conn, m=module: calls.append(('check', m)) or True)
        monkeypatch.setattr(module, 'sync',
            lambda conn, state, changes, m=module: calls.append(('sync', m)))
    rm._sync_flight_membership(None, CURRENT, {('objects', 1): {}, ('tasks', 2): None,
                                               ('transfer_queue_items', 3): {}})
    assert not calls
    rm._sync_flight_membership(None, CURRENT, {('sources', 4): None})
    assert calls == [('check', scope), ('sync', scope)]
    calls.clear()
    rm._sync_flight_membership(None, CURRENT, {('waves', 5): None})
    assert calls == [('check', runs), ('sync', runs), ('check', scope), ('sync', scope)]


def setup():
    engine = create_engine('sqlite+pysqlite:///:memory:')
    with engine.begin() as connection:
        scope.metadata.create_all(connection)
        facts.checkpoint.create(connection)
        rm.changes.create(connection)
        rm.ledger.create(connection)
        connection.execute(rm.ledger.insert(), [dict(
            tenant_id='tenant-a', entity_type=kind, entity_id=identity,
            payload_json=json.dumps(payload, sort_keys=True))
            for kind, identity, payload in (
                ('sources', 10, source(7)),
                ('sources', 20, source(8)),
                ('migration_projects', 7, project('project-seven')),
                ('migration_projects', 8, project('project-eight')),
            )])
        scope.request(connection, CURRENT)
        now = datetime(2026, 12, 19, tzinfo=timezone.utc)
        scope.sync(connection, CURRENT, {
            ('sources', 10): source(7), ('sources', 20): source(8),
            ('waves', 1): wave(10, 100, now),
            ('waves', 2): wave(10, None, now.replace(day=18), 'IMPORT_PIPELINE'),
            ('waves', 3): wave(20, 200, now.replace(day=17)),
            ('waves', 4): wave(10, 100, now.replace(day=16), 'MANUAL'),
        })
        connection.execute(facts.checkpoint.insert(), [dict(
            tenant_id='tenant-a', entity_type=kind, cursor_id=4, done=True)
            for kind in ('sources', 'waves')])
        assert scope.advance(connection, CURRENT) == 1
    return engine


def test_exact_global_source_run_and_project_membership():
    engine = setup()
    with engine.connect() as connection:
        assert scope.page(connection, CURRENT)['wave_ids'] == [1, 2, 3]
        assert scope.page(connection, CURRENT, source_id=10)['wave_ids'] == [1, 2]
        assert scope.page(connection, CURRENT, run_id=100)['wave_ids'] == [1]
        assert scope.page(connection, CURRENT, project_id=7)['wave_ids'] == [1, 2]


def test_global_page_skips_inactive_before_applying_saved_limit():
    engine = setup()
    with engine.begin() as connection:
        connection.exec_driver_sql('CREATE TABLE runtime_settings (id INTEGER, queue_timeline_wave_limit INTEGER)')
        connection.exec_driver_sql('INSERT INTO runtime_settings VALUES (1, 1)')
        connection.execute(scope.waves.update().where(scope.waves.c.wave_id == 1).values(status='PAUSED'))
        assert scope.page(connection, CURRENT) == {'wave_ids': [2], 'truncated': True}
        assert scope.page(connection, CURRENT, source_id=10)['wave_ids'] == [1, 2]


def test_limit_reports_truncation_without_expanding_scope():
    engine = setup()
    with engine.connect() as connection:
        assert scope.page(connection, CURRENT, limit=2) == {
            'wave_ids': [1, 2], 'truncated': True}


def test_invalid_packet_blocks_completion():
    engine = create_engine('sqlite+pysqlite:///:memory:')
    with engine.begin() as connection:
        scope.metadata.create_all(connection)
        facts.checkpoint.create(connection)
        rm.changes.create(connection)
        scope.request(connection, CURRENT)
        scope.sync(connection, CURRENT, {('waves', 1): {}})
        connection.execute(facts.checkpoint.insert(), [dict(
            tenant_id='tenant-a', entity_type=kind, cursor_id=1, done=True)
            for kind in ('sources', 'waves')])
        with pytest.raises(raw.Unavailable, match='INPUT_INCOMPATIBLE'):
            scope.advance(connection, CURRENT)


def test_partial_storage_fails_closed():
    engine = create_engine('sqlite+pysqlite:///:memory:')
    with engine.begin() as connection:
        scope.waves.create(connection)
        with pytest.raises(raw.Unavailable, match='STORAGE_INCOMPATIBLE'):
            scope.preflight(connection)
