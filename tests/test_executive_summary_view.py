"""Real automatic summary HTTP reads: no promotion, inventory SQL or cloud."""
from datetime import timedelta
from unittest.mock import patch

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import event, select
from sqlalchemy.orm import sessionmaker

from app import main, maintenance, console_read_models as producer
from app import executive_export_policy as policy, executive_summary_automation as automation
from app.web_auth import load_web_auth_settings
from test_maintenance_http import client_for, http_runtime
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_read_models import settle


@pytest.fixture(params=['sqlite', 'postgresql'])
def summary_service(request, monkeypatch):
    if request.param == 'sqlite':
        engine, _ = request.getfixturevalue('http_runtime')
    else:
        engine = request.getfixturevalue('pricing_postgres')
        main.Base.metadata.create_all(engine)
        factory = sessionmaker(bind=engine, expire_on_commit=False)
        monkeypatch.setattr(main, 'SessionLocal', factory)
        monkeypatch.setattr(main, 'web_auth_settings', load_web_auth_settings({
            'RAIJIN_WEB_AUTH_MODE': 'local', 'RAIJIN_WEB_BIND_HOST': '127.0.0.1',
            'RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED': 'false'}))
        with factory.begin() as session:
            session.add(main.RuntimeSettings(id=1))
            user = main.ConsoleUser(username='viewer', role='VIEWER',
                password_hash='unused', must_change_password=False)
            session.add(user); session.flush()
            session.add(main.ConsoleSession(user_id=user.id, token_hash=main.hash_opaque_token('VIEWER'),
                csrf_hash=main.hash_opaque_token('csrf'),
                idle_expires_at=main.utcnow()+timedelta(hours=1),
                expires_at=main.utcnow()+timedelta(hours=1)))
    with engine.begin() as c:
        producer.install(c); policy.install(c); maintenance.locked_control(c)
    with main.SessionLocal.begin() as session:
        project = main.MigrationProject(id=7, name='Automatic executive view')
        source = main.Source(id=17, name='summary-source', migration_project=project,
            s3_bucket='test', aws_region='sa-east-1', destination_bucket='dest',
            status='DISCOVERED', discovery_completed_at=main.utcnow())
        session.add(source)
        session.flush()
        session.add_all([
            main.ObjectRecord(source_id=17, object_key='copied', size_bytes=100,
                storage_class='STANDARD', state='TRANSFERRED', transferred_at=main.utcnow()),
            main.ObjectRecord(source_id=17, object_key='pending', size_bytes=300,
                storage_class='GLACIER', state='DISCOVERED')])
    # The fix must not ask for/promote a reader or validate the whole inventory.
    monkeypatch.setattr(producer, 'promote_executive', lambda *_a, **_k: pytest.fail('Inventory validation'))
    yield engine, client_for('VIEWER')


def read_without_inventory(engine, client, *, headers=None):
    statements = []
    def capture(_c, _cursor, sql, *_args):
        statements.append(sql.lower())
    event.listen(engine, 'before_cursor_execute', capture)
    try:
        with patch.object(producer, 'route_enabled', side_effect=AssertionError('Manual gate consulted in HTTP')):
            response = client.get('/api/migration-projects/7/executive-summary', headers=headers or {})
    finally:
        event.remove(engine, 'before_cursor_execute', capture)
    assert not any('from objects' in sql or 'join objects' in sql or 'from transfer_queue_items' in sql
                   or 'for update' in sql for sql in statements), statements
    # Authentication may refresh its idle-session timestamp on slow test hosts;
    # this is not projection preparation. No other console write is admitted.
    assert not any(sql.lstrip().startswith(('insert into console_', 'update console_', 'delete from console_'))
                   and not sql.lstrip().startswith('update console_sessions ')
                   for sql in statements), statements
    return response


def prepare(engine):
    assert automation.prepare(engine)
    settle(engine)


def test_copy_estimate_is_persisted_and_tracks_confirmed_delivery(summary_service):
    from app import executive_copy_estimate as estimate
    engine, client = summary_service
    prepare(engine)
    assert read_without_inventory(engine, client).json()["copy_estimate"]["total_seconds"] is None
    now = main.utcnow()
    with main.SessionLocal.begin() as session:
        session.add_all([main.RuntimeLaneMeasurement(observed_at=now - timedelta(seconds=20*i),
                         aggregate_mbps=800, active_workers=1) for i in range(1, 21)])
    estimate.advance(engine, now=now)
    point = read_without_inventory(engine, client).json()["copy_estimate"]
    assert (point["remaining_seconds"], point["total_seconds"]) == (2, 3)
    assert point["preliminary"]
    assert point["covered_sources"] == point["total_sources"] == 1
    assert point["sources"] == {"17": dict(remaining_seconds=2, total_seconds=3, preliminary=True)}
    with main.SessionLocal.begin() as session:
        obj = session.scalar(select(main.ObjectRecord).where(main.ObjectRecord.object_key == "pending"))
        obj.state = "PRESENT_IN_DESTINATION"
    settle(engine)
    estimate.advance(engine, now=now + timedelta(seconds=31))
    point = read_without_inventory(engine, client).json()["copy_estimate"]
    assert (point["remaining_seconds"], point["total_seconds"]) == (0, 3)
    assert point["sources"]["17"]["remaining_seconds"] == 0
    with main.SessionLocal.begin() as session:
        session.get(main.Source, 17).status = "DISCOVERING"
    invalidated = read_without_inventory(engine, client).json()["copy_estimate"]
    assert not invalidated["covered_sources"] and invalidated["total_seconds"] is None
    assert invalidated["sources"] == {}


def test_first_preparation_and_reopens_only_read_same_persisted_version(summary_service):
    engine, client = summary_service
    assert TestClient(main.app).get('/api/migration-projects/7/executive-summary').status_code == 401
    with engine.connect() as c:
        initial = producer.state(c)
    for _ in range(3):
        response = read_without_inventory(engine, client)
        assert response.status_code == 202, response.text
        assert response.json()['state'] == 'PREPARING'
        assert 'segundo plano' in response.json()['message']
        assert 'no-store' in response.headers['cache-control']
        assert response.headers['retry-after'] == '10'
    with engine.connect() as c:
        assert producer.state(c) == initial
        assert c.execute(select(producer.bootstrap)).first() is None
    prepare(engine)
    first = read_without_inventory(engine, client)
    assert first.status_code == 200, first.text
    payload = first.json()
    assert payload['total_files'] == 2 and payload['total_size_bytes'] == 400
    assert payload['total_oci_files'] == 1 and payload['total_copied_percentage'] == 25
    assert payload['source_progress_counts'] == dict(not_started=0, in_progress=1, completed=0, unavailable=0)
    assert payload['sources'][0]['delivery_progress'] == dict(state='in_progress', percentage=25)
    for _ in range(3):
        repeated = read_without_inventory(engine, client)
        assert repeated.json() == payload
        unchanged = read_without_inventory(engine, client, headers={'if-none-match': first.headers['etag']})
        assert unchanged.status_code == 304 and not unchanged.content
    with engine.connect() as c:
        assert c.execute(select(producer.routes)).first() is None
        saved = producer.state(c)
    assert not automation.prepare(engine)
    with engine.connect() as c:
        assert producer.state(c) == saved


def test_incremental_publication_changes_version_not_a_read_time_aggregation(summary_service):
    engine, client = summary_service
    prepare(engine)
    before = read_without_inventory(engine, client)
    with main.SessionLocal.begin() as session:
        obj = session.scalar(select(main.ObjectRecord).where(main.ObjectRecord.object_key == 'pending'))
        obj.state = 'TRANSFERRED'; obj.transferred_at = main.utcnow()
    # Before the existing consolidator runs, the previous point is still served.
    assert read_without_inventory(engine, client).json()['total_oci_size_bytes'] == 100
    settle(engine)
    updated = read_without_inventory(engine, client, headers={'if-none-match': before.headers['etag']})
    assert updated.status_code == 200 and updated.headers['etag'] != before.headers['etag']
    assert updated.json()['total_oci_size_bytes'] == 400
    assert updated.json()['source_progress_counts']['completed'] == 1
    assert updated.json()['read_model']['version'] > before.json()['read_model']['version']


def test_confirmed_empty_source_is_complete_but_unknown_inventory_is_not(summary_service):
    engine, client = summary_service
    with main.SessionLocal.begin() as session:
        session.add_all([
            main.Source(id=18, name='empty-source', migration_project_id=7,
                s3_bucket='empty', aws_region='sa-east-1', destination_bucket='empty',
                status='DISCOVERED', discovery_completed_at=main.utcnow(), discovery_inventory_objects=0),
            main.Source(id=19, name='unknown-source', migration_project_id=7,
                s3_bucket='unknown', aws_region='sa-east-1', destination_bucket='unknown'),
            main.Source(id=20, name='not-started', migration_project_id=7,
                s3_bucket='not-started', aws_region='sa-east-1', destination_bucket='not-started',
                status='DISCOVERED', discovery_completed_at=main.utcnow()),
        ])
        session.flush()
        session.add(main.ObjectRecord(source_id=20, object_key='zero', size_bytes=0,
            storage_class='STANDARD', state='DISCOVERED'))
    prepare(engine)
    response = read_without_inventory(engine, client)
    assert response.status_code == 200, response.text
    payload = response.json()
    assert payload['source_count'] == 4
    assert payload['source_progress_counts'] == dict(not_started=1, in_progress=1, completed=1, unavailable=1)
    progress = {row['source_id']: row['delivery_progress'] for row in payload['sources']}
    assert progress[18] == dict(state='completed_empty', percentage=100)
    assert progress[19] == dict(state='unavailable', percentage=None)
    assert progress[20] == dict(state='not_started', percentage=0)


@pytest.mark.parametrize('size,confirmed_bytes,expected', [(0, 0, 50), (100, 100, 99.99)])
def test_zero_byte_files_still_need_confirmation(size, confirmed_bytes, expected):
    from app.console_executive_partial import source_delivery_progress
    row = dict(summary={'state': 'AVAILABLE'}, aws={'bucket_files': 2, 'bucket_size_bytes': size},
        oci={'bucket_files': 1, 'bucket_size_bytes': confirmed_bytes})
    assert source_delivery_progress(row) == dict(state='in_progress', percentage=expected)
    row['oci']['bucket_files'] = 2
    assert source_delivery_progress(row) == dict(state='completed', percentage=100)


def test_paused_initial_preparation_is_explicit_and_never_auto_resumed_by_get(summary_service):
    engine, client = summary_service
    with engine.begin() as c:
        policy.configure(c, minimum_age_minutes=120, automatic_summaries=False, actor=1)
    response = read_without_inventory(engine, client)
    assert response.status_code == 202 and response.json()['state'] == 'PAUSED'
    assert not automation.prepare(engine)


def test_scope_expansion_waits_explicitly_and_uses_a_bounded_point_read(summary_service, monkeypatch):
    engine, client = summary_service
    seen = []
    read = producer.published_payload
    def capture(*args, **kwargs):
        seen.append(kwargs)
        return read(*args, **kwargs)
    monkeypatch.setattr(producer, 'published_payload', capture)
    monkeypatch.setattr(producer.scopes, 'covers_reader', lambda *_a: False)
    response = read_without_inventory(engine, client)
    assert response.status_code == 202
    assert response.json()['read_model']['reason_codes'] == ['SCOPE_NOT_COVERED']
    assert seen == [{'max_bytes': 16 * 1024**2, 'isolate_sources': True}]


def test_stale_summary_preserves_values_and_missing_or_invalid_never_falls_back(summary_service):
    engine, client = summary_service
    prepare(engine)
    original = read_without_inventory(engine, client).json()
    producer.suspend(engine)
    stale = read_without_inventory(engine, client)
    assert stale.status_code == 200
    assert stale.json()['total_size_bytes'] == original['total_size_bytes']
    assert stale.json()['read_model']['availability'] == 'STALE'
    with engine.begin() as c:
        where = (producer.snapshots.c.scope_type == 'executive') & (producer.snapshots.c.scope_id == 7)
        c.execute(producer.snapshots.update().where(where).values(contract_version=999))
    invalid = read_without_inventory(engine, client)
    assert invalid.status_code == 503 and 'incompatível' in invalid.json()['detail']
    with engine.begin() as c:
        c.execute(producer.snapshots.delete().where(where))
    missing = read_without_inventory(engine, client)
    assert missing.status_code == 202 and missing.json()['state'] == 'PAUSED'
    assert client.get('/api/migration-projects/999/executive-summary').status_code == 404
