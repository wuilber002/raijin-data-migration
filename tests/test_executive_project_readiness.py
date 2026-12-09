"""Small project publication must not depend on another project's inventory.

Real Root/apply/frozen inventory/HTTP/CSV, on SQLite and PostgreSQL. No cloud.
"""
import json
from datetime import timedelta
from uuid import uuid4

import pytest
from sqlalchemy import select, text, update

from app import main, console_read_models as rm, executive_exports as exports
from app import console_executive_readiness as ready, console_read_scope as scope
from app import executive_summary_automation as automation
from test_executive_summary_view import summary_service, read_without_inventory
from test_maintenance_http import http_runtime
from test_cost_pricing_reads_postgres import pricing_postgres


@pytest.fixture
def mixed(summary_service):
    engine, client = summary_service
    with main.SessionLocal.begin() as s:
        s.execute(update(main.ObjectRecord).where(main.ObjectRecord.source_id == 17).values(id=main.ObjectRecord.id+100000))
        project = main.MigrationProject(id=1, name='Large project')
        source = main.Source(id=1, name='Large source', migration_project=project, s3_bucket='large',
            aws_region='sa-east-1', destination_bucket='dest', status='DISCOVERED',
            discovery_completed_at=main.utcnow(), discovery_objects_inserted=20000)
        s.add(source); s.flush()
        s.execute(main.ObjectRecord.__table__.insert(), [dict(id=i, source_id=1, object_key=f'large-{i:07}',
            size_bytes=10, storage_class='STANDARD', state='DISCOVERED') for i in range(1, 20001)])
    with engine.begin() as c:
        exports.install(c)
    yield engine, client


def run_until_ready(engine, client, *, maximum=100):
    for turn in range(maximum):
        result = rm.consume(engine, batch_size=40)
        assert result['processed'] + result.get('inventory_processed', 0) <= 40
        response = read_without_inventory(engine, client)
        if (response.status_code == 200 and response.json()['read_model']['availability'] == 'AVAILABLE'
                and next(row for row in response.json()['sources'] if row['source_id']==17)['summary']['state']=='AVAILABLE'):
            return response.json(), turn
    with engine.connect() as c:
        pytest.fail(str(rm.status_report(c)))


def test_small_project_and_real_csv_ready_before_large_global_bootstrap(mixed):
    engine, client = mixed
    assert automation.prepare(engine)
    point, turns = run_until_ready(engine, client)
    assert turns < 100
    assert (point['total_files'], point['total_size_bytes'], point['total_oci_size_bytes']) == (2, 400, 100)
    with engine.connect() as c:
        current = rm.state(c)
        assert not current['baseline_complete'] and current['state'] == 'BUILDING'
        assert rm.read_snapshot(c, 'source', 17)['payload'] is None, 'Other readers retain their global gate'
        large = rm.published_payload(c, 'executive', 1, isolate_sources=True)
        assert large['coverage']['preparing_sources']==1 and large['total_files'] is None
        assert c.execute(select(rm.routes)).first() is None
        proof = ready.diagnostics(c, current)
        assert next(s for s in proof['sources'] if s['source_id'] == 17)['enumerated']
    path = '/api/migration-projects/7/executive-exports'
    job = client.post(path, json={'request_key': uuid4().hex}).json()
    assert job['state'] == 'QUEUED'
    assert exports.advance(engine)
    status = client.get(f"/api/executive-exports/{job['id']}").json()
    assert status['state'] == 'READY', status
    body = client.get(status['download_url'])
    assert body.status_code == 200 and len(body.content.splitlines()) == 2
    assert b'AWS_BUCKET_TOTAL_FILES' in body.content
    for _ in range(3):
        assert read_without_inventory(engine, client).json() == point
    # A former pilot retains old data as STALE while expanding. Once the new
    # local proof is complete, that fallback must not keep this project stale.
    with engine.begin() as c:
        c.execute(scope.members.insert().values(tenant_id=current['tenant_id'], source_id=17))
    assert read_without_inventory(engine, client).json() == point


def test_partial_source_cannot_be_published_and_resume_preserves_cursor(mixed):
    engine, client = mixed
    with main.SessionLocal.begin() as s:
        s.execute(main.ObjectRecord.__table__.insert(), [dict(id=100100+i, source_id=17, object_key=f'extra-{i:05}',
            size_bytes=1, storage_class='STANDARD', state='DISCOVERED') for i in range(35)])
        s.execute(update(main.Source).where(main.Source.id==17).values(discovery_inventory_objects=37))
    automation.prepare(engine)
    wait_for_initial_turn(engine,17)
    partial = read_without_inventory(engine, client).json()
    assert partial['coverage']['preparing_sources']==1 and partial['total_files'] is None
    progress=partial['sources'][0]['summary']['preparation']
    assert progress['phase']=='ENUMERATING' and progress['last_progress_at']
    assert progress['progress_scope']=='ENUMERATION' and progress['total_objects']==37
    assert 0<progress['processed_percentage']<100 and progress['processed_objects']>0
    assert progress['percentage_lower_bound'] is False
    assert progress['checkpoint_id'] and 'key' not in progress
    with engine.connect() as c:
        before = c.execute(select(scope.cursors).where(scope.cursors.c.entity_type == ready.KIND,
            scope.cursors.c.owner_id == 17)).mappings().one()
        assert not before['done'] and before['cursor_id']
    rm.suspend(engine)
    paused = rm.consume(engine, batch_size=8)
    assert paused['state'] == 'SUSPENDED'
    with engine.connect() as c:
        assert dict(c.execute(select(scope.cursors).where(scope.cursors.c.entity_type == ready.KIND,
            scope.cursors.c.owner_id == 17)).mappings().one()) == dict(before)
    rm.suspend(engine, resume=True)
    point, _ = run_until_ready(engine, client)
    assert point['total_files'] == 37 and point['total_size_bytes'] == 435


def wait_for_initial_turn(engine,source_id):
    # Equal rotation no longer starts with the smallest size hint. Wait for
    # this source's bounded turn instead of assuming it is always first.
    for _ in range(8):
        result=rm.consume(engine,batch_size=8)
        assert result['processed']+result.get('inventory_processed',0)<=8
        with engine.connect() as c:
            cursor=c.execute(select(scope.cursors).where(scope.cursors.c.entity_type==ready.KIND,
                scope.cursors.c.owner_id==source_id)).mappings().first()
            if cursor and cursor['cursor_id'] and not cursor['done']:
                return
    pytest.fail('Source did not receive its fair initial turn')


def test_native_pending_and_rediscovery_never_waived_as_global_bootstrap(mixed):
    engine, client = mixed
    automation.prepare(engine)
    original, _ = run_until_ready(engine, client)
    cutoff = rm.now()
    with main.SessionLocal.begin() as s:
        s.execute(update(main.ObjectRecord).where(main.ObjectRecord.object_key == 'pending').values(
            state='TRANSFERRED', transferred_at=main.utcnow()))
    # SQLite capture's CURRENT_TIMESTAMP has second precision. Give this
    # deliberately post-cut test event an exact timestamp on both adapters.
    with engine.begin() as c:
        c.execute(rm.changes.update().where(rm.changes.c.source_id == 17,
            rm.changes.c.entity_type.in_(['objects', *rm.transfer_evidence.KINDS])).values(
                queued_at=cutoff+timedelta(seconds=1)))
    response = read_without_inventory(engine, client)
    assert response.json()['read_model']['availability'] == 'STALE'
    with engine.connect() as c:
        at_request = rm.published_payload(c, 'executive', 7, require_current_at=cutoff, isolate_sources=True)
        assert at_request['read_model']['availability'] == 'AVAILABLE'
        assert at_request['total_oci_size_bytes'] == 100, 'Post-cut changes belong to a later point'
    with engine.connect() as c, pytest.raises(rm.ProjectionUnavailable, match='NOT_CURRENT'):
        rm.published_payload(c, 'executive', 7, require_current_at=cutoff+timedelta(seconds=2), isolate_sources=True)
    point, _ = run_until_ready(engine, client)
    assert point['total_oci_size_bytes'] == 400
    with main.SessionLocal.begin() as s:
        source = s.get(main.Source, 17)
        source.status = 'DISCOVERING'
        source.discovery_generation += 1
        source.discovery_requested_at = main.utcnow()
    rediscovery = read_without_inventory(engine, client).json()
    assert rediscovery['coverage']['preparing_sources']==1 and rediscovery['total_files'] is None
    with main.SessionLocal.begin() as s:
        source = s.get(main.Source, 17)
        source.status = 'DISCOVERED'
        source.discovery_completed_at = main.utcnow()
    point, _ = run_until_ready(engine, client)
    assert point['sources'][0]['inventory_generation'] != original['sources'][0]['inventory_generation']
    assert point['total_files'] == 2


def test_new_members_and_generation_mismatch_cannot_use_older_project_proof(mixed):
    engine, client = mixed
    automation.prepare(engine)
    run_until_ready(engine, client)
    with main.SessionLocal.begin() as s:
        s.add(main.Source(id=18, name='new-member', migration_project_id=7, s3_bucket='new',
            aws_region='sa-east-1', destination_bucket='dest', status='DISCOVERED', discovery_completed_at=main.utcnow()))
    added = read_without_inventory(engine, client).json()
    assert added['coverage']['preparing_sources']==1 and added['available_totals']['total_files']==2
    for _ in range(100):
        point, _ = run_until_ready(engine, client)
        if point['coverage']['state']=='COMPLETE':break
    assert point['coverage']['state']=='COMPLETE'
    assert point['source_count'] == 2 and point['total_files'] == 2
    with engine.begin() as c:
        row = c.execute(select(scope.cursors).where(scope.cursors.c.entity_type == ready.KIND,
            scope.cursors.c.owner_id == 17)).mappings().one()
        data = json.loads(row['cursor_key']); data['generation'] = 'wrong'
        c.execute(scope.cursors.update().where(scope.cursors.c.entity_type == ready.KIND,
            scope.cursors.c.owner_id == 17).values(cursor_key=json.dumps(data)))
    invalid = read_without_inventory(engine, client).json()
    assert next(row for row in invalid['sources'] if row['source_id']==17)['summary']['state']=='PREPARING'


def test_priority_cursor_and_contributions_rollback_together(mixed, monkeypatch):
    engine, client = mixed
    automation.prepare(engine)
    def crash(*_a, **_k):
        raise RuntimeError('test crash after checkpoint, before publication')
    with monkeypatch.context() as patch:
        patch.setattr(rm, '_publish_projects', crash)
        with pytest.raises(RuntimeError, match='test crash'):
            rm.consume(engine, batch_size=40)
    with engine.connect() as c:
        assert c.execute(select(scope.cursors).where(scope.cursors.c.entity_type == ready.KIND)).first() is None
    point, _ = run_until_ready(engine, client)
    assert point['total_files'] == 2 and point['total_size_bytes'] == 400


def test_wrong_discovery_size_hint_cannot_starve_other_projects(mixed):
    engine, client = mixed
    with main.SessionLocal.begin() as s:
        s.get(main.Source, 1).discovery_objects_inserted = 0
    automation.prepare(engine)
    point, _ = run_until_ready(engine, client)
    assert point['total_files'] == 2
    with engine.connect() as c:
        assert not rm.state(c)['baseline_complete']


@pytest.mark.parametrize('summary_service', ['postgresql'], indirect=True)
def test_busy_source_does_not_abort_root_or_erase_priority_checkpoint(mixed, summary_service):
    engine, client = mixed
    with main.SessionLocal.begin() as s:
        s.execute(main.ObjectRecord.__table__.insert(), [dict(id=100100+i, source_id=17,
            object_key=f'extra-{i:05}', size_bytes=1, storage_class='STANDARD', state='DISCOVERED')
            for i in range(35)])
    automation.prepare(engine)
    wait_for_initial_turn(engine,17)
    with engine.connect() as c:
        current = rm.state(c)
        before = [dict(r) for r in c.execute(select(scope.cursors).where(
            scope.cursors.c.entity_type == ready.KIND, scope.cursors.c.owner_id == 17)).mappings()]
        assert len(before)==1 and before[0]['cursor_id'] and not before[0]['done']
    with engine.connect() as writer:
        transaction = writer.begin()
        writer.execute(text('SELECT id FROM sources WHERE id=17 FOR UPDATE'))
        try:
            for _ in range(4):
                result = rm.consume(engine, batch_size=40)
                assert result['processed'] + result.get('inventory_processed', 0) <= 40
            with engine.connect() as c:
                assert rm.state(c)['version'] > current['version']
                after = [dict(r) for r in c.execute(select(scope.cursors).where(
                    scope.cursors.c.entity_type == ready.KIND, scope.cursors.c.owner_id == 17)).mappings()]
                assert after == before
                assert c.scalar(select(rm.ledger.c.entity_id).where(rm.ledger.c.entity_type=='objects').limit(1))
            pending = read_without_inventory(engine, client).json()
            assert next(row for row in pending['sources'] if row['source_id']==17)['summary']['state']=='PREPARING'
        finally:
            transaction.rollback()
    point, _ = run_until_ready(engine, client)
    assert point['total_files'] == 37 and point['total_size_bytes'] == 435
