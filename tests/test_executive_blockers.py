"""Preparation explains real blockers without original inventory SQL or writes."""
import pytest
from sqlalchemy import select, update
from sqlalchemy.exc import OperationalError

from app import main, console_read_models as rm, executive_export_policy as policy
from app import executive_exports as exports
from test_executive_summary_view import summary_service, read_without_inventory, prepare
from test_maintenance_http import http_runtime
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_read_models import settle


def failed_sources(count=1):
    with main.SessionLocal.begin() as s:
        s.add_all([main.Source(id=100+i, name=f'failed-source-{i}', migration_project_id=7,
            s3_bucket='test', aws_region='sa-east-1', destination_bucket='dest',
            status='DISCOVERY_FAILED', discovery_error='SECRET PROVIDER BODY',
            discovery_requested_at=main.utcnow()) for i in range(count)])


def test_failed_discovery_does_not_block_healthy_source_publication(summary_service):
    engine, client = summary_service
    failed_sources()
    response = read_without_inventory(engine, client)
    assert response.status_code == 202
    data = response.json()
    assert data['state'] == 'PREPARING' and data['read_model']['availability'] == 'PREPARING'
    assert 'DISCOVERY_FAILED' in data['read_model']['reason_codes']
    assert data['preparation']['blocked_count'] == data['preparation']['failed_discoveries'] == 1
    assert data['preparation']['blocked_sources'][0]['source_id'] == 100
    assert 'total_files' not in data and 'SECRET' not in response.text
    with engine.begin() as c:
        exports.install(c)
        job = exports.enqueue(c, 7, 1, 'a'*32)
    assert job['state'] == 'QUEUED'
    prepare(engine)
    exports.advance(engine)
    with engine.connect() as c:
        assert c.scalar(select(exports.jobs.c.state).where(exports.jobs.c.id == job['id'])) == 'READY'
    partial = read_without_inventory(engine, client).json()
    assert partial['coverage']['blocked_sources'] == 1
    assert partial['available_totals']['total_files'] == 2
    with main.SessionLocal.begin() as s:
        s.execute(update(main.Source).where(main.Source.id == 100).values(
            status='DISCOVERED', discovery_error=None, discovery_completed_at=main.utcnow()))
    settle(engine)
    point = read_without_inventory(engine, client)
    assert point.status_code == 200 and point.json()['source_count'] == 2
    assert point.json()['total_files'] == 2


def test_worker_failure_is_error_with_discovery_blockers_and_no_secret(summary_service):
    engine, client = summary_service
    failed_sources()
    with engine.begin() as c:
        c.execute(rm.control.update().where(rm.control.c.id == 1).values(
            consecutive_failures=3, last_error_code='OperationalError', last_error_at=main.utcnow()))
    response = read_without_inventory(engine, client)
    data = response.json()
    assert data['state'] == 'ERROR'
    assert {'CONSOLIDATION_ERROR', 'DISCOVERY_FAILED'} <= set(data['read_model']['reason_codes'])
    assert data['preparation']['last_error_code'] == 'OperationalError'
    assert data['preparation']['consecutive_failures'] == 3
    assert 'não comprova avanço' in data['message'] and 'SECRET' not in response.text
    with engine.begin() as c:
        c.execute(rm.control.update().values(consecutive_failures=0))
    assert read_without_inventory(engine, client).json()['state'] == 'PREPARING'


def test_pause_still_shows_source_blockers_and_limits_metadata_sample(summary_service):
    engine, client = summary_service
    failed_sources(25)
    with engine.begin() as c:
        c.execute(policy.settings.update().values(automatic_summaries=False))
    data = read_without_inventory(engine, client).json()
    assert data['state'] == 'PAUSED'
    assert data['preparation']['blocked_count'] == 25 and data['preparation']['more']
    assert len(data['preparation']['blocked_sources']) == 20


@pytest.mark.parametrize('sqlstate,expected', [('55P03','LOCK_NOT_AVAILABLE'),
    ('57014','STATEMENT_CANCELED'), ('40P01','DEADLOCK_DETECTED'),
    ('40001','SERIALIZATION_FAILURE'), ('ZZZZZ','OperationalError')])
def test_database_diagnostic_is_a_safe_code_not_exception_text(sqlstate, expected):
    class Original(Exception):
        pass
    original = Original('SECRET SQL AND PARAMETERS')
    original.sqlstate = sqlstate
    error = OperationalError('SECRET SQL', {'password': 'SECRET'}, original)
    assert rm.safe_error_code(error) == expected
