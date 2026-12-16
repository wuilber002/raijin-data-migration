from datetime import datetime, timedelta, timezone

from sqlalchemy import create_engine, select
from app import aws_permission_jobs as queue
from app.aws_permission_worker import classify_checks
import pytest


def test_deduplication_lease_recovery_and_stale_owner():
    engine = create_engine('sqlite://')
    now = datetime(2026, 12, 16, tzinfo=timezone.utc)
    with engine.begin() as db:
        queue.install(db)
        args = dict(project_id=1, source_id=2, permission='s3:ListBucket', prefix='', context_fingerprint='a' * 64)
        job, reused = queue.enqueue(db, now=now, **args)
        same, reused_again = queue.enqueue(db, now=now, **args)
        assert not reused and reused_again and same['id'] == job['id']
        assert queue.claim(db, job['id'], 'owner1', now=now, lease_seconds=10)
        assert not queue.claim(db, job['id'], 'owner2', now=now, lease_seconds=10)
        assert not queue.renew(db, job['id'], 'wrong-owner', now=now)
        assert queue.renew(db, job['id'], 'owner1', now=now, lease_seconds=10)
        later = now + timedelta(seconds=11)
        assert queue.claim(db, job['id'], 'owner2', now=later, lease_seconds=10)
        assert not queue.finish(db, job['id'], 'owner1', {'status': 'PASSED'}, now=later)
        assert queue.finish(db, job['id'], 'owner2', {'status': 'PASSED'}, now=later)
        assert db.execute(select(queue.jobs.c.version)).scalar_one() == 4
        new, reused = queue.enqueue(db, now=later, **args)
        assert not reused and new['id'] != job['id']


def test_context_and_prefix_have_independent_reservations():
    engine = create_engine('sqlite://')
    with engine.begin() as db:
        queue.install(db)
        assert queue.preflight(db, mandatory=True)
        args = dict(project_id=1, source_id=2, permission='s3:ListBucket', prefix='', context_fingerprint='a' * 64)
        first, _ = queue.enqueue(db, **args)
        different, _ = queue.enqueue(db, **{**args, 'context_fingerprint': 'b' * 64})
        other_prefix, _ = queue.enqueue(db, **{**args, 'prefix': 'data/'})
        assert len({first['id'], different['id'], other_prefix['id']}) == 3
        with pytest.raises(ValueError):
            queue.enqueue(db, **{**args, 'permission': 's3:PutObject'})


def test_timeout_is_not_reported_as_denied_permission():
    checks = [dict(status='FAILED', evidence=dict(exception='ConnectTimeoutError')),
              dict(status='FAILED', evidence=dict(exception='ClientError', aws_code='AccessDenied'))]
    classify_checks(checks)
    assert checks[0]['status'] == 'UNKNOWN'
    assert checks[0]['evidence']['classification'] == 'NETWORK_UNAVAILABLE'
    assert checks[1]['status'] == 'FAILED'


def test_batch_reuses_active_probe_without_merging_scopes():
    engine = create_engine('sqlite://')
    with engine.begin() as db:
        queue.install(db)
        common = dict(source_id=2, permission='s3:ListBucket', prefix='', context_fingerprint='a' * 64)
        first, _ = queue.enqueue(db, project_id=1, **common)
        batch_id, ids = queue.create_batch(db, project_id=1, specs=[common,
            {**common, 'scope': 'CONNECTION', 'prefix': None}])
        assert ids[0] == first['id'] and ids[1] != first['id']
        assert db.execute(select(queue.batch_items.c.job_id).where(
            queue.batch_items.c.batch_id == batch_id).order_by(queue.batch_items.c.position)).scalars().all() == ids


def test_postgres_concurrent_duplicate_admission_and_lease():
    import os
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    from sqlalchemy.engine import make_url
    raw = os.getenv('RAIJIN_TEST_POSTGRES_URL')
    if not raw:
        pytest.skip('Requires isolated PostgreSQL')
    url = make_url(raw)
    assert url.host in ('127.0.0.1', 'localhost') and url.database == 'maintenance_test'
    engine = create_engine(url)
    with engine.begin() as db:
        queue.install(db)
    gate = Barrier(2)
    def submit():
        with engine.begin() as db:
            gate.wait(timeout=10)
            return queue.enqueue(db, project_id=876, source_id=2, permission='s3:ListBucket',
                                 prefix='', context_fingerprint='e' * 64)
    with ThreadPoolExecutor(max_workers=2) as pool:
        first, second = list(pool.map(lambda _: submit(), range(2)))
    assert first[0]['id'] == second[0]['id']
    assert sorted([first[1], second[1]]) == [False, True]
    with engine.begin() as db:
        assert queue.claim(db, first[0]['id'], 'test-owner')
        assert not queue.claim(db, first[0]['id'], 'other-owner')
    engine.dispose()


def test_postgres_latest_results_filter_each_source_context(monkeypatch):
    import os
    import test_maintenance_http
    from types import SimpleNamespace
    from sqlalchemy.engine import make_url
    from sqlalchemy.orm import Session
    from app import main
    raw = os.getenv('RAIJIN_TEST_POSTGRES_URL')
    if not raw:
        pytest.skip('Requires isolated PostgreSQL')
    url = make_url(raw)
    assert url.host in ('127.0.0.1', 'localhost') and url.database == 'maintenance_test'
    engine = create_engine(url)
    with engine.begin() as db:
        queue.install(db)
        for source_id, fingerprint in ((2, 'a' * 64), (3, 'b' * 64)):
            queue.enqueue(db, project_id=877, source_id=source_id, permission='s3:ListBucket',
                          prefix='', context_fingerprint=fingerprint)
    monkeypatch.setattr(main, 'migration_project_or_404', lambda *_: SimpleNamespace(id=877))
    monkeypatch.setattr(main, 'aws_permission_probe_fingerprint', lambda source: source.fingerprint)
    with Session(engine) as session:
        monkeypatch.setattr(session, 'scalars', lambda *_: iter([
            SimpleNamespace(id=2, fingerprint='a' * 64), SimpleNamespace(id=3, fingerprint='c' * 64)]))
        result = main.list_aws_permission_probes(877, session)
    assert [item['source_id'] for item in result['items']] == [2]
    engine.dispose()
