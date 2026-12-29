"""Bounded forecast/statistics regressions; isolated databases, no providers."""
import json
from datetime import timedelta

import pytest
from sqlalchemy import event, insert, select, text

from app import main as m, real_worker as worker
from app import source_wave_statistics as stats, console_read_models as rm
from app.forecast_cache import ForecastCache
from test_restored_transfer_priority import session, queued
from test_replan_dispatch_contention import seed
from test_console_read_models_integration import fixture
from test_console_read_models import settle


@pytest.mark.parametrize('state', ['PAUSED', 'COMPLETED', 'FAILED', 'SUPERSEDED'])
def test_no_historical_read_for_entirely_quiet_wave_set(session, monkeypatch, state):
    source, run = seed(session, 'dynamic', 'quiet-'+state)
    wave = session.scalar(select(m.Wave).where(m.Wave.pipeline_run_id == run))
    wave.status = state
    for number in range(40):
        session.add(m.Wave(source_id=source, pipeline_run_id=run, name=f'quiet-{number}',
            max_bytes=1, restore_days=3, restore_tier='BULK', status=state))
    settings = m.runtime_settings(session)
    session.commit()
    monkeypatch.setattr(m, '_read_replan_evidence', lambda *_a, **_k: pytest.fail('quiet history read'))
    monkeypatch.setattr(worker, '_controller_source', lambda *_a: pytest.fail('quiet source selected'))
    assert worker.replan_controller_sources(session) == 0
    assert m.replan_dynamic_pipeline(session, settings, _source_id=source) == 0
    assert wave.status == state


def test_resuming_wave_reenables_history_without_unpausing(session, monkeypatch):
    source, run = seed(session, 'dynamic', 'resumed')
    wave = session.scalar(select(m.Wave).where(m.Wave.pipeline_run_id == run))
    wave.status = 'PAUSED'
    settings = m.runtime_settings(session)
    session.commit()
    calls = []
    class ObservedRead(Exception):
        pass
    def read(*_args, **_kwargs):
        calls.append(True)
        raise ObservedRead()
    monkeypatch.setattr(m, '_read_replan_evidence', read)
    assert m.replan_dynamic_pipeline(session, settings, _source_id=source) == 0
    wave.status = 'RESTORING'
    session.commit()
    with pytest.raises(ObservedRead):
        m.replan_dynamic_pipeline(session, settings, _source_id=source)
    assert calls == [True] and wave.status == 'RESTORING'


def test_failure_backoff_is_bounded_and_invalidated_by_metadata():
    cache = ForecastCache(limit=1)
    cache.defer_read('one', ('PAUSED',), 100)
    assert not cache.read_allowed('one', ('PAUSED',), 129)
    assert cache.read_allowed('one', ('RESTORING',), 101)
    for now in range(200, 1200, 100):
        cache.defer_read('one', 'same', now)
    assert not cache.read_allowed('one', 'same', 1399)
    assert cache.read_allowed('one', 'same', 1400)
    cache.defer_read('two', 'same', 1401)
    assert cache.read_allowed('one', 'same', 1402)
    cache.read_succeeded('two')
    assert cache.read_allowed('two', 'same', 1402)


def test_history_query_timeout_is_local_and_does_not_hold_source_lock(session, monkeypatch):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('Local PostgreSQL timeout proof')
    source, run = seed(session, 'dynamic', 'history-budget')
    cache = session.info['forecast_cache'] = ForecastCache()
    calls = []
    def slow(reader, *_args):
        calls.append(True)
        assert reader.scalar(text('SHOW transaction_read_only')) == 'on'
        assert reader.scalar(text('SHOW statement_timeout')) == '20ms'
        reader.execute(text('SELECT pg_sleep(0.1)'))
    monkeypatch.setattr(m, 'REPLAN_READ_STATEMENT_MS', 20)
    monkeypatch.setattr(m, 'transfer_history_profiles', slow)
    with pytest.raises(m.DynamicReplanReadBudgetExceeded):
        m._read_replan_evidence(session, run, source, 64, 0)
    with pytest.raises(m.DynamicReplanReadDeferred):
        m._read_replan_evidence(session, run, source, 64, 0)
    assert calls == [True]
    with session.bind.connect() as connection:
        assert connection.scalar(text('SHOW statement_timeout')) == '0'
        connection.execute(text('SELECT id FROM sources WHERE id=:id FOR UPDATE NOWAIT'), {'id': source})
    wave = session.scalar(select(m.Wave).where(m.Wave.pipeline_run_id == run))
    wave.status = 'RESTORED'
    session.commit()
    with pytest.raises(m.DynamicReplanReadBudgetExceeded):
        m._read_replan_evidence(session, run, source, 64, 0)
    assert len(calls) == 2 and len(cache.deferrals) == 1


def test_expired_read_budget_keeps_publication_age(session, monkeypatch):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('Local PostgreSQL reader admission')
    source, run = seed(session, 'dynamic', 'whole-read-budget')
    monkeypatch.setattr(m, 'REPLAN_READ_BUDGET_SECONDS', 0)
    monkeypatch.setattr(m, 'transfer_history_profiles', lambda *_a: pytest.fail('expired read'))
    with pytest.raises(m.DynamicReplanReadBudgetExceeded):
        m._read_replan_evidence(session, run, source, 64, 0)
    assert m.REPLAN_EVIDENCE_MAX_AGE_SECONDS == 30
    assert m.REPLAN_PUBLICATION_BUDGET_SECONDS == 5


def prepared(session, wave, *, dirty=False):
    now = m.utcnow()
    tenant = 'statistics-test'
    session.execute(rm.control.insert().values(id=1, tenant_id=tenant, capture_tenant_id=tenant,
        capture_enabled=True, baseline_complete=True, state='SHADOW', generation='a'*32,
        version=1, updated_at=now-timedelta(seconds=10), consecutive_failures=0))
    for kind in ('objects', 'waves', 'transfer_queue_items'):
        session.execute(rm.bootstrap.insert().values(tenant_id=tenant, entity_type=kind,
            cursor_id=0, enumerated=True))
        session.execute(rm.facts.checkpoint.insert().values(tenant_id=tenant, entity_type=kind,
            cursor_id=0, done=True))
    session.execute(rm.facts.facts.insert().values(tenant_id=tenant, entity_type='waves', entity_id=wave.id,
        source_id=wave.source_id, wave_id=wave.id, state=wave.status, attempted=False,
        pending=False, scheduled=False, expiry_accounted=True))
    for dimension, values in [('all:RESTORED:STANDARD', dict(objects=20000000, bytes=2**60, elapsed_seconds=15)),
                              ('queue:READY', dict(objects=123))]:
        session.execute(rm.cells.insert().values(tenant_id=tenant, scope_type='wave',
            scope_id=wave.id, dimension=dimension, metrics_json=json.dumps(values)))
    if dirty:
        session.execute(rm.changes.insert().values(tenant_id=tenant, entity_type='objects', entity_id=1,
            bootstrap=False, queued_at=now, changed_at=now, source_id=wave.source_id))
    session.commit()
    return now


@pytest.mark.parametrize('dirty', [False, True])
def test_large_wave_uses_covered_cells_without_raw_inventory(session, dirty):
    source, wave, _, _ = queued(session, 'large-derived')
    now = prepared(session, wave, dirty=dirty)
    statements = []
    def capture(_c, _cursor, sql, *_args):
        statements.append(sql.lower())
    event.listen(session.bind, 'before_cursor_execute', capture)
    try:
        stats.advance(session.bind, now=now)
    finally:
        event.remove(session.bind, 'before_cursor_execute', capture)
    metric = session.scalar(select(stats.points.c.metrics))
    assert metric['objects'] == 20000000 and metric['bytes'] == 2**60
    assert metric['available'] == 123 and metric['work_seconds'] == 15
    assert not any('from objects' in sql or 'from transfer_queue_items' in sql for sql in statements)
    point = m.list_wave_heads(source.id, session, limit=10, page=1)[0]
    assert point['statistics'] == ('STALE' if dirty else 'CURRENT')
    assert rm.facts.timestamp(point['observed_at']) == now-timedelta(seconds=10)
    assert session.scalar(select(rm.control.c.state)) == 'SHADOW'
    assert not list(session.scalars(select(rm.routes.c.enabled)))


def test_unprepared_large_wave_preserves_point_without_full_aggregate(session):
    source, wave, _, _ = queued(session, 'bounded-fallback')
    now = m.utcnow()
    stats.advance(session.bind, now=now)
    session.execute(insert(m.ObjectRecord), [dict(source_id=source.id, wave_id=wave.id,
        object_key=f'limited-{i}', size_bytes=1, state='RESTORED', storage_class='STANDARD')
        for i in range(stats.SMALL_WAVE_LIMIT+1)])
    session.commit()
    statements = []
    def capture(_c, _cursor, sql, *_args):
        statements.append(sql.lower())
    event.listen(session.bind, 'before_cursor_execute', capture)
    try:
        stats.advance(session.bind, now=now+timedelta(seconds=31))
    finally:
        event.remove(session.bind, 'before_cursor_execute', capture)
    point = m.list_wave_heads(source.id, session, limit=10, page=1)[0]
    assert point['statistics'] == 'STALE' and point['objects'] == 1
    assert rm.facts.timestamp(point['observed_at']) == now
    raw = [sql for sql in statements if 'from objects' in sql]
    assert len(raw) == 1 and 'limit' in raw[0] and 'order by objects.id' in raw[0]
    assert 'sum(' not in raw[0] and 'count(' not in raw[0]


@pytest.mark.parametrize('broken', ['owner', 'coverage', 'stale', 'disabled'])
def test_projection_guard_before_reuse(session, broken):
    _, wave, _, _ = queued(session, 'projection-guard-'+broken)
    prepared(session, wave)
    if broken == 'owner':
        session.execute(rm.facts.facts.update().values(source_id=wave.source_id+1))
    elif broken == 'coverage':
        session.execute(rm.facts.checkpoint.update().values(done=False))
    elif broken == 'stale':
        session.execute(rm.control.update().values(updated_at=m.utcnow()-timedelta(hours=1)))
    else:
        session.execute(rm.control.update().values(capture_enabled=False))
    session.commit()
    with session.bind.connect() as connection:
        values = stats.measure(connection, wave)
    assert values['objects'] == 1 and values['bytes'] == 1


@pytest.mark.parametrize('dimension,packet', [
    ('all:RESTORED:STANDARD', '{"objects": 1.5, "bytes": 0}'),
    ('queue:READY', '{"objects": 123, "owner_mismatches": 1}')])
def test_corrupt_covered_counter_cannot_be_published(session, dimension, packet):
    _, wave, _, _ = queued(session, 'bad-derived')
    prepared(session, wave)
    session.execute(rm.cells.update().where(rm.cells.c.dimension == dimension).values(metrics_json=packet))
    session.commit()
    with session.bind.connect() as connection:
        with pytest.raises(stats.StatisticsPending):
            stats.measure(connection, wave)


def test_real_applied_statistics_match_complete_reference(fixture, monkeypatch):
    engine, factory, _, source = fixture
    now = m.utcnow()
    with factory() as current:
        wave = m.Wave(source_id=source, name='derived-statistics', status='TRANSFER_DRAINING',
            max_bytes=100, restore_days=3, restore_tier='BULK')
        current.add(wave)
        current.flush()
        for index, (state, hours) in enumerate((('RESTORED', 8), ('VERIFIED', 1), ('FAILED', 10))):
            current.add(m.ObjectRecord(source_id=source, wave_id=wave.id, object_key=f'derived-{index}',
                state=state, size_bytes=10, storage_class='GLACIER', is_current_revision=index != 2,
                restore_requested_at=now-timedelta(days=1), restored_at=now,
                restore_expires_at=now+timedelta(hours=hours), transfer_elapsed_seconds=index+1))
        current.add(m.ObjectRecord(source_id=source, wave_id=wave.id, object_key='standard-no-restore',
            state='RESTORED', size_bytes=1, storage_class='STANDARD', restored_at=now+timedelta(days=2)))
        current.commit()
    settle(engine)
    with engine.connect() as connection:
        actual = stats._projected(connection, wave)
        assert actual is not None
        actual.pop('_sampled_at')
        actual.pop('_stale')
        monkeypatch.setattr(stats, '_projected', lambda *_: None)
        reference = stats.measure(connection, wave)
    assert actual == reference
    assert actual['objects'] == 4 and actual['transferred_objects'] == 1
    assert rm.facts.timestamp(actual['completed_at']) == now
    assert rm.facts.timestamp(actual['expires_at']) == now+timedelta(hours=8)
    assert actual['work_seconds'] == 6
