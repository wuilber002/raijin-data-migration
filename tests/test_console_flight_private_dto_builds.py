from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import create_engine, func, select

from app import console_flight_board_requests as requests
from app import console_flight_idle as idle
from app import console_flight_private_dto_builds as builds
from app import console_flight_backlog_totals as backlog
from app import console_source_raw_epochs as raw


NOW = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)
CURRENT = {'tenant_id': 'tenant-a', 'generation': 'a' * 32, 'version': 7}
LANE = 'b' * 32


def lane():
    forecast = {
        'protocol': 2, 'now': NOW.isoformat(),
        'waves': [[1, 10, 'wave-a'], [2, 20, 'wave-b']],
        'sources': [[10, 125_000_000.0, NOW.isoformat(), 'CONFIGURED_LIMIT'],
                    [20, 62_500_000.0, NOW.isoformat(), 'ACTIVE_SNAPSHOT']],
        'bounds': [[1, NOW.isoformat(), (NOW + timedelta(seconds=1)).isoformat(), 1, 10]],
        'current': None, 'last_order': [0, True, NOW.isoformat(), True,
                                       NOW.isoformat(), 1],
        'objects': 1, 'runs': 1, 'sealed': True,
    }
    return {'tenant_id': 'tenant-a', 'generation': LANE, 'protocol': 2,
        'root_generation': 'a' * 32, 'source_version': 7, 'sampled_at': NOW,
        'state': 'DONE', 'phase': 'DONE',
        'cohort': [
            {'id': 1, 'source_id': 10, 'terminal': None, 'expected': 1,
             'first': None, 'name': 'wave-a', 'queue_expected': 1},
            {'id': 2, 'source_id': 20, 'terminal': None, 'expected': 0,
             'first': None, 'name': 'wave-b', 'queue_expected': 0},
        ],
        'cursor': {'wave': 2, 'after': 0, 'seen': 0, 'raw': 2, 'merged': 1,
            'order': None, 'union': {'protocol': 1, 'last_key': None,
                'current': None, 'segments': 2, 'sealed': True},
            'queue_order': None, 'queue_seen': 1, 'queue_ready': 1,
            'forecast': forecast},
        'frontiers': {'transfer_lane_segments': 2,
                      'transfer_queue_items': 1, 'objects': 1}}


def observed_page(after):
    if after:
        return {'items': [], 'next': None}
    return {'items': [{
        'source_id': 10, 'start_at': NOW,
        'end_at': NOW + timedelta(seconds=1), 'wave_ids': [1],
        'bytes_transferred': 10, 'object_count': 1,
        'nearest_expiry_at': None, 'segment_count': 1,
    }], 'next': None}


def forecast_page(after):
    if after:
        return {'items': [], 'next': None}
    return {'items': [{
        'kind': 'TRANSFER', 'start_at': NOW,
        'end_at': NOW + timedelta(seconds=1), 'planned': True,
        'time_basis': 'READY_BACKLOG_PROJECTION', 'expected_seconds': 1,
        'elapsed_seconds': 0, 'bytes_transferred': 10, 'object_count': 1,
        'wave_id': 1, 'wave_name': 'wave-a',
        'entry_reason': 'projeção da fila pronta aguardando Raiju',
        'exit_reason': None, 'nearest_expiry_at': None,
    }], 'next': None}


def setup(monkeypatch):
    engine = create_engine('sqlite+pysqlite:///:memory:')
    with engine.begin() as connection:
        builds.metadata.create_all(connection)
        backlog.metadata.create_all(connection)
        connection.execute(backlog.replays.insert().values(
            tenant_id='tenant-a', protocol=backlog.PROTOCOL,
            root_generation='a' * 32, cursor_id=0, done=True))
        connection.execute(backlog.totals.insert(), [dict(
            tenant_id='tenant-a', source_id=source, protocol=backlog.PROTOCOL,
            object_count=0, size_bytes=0, progress_bytes=0,
            remaining_bytes=0) for source in (10, 20)])
        requests.requests.create(connection)
        builds.lanes.jobs.create(connection)
        connection.execute(builds.lanes.jobs.insert().values(
            tenant_id=CURRENT['tenant_id'], generation=LANE, protocol=2,
            root_generation=CURRENT['generation'], source_version=CURRENT['version'],
            sampled_at=NOW, state='DONE', phase='DONE', cohort_json='[]',
            frontiers_json='{}', cursor_json='{}'))
        connection.execute(requests.requests.insert(), [dict(
            tenant_id='tenant-a', source_id=source, wave_id=wave,
            protocol=requests.PROTOCOL, generation='a' * 32,
            execution_id=(str(wave) * 32)[:32], phase='DONE', state='DONE',
            capacity_generation='c' * 32, lane_generation=LANE,
            yield_version=None, cohort_waits=0, basis_json='{}',
            created_at=NOW, updated_at=NOW)
            for wave, source in ((1, 10), (2, 20))])
    monkeypatch.setattr(builds.lanes, '_get', lambda _c, _s, _g: lane())
    monkeypatch.setattr(builds.lanes, '_read_checkpoint', lambda _c, _s, _g: lane())
    monkeypatch.setattr(builds.composition, 'cohort_status',
                        lambda *_a: {'complete': True, 'commit_fenced': True})
    monkeypatch.setattr(builds, '_execution',
                        lambda _c, _s, _g, member: str(member['id']) * 32)
    monkeypatch.setattr(builds.materials, 'wave', lambda _c, _s, source, wave, _e:
        {'protocol': 1, 'wave_id': wave, 'source_id': source,
         'frozen': True})
    monkeypatch.setattr(builds.dto, 'validate_wave',
                        lambda value: dict(value, run_id=None, run=None))
    monkeypatch.setattr(builds.materials, '_payload', lambda *_a: {
        'dynamic_restore_max_slots': 4,
        'continuous_transfer_target_buffer_seconds': 3600,
        'continuous_transfer_max_buffer_seconds': 7200,
        'max_throughput_mbps': 0})
    monkeypatch.setattr(builds.governance, 'snapshot', lambda *_a: {})
    monkeypatch.setattr(builds.lanes, 'page',
                        lambda _c, _s, _g, after, limit: observed_page(after))
    monkeypatch.setattr(builds.forecasts, 'page',
                        lambda _c, _s, _g, after, limit: forecast_page(after))
    zero = dict.fromkeys(idle.CATEGORIES, 0)
    monkeypatch.setattr(builds.idle_builds, 'attached_results', lambda *_a: [
        {'source_id': 10, 'idle_breakdown': zero},
        {'source_id': 20, 'idle_breakdown': zero},
    ])
    return engine


def test_build_is_resumable_and_advances_one_material_unit(monkeypatch):
    engine = setup(monkeypatch)
    with engine.begin() as connection:
        job = builds.begin(connection, CURRENT, LANE)
        assert job['phase'] == 'WAVES'
    phases = []
    for _ in range(10):
        with engine.begin() as connection:
            result = builds.advance(connection, CURRENT, LANE)
            phases.append(result['phase'])
        if result['done']:
            break
    assert result == {'used': 1, 'done': True, 'phase': 'DONE'}
    assert phases == ['WAVES', 'WAVES', 'OBSERVED', 'FORECAST', 'FINALIZE', 'DONE']
    with engine.begin() as connection:
        assert connection.scalar(select(func.count()).select_from(builds.wave_rows)) == 2
        assert connection.scalar(select(func.count()).select_from(builds.page_rows)) == 2
        manifest = builds.manifest(connection, CURRENT, LANE)
    assert manifest['wave_count'] == 2
    assert manifest['observed_page_count'] == 1
    assert manifest['forecast_page_count'] == 1
    assert manifest['backlog_by_source'] == {
        '10': {'object_count': 0, 'size_bytes': 0,
               'progress_bytes': 0, 'remaining_bytes': 0},
        '20': {'object_count': 0, 'size_bytes': 0,
               'progress_bytes': 0, 'remaining_bytes': 0}}
    assert manifest['coverage_verified'] is manifest['reader_approved'] is False


def test_scope_owner_can_admit_the_exact_sealed_lane(monkeypatch):
    engine = setup(monkeypatch)
    from app import console_flight_scope_builds as scopes
    owner = {
        'state': 'BUILDING', 'phase': 'DTO', 'lane_state': 'DONE',
        'lane_generation': LANE, 'source_version': CURRENT['version'],
        'membership': [{'wave_id': 1, 'source_id': 10},
                       {'wave_id': 2, 'source_id': 20}],
    }
    monkeypatch.setattr(scopes, '_get', lambda *_args, **_kwargs: owner)
    with engine.begin() as connection:
        value = builds.begin_scope(connection, CURRENT, LANE, 'c' * 32)
    assert value['phase'] == 'WAVES'
    assert value['wave_count'] == 0
    assert value['lane']['generation'] == LANE


def test_begin_is_idempotent_and_does_not_duplicate_completed_units(monkeypatch):
    engine = setup(monkeypatch)
    with engine.begin() as connection:
        builds.begin(connection, CURRENT, LANE)
        builds.advance(connection, CURRENT, LANE)
    with engine.begin() as connection:
        resumed = builds.begin(connection, CURRENT, LANE)
        assert resumed['wave_count'] == 1
        assert connection.scalar(select(func.count()).select_from(builds.wave_rows)) == 1


def test_finalize_freezes_governance_for_runs_in_saved_wave_materials(monkeypatch):
    engine = setup(monkeypatch)
    run = {'source_id': 10, 'status': 'RUNNING', 'restore_tier': 'BULK',
           'restore_days': 3, 'scheduled_restores': True}
    monkeypatch.setattr(builds.dto, 'validate_wave',
        lambda value: dict(value, run_id=20, run=run))
    observed = {}
    def snapshot(_connection, _current, runs, settings, capacity, totals):
        observed.update(runs=runs, settings=settings, capacity=capacity,
                        totals=totals)
        return {'20': {'capacity': 2, 'occupied': 0,
            'backlog_seconds': 0, 'maximum_buffer_seconds': 7200,
            'active_restore_waves': 0, 'submitted_restore_waves': 0,
            'active_remaining_bytes': 0}}
    monkeypatch.setattr(builds.governance, 'snapshot', snapshot)
    with engine.begin() as connection:
        builds.begin(connection, CURRENT, LANE)
    for _ in range(10):
        with engine.begin() as connection:
            result = builds.advance(connection, CURRENT, LANE)
        if result['done']:
            break
    with engine.connect() as connection:
        manifest = builds.manifest(connection, CURRENT, LANE)
    assert observed['runs'] == {20: run}
    assert sorted(observed['totals']) == [10, 20]
    assert manifest['restore_governance_by_run']['20']['capacity'] == 2


def test_partial_storage_is_preserved_and_rejected():
    engine = create_engine('sqlite+pysqlite:///:memory:')
    with engine.begin() as connection:
        builds.builds.create(connection)
        with pytest.raises(raw.Unavailable, match='STORAGE_INCOMPATIBLE'):
            builds.preflight(connection)


def test_begin_rejects_unfenced_or_incomplete_cohort(monkeypatch):
    engine = setup(monkeypatch)
    monkeypatch.setattr(builds.composition, 'cohort_status',
                        lambda *_a: {'complete': True, 'commit_fenced': False})
    with engine.begin() as connection:
        with pytest.raises(raw.Unavailable, match='COMPOSITION_INCOMPLETE'):
            builds.begin(connection, CURRENT, LANE)


def test_build_rejects_root_version_advance_after_lane_was_sealed(monkeypatch):
    engine = setup(monkeypatch)
    with engine.begin() as connection:
        builds.begin(connection, CURRENT, LANE)
    advanced = dict(CURRENT, version=8)
    with engine.begin() as connection:
        with pytest.raises(raw.Unavailable,
                           match='BOARD_DTO_BUILD_INCOMPATIBLE'):
            builds.advance(connection, advanced, LANE)
        assert connection.scalar(select(func.count()).select_from(
            builds.wave_rows)) == 0


def test_driver_waits_for_peers_and_skips_obsolete_lanes(monkeypatch):
    engine = setup(monkeypatch)
    advanced = dict(CURRENT, version=8)
    with engine.begin() as connection:
        peer = requests.requests.update().where(requests.requests.c.wave_id == 2)
        connection.execute(peer.values(state='WORKING', phase='COMPOSE_REQUIRED'))
        assert not builds.work_pending(connection, CURRENT)
        connection.execute(peer.values(state='DONE', phase='DONE'))
        assert not builds.work_pending(connection, advanced)
        assert builds.advance_next(connection, CURRENT)['used'] == 1
        assert not builds.work_pending(connection, advanced)
        assert builds.work_pending(connection, CURRENT)


def test_shared_driver_enrolls_then_advances_one_unit(monkeypatch):
    engine = setup(monkeypatch)
    with engine.begin() as connection:
        assert builds.work_pending(connection, CURRENT)
        first = builds.advance_next(connection, CURRENT)
    assert first == {'used': 1, 'done': False, 'phase': 'WAVES',
                     'lane_generation': LANE}
    with engine.begin() as connection:
        second = builds.advance_next(connection, CURRENT)
        assert second['used'] == 1
        assert second['lane_generation'] == LANE
        assert connection.scalar(select(func.count()).select_from(
            builds.wave_rows)) == 1


def test_shared_driver_becomes_idle_after_complete_build(monkeypatch):
    engine = setup(monkeypatch)
    with engine.begin() as connection:
        builds.advance_next(connection, CURRENT)
    for _ in range(10):
        with engine.begin() as connection:
            result = builds.advance_next(connection, CURRENT)
        if result['done']:
            break
    with engine.begin() as connection:
        assert not builds.work_pending(connection, CURRENT)
        assert builds.advance_next(connection, CURRENT) == {
            'used': 0, 'done': True, 'phase': 'IDLE'}
