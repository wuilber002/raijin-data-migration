from datetime import timedelta

import pytest
from sqlalchemy import event, select

from app import main, real_worker
from app.forecast_cache import ForecastCache
from test_restored_transfer_priority import session
from test_replan_dispatch_contention import seed


def test_cache_is_bounded_and_does_not_extend_age():
    memo = ForecastCache(limit=1)
    memo.remember(1, {'started': 10, 'data': [1]})
    memo.previous(1, 20)['data'].clear()
    assert memo.previous(1, 29)['data'] == [1]
    assert memo.previous(1, 30) is None
    memo.remember(2, {'started': 25})
    assert memo.previous(1, 26) is None
    memo.remember(2, {'started': 15})
    assert memo.previous(2, 28)['started'] == 25


def test_incremental_history_reuses_only_stable_waves(session):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL snapshot required')
    source, run = seed(session, 'dynamic', 'incremental')
    closed = session.scalar(select(main.Wave).where(main.Wave.pipeline_run_id == run))
    closed.status = 'TRANSFERRED'
    active = main.Wave(source_id=source, pipeline_run_id=run, name='active', max_bytes=10,
                       restore_days=4, restore_tier='BULK', status='TRANSFER_DRAINING')
    session.add(active)
    session.commit()
    cache = session.info['forecast_cache'] = ForecastCache()
    statements = []
    def track(*args):
        statements.append(args[2])
    event.listen(session.bind, 'before_cursor_execute', track)
    def read(part_size=64):
        statements.clear()
        return main._read_replan_evidence(session, run, source, part_size, 100)

    cold = read()
    initial = len(statements)
    warm = read()
    print('Forecast statements cold/warm:', initial, len(statements))
    assert len(statements) < initial
    assert warm['reused_profiles'] and warm['reused_waves'] == 1
    assert warm['started'] == cold['started']
    assert warm['captured_at'] == cold['captured_at']
    for key in ('histories', 'profiles', 'source_end', 'restore_times', 'lane_profile'):
        assert warm[key] == cold[key]
    session.add(main.ObjectRecord(source_id=source, wave_id=active.id, object_key='new',
                                  size_bytes=5, state='TRANSFERRED', transferred_at=main.utcnow(),
                                  transfer_elapsed_seconds=1))
    session.commit()
    assert read()['histories'][active.id][2] == 5
    closed.status = 'RESTORING'
    session.commit()
    changed = read()
    assert not changed['reused_profiles'] and not changed['reused_waves']
    assert changed['profiles']['up_to_1_mib']['samples'] == 1
    assert not read(128)['reused_profiles']
    cache.reuse_seconds = 0
    assert not read()['reused_profiles']


def test_metrics_separate_snapshot_time_from_age():
    sample = real_worker._replan_sample([dict(captured_at=main.utcnow(), started=0,
        read_started=12, publication_started=13, reused_profiles=True, reused_waves=3)], 14)
    assert sample['history_age_ms'] == 14000 and sample['snapshot_ms'] == 1000
    assert sample['reused_profiles'] and sample['reused_waves'] == 3


def test_folded_postgres_intervals_keep_open_and_legacy_rows(session):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('PostgreSQL aggregate path')
    source, run = seed(session, 'dynamic', 'folded')
    wave = session.scalar(select(main.Wave).where(main.Wave.pipeline_run_id == run))
    start = main.utcnow()
    assert main.observed_transfer_lane_window(session, wave) == (None, None)
    obj = main.ObjectRecord(source_id=source, wave_id=wave.id, object_key='legacy',
                            size_bytes=0, state='TRANSFERRED', transfer_elapsed_seconds=3)
    session.add(obj)
    session.flush()
    item = main.TransferQueueItem(source_id=source, wave_id=wave.id, object_id=obj.id,
                                  size_bytes=0, state='TRANSFERRED')
    session.add(item)
    session.flush()
    for offset, end in [(0, 5), (4, 4), (7, None)]:
        session.add(main.TransferLaneSegment(source_id=source, wave_id=wave.id, queue_item_id=item.id,
            started_at=start+timedelta(seconds=offset),
            completed_at=start+timedelta(seconds=end) if end else None))
    session.commit()
    assert main.observed_transfer_lane_window(session, wave) == (start, start+timedelta(seconds=10))
    wave.transfer_observed_completed_at = start + timedelta(seconds=6)
    assert main.observed_transfer_lane_window(session, wave) == (start, start+timedelta(seconds=7))
