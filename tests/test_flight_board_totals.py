"""Wave totals reuse the existing bounded aggregate; no target-size guesses."""
from datetime import timedelta
import sys

from sqlalchemy import event
from sqlalchemy.orm import Session

from app import main as m
from test_restored_transfer_priority import session
from test_cost_pricing_reads_postgres import pricing_postgres


def test_wave_pages_newest_first_with_gaps(session):
    sources = [m.Source(name=f'pages-{i}', s3_bucket='board', aws_region='us-east-1',
                        destination_bucket='target') for i in range(2)]
    session.add_all(sources)
    session.flush()
    waves = [m.Wave(source_id=sources[i%2].id, name=f'w{i}', planner_mode='DYNAMIC',
                    status='COMPLETED', max_bytes=1, restore_days=4, restore_tier='BULK')
             for i in range(42)]
    session.add_all(waves)
    session.commit()
    pages = [m.list_wave_heads(sources[0].id, session, page=i, limit=10) for i in (1,2,3)]
    assert list(map(len,pages)) == [10,10,1]
    assert [row['id'] for page in pages for row in page] == [w.id for w in waves[::2]][::-1]
    assert all(row['total_waves']==21 for page in pages for row in page)
    assert m.list_wave_heads(sources[0].id, session, page=4, limit=10) == pages[-1]


def test_queue_limits_recent_active_waves_only(session):
    import pytest
    from pydantic import ValidationError
    source = m.Source(name='timeline', s3_bucket='board', aws_region='us-east-1', destination_bucket='target')
    session.add(source)
    session.flush()
    statuses = ['RESTORING'] * 11 + ['TRANSFER_DRAINING', 'PAUSED', 'COMPLETED', 'FAILED']
    waves = [m.Wave(source_id=source.id, name=f'w{i}', planner_mode='IMPORT_PIPELINE',
                    status=status, max_bytes=1, restore_days=4, restore_tier='BULK',
                    created_at=m.utcnow() - timedelta(hours=24-i)) for i, status in enumerate(statuses)]
    session.add_all(waves)
    session.commit()

    def board(source_id=None):
        return m.flight_board(source_id=source_id, run_id=None, session=session)

    assert {w['wave_id'] for w in board()['waves']} == {w.id for w in waves[2:12]}
    assert board()['truncated']
    for invalid in (0, -1, 501, 2.5, True):
        with pytest.raises(ValidationError):
            m.QueueTimelineSettings(queue_timeline_wave_limit=invalid)
    m.update_queue_timeline(m.QueueTimelineSettings(queue_timeline_wave_limit=1), session)
    assert m.get_settings(session)['queue_timeline_wave_limit'] == 1
    assert [w['wave_id'] for w in board()['waves']] == [waves[11].id]
    assert len(board(source.id)['waves']) == len(waves)
    for wave in waves[:12]:
        wave.status = 'COMPLETED'
    session.commit()
    assert not board()['waves']
    assert not m.flight_board_availability(None, session, True)['available']


def test_board_groups_restore_occupancy_for_runs_without_double_counting(session):
    source = m.Source(name='board-occupancy', s3_bucket='board', aws_region='us-east-1', destination_bucket='target')
    session.add(source); session.flush()
    runs = [m.DynamicPipelineRun(source_id=source.id, status='COMPLETED') for _ in range(3)]
    session.add_all(runs); session.flush()
    waves = [m.Wave(source_id=source.id, pipeline_run_id=run.id, name=f'w{i}', planner_mode='DYNAMIC',
                    status=status, max_bytes=1, restore_days=4, restore_tier='BULK')
             for i, (run, status) in enumerate(((runs[0], 'RESTORING'), (runs[0], 'RESTORE_SCHEDULED'),
                                                 (runs[1], 'RESTORE_REQUESTED'), (runs[2], 'RESTORING')))]
    session.add_all(waves); session.flush()
    session.add_all([m.Task(wave_id=waves[1].id, kind='SUBMIT_BATCH_RESTORE', state=state)
                     for state in ('READY', 'RUNNING', 'SUCCEEDED')])
    session.commit()
    run_ids = [runs[0].id, runs[1].id]
    sql = []
    def observe(_conn, _cursor, statement, _params, _ctx, _many): sql.append(statement)
    event.listen(session.bind, 'before_cursor_execute', observe)
    try:
        active, submitted = m._flight_board_restore_counts(session, set(run_ids))
    finally:
        event.remove(session.bind, 'before_cursor_execute', observe)
    assert active == {run_ids[0]: 1, run_ids[1]: 1}
    assert submitted == {run_ids[0]: 1}
    assert len(sql) == 2
    assert m._flight_board_restore_counts(session, set()) == ({}, {})


def test_grouped_restore_occupancy_on_postgres(pricing_postgres):
    m.Base.metadata.create_all(pricing_postgres)
    with Session(pricing_postgres) as session:
        test_board_groups_restore_occupancy_for_runs_without_double_counting(session)


def test_board_batches_active_restore_stock_across_runs(session, monkeypatch):
    source = m.Source(name='stock', s3_bucket='stock', aws_region='us-east-1', destination_bucket='dst')
    session.add(source)
    session.flush()
    runs = [m.DynamicPipelineRun(source_id=source.id, status='RUNNING', restore_days=4,
                                 restore_tier='BULK') for _ in range(12)]
    session.add_all(runs)
    session.flush()
    for i, run in enumerate(runs):
        for j in range(2):
            wave = m.Wave(source_id=source.id, pipeline_run_id=run.id, name=f'w{i}-{j}',
                          planner_mode='DYNAMIC', status='RESTORING' if i else 'COMPLETED',
                          max_bytes=1, restore_days=4, restore_tier='BULK')
            session.add(wave)
            session.flush()
            for state in ('RESTORING', 'RESTORED'):
                session.add(m.ObjectRecord(source_id=source.id, wave_id=wave.id,
                    object_key=f'{i}-{j}-{state}', size_bytes=60_000_000 if i%2 else 40_000_000, state=state))
    session.commit()
    settings = m.runtime_settings(session)
    settings.dynamic_restore_max_slots = 4
    settings.continuous_transfer_target_buffer_seconds = 0
    session.commit()
    monkeypatch.setattr(m, 'hierarchical_lane_capacity_profile', lambda *_: {'samples':1, 'effective_mbps':8})
    monkeypatch.setattr(m, 'restore_service_window_seconds', lambda _:100)
    expected = {r.id:m.adaptive_restore_slot_limit(session, r, settings) for r in runs}
    assert set(expected.values()) == {2,3}
    statements = []
    def observe(_conn, _cursor, statement, *_):
        if 'sum(objects.size_bytes)' in statement.lower():
            statements.append(statement)
    event.listen(session.bind, 'before_cursor_execute', observe)
    try:
        board = m.flight_board(source_id=source.id, run_id=None, session=session)
    finally:
        event.remove(session.bind, 'before_cursor_execute', observe)
    assert len(board['waves']) == 24
    assert {w['pipeline_run_id']:w['restore_slots_capacity'] for w in board['waves']} == expected
    assert len(statements) == 2  # wave progress and all active restore stock


def test_capacity_cache_preserves_run_specific_restore_decisions(session, monkeypatch):
    source = m.Source(name='board-capacity-cache', s3_bucket='board', aws_region='us-east-1', destination_bucket='target')
    session.add(source); session.flush()
    runs = [m.DynamicPipelineRun(source_id=source.id, status='RUNNING', restore_days=4, restore_tier='BULK')
            for _ in range(2)]
    session.add_all(runs); session.flush()
    wave = m.Wave(source_id=source.id, pipeline_run_id=runs[1].id, name='active', planner_mode='DYNAMIC',
                  status='RESTORING', max_bytes=200_000_000, restore_days=4, restore_tier='BULK')
    session.add(wave); session.flush()
    session.add(m.ObjectRecord(source_id=source.id, wave_id=wave.id, object_key='waiting',
                               size_bytes=200_000_000, state='RESTORING'))
    session.commit()
    settings = m.RuntimeSettings(dynamic_restore_max_slots=4, max_throughput_mbps=100,
                                 continuous_transfer_target_buffer_seconds=0)
    calls = {'profile': 0, 'backlog': 0}
    def profile(*_args):
        calls['profile'] += 1
        return {'samples': 1, 'effective_mbps': 8}
    def backlog(*_args):
        calls['backlog'] += 1
        return 0
    monkeypatch.setattr(m, 'hierarchical_lane_capacity_profile', profile)
    monkeypatch.setattr(m, 'continuous_lane_backlog_seconds', backlog)
    monkeypatch.setattr(m, 'restore_service_window_seconds', lambda _tier: 100)
    assert [m.adaptive_restore_slot_limit(session, run, settings) for run in runs] == [3, 2]
    calls.update(profile=0, backlog=0)
    cache = {}
    assert [m.adaptive_restore_slot_limit(session, run, settings, cache) for run in runs] == [3, 2]
    assert calls == {'profile': 1, 'backlog': 1}


def test_board_reuses_source_backlog_only_within_each_request(session, monkeypatch):
    source=m.Source(name='board-backlog-cache',s3_bucket='board',aws_region='us-east-1',destination_bucket='target')
    session.add(source);session.flush()
    runs=[m.DynamicPipelineRun(source_id=source.id,status='COMPLETED') for _ in range(2)]
    session.add_all(runs);session.flush()
    session.add_all([m.Wave(source_id=source.id,pipeline_run_id=run.id,name=f'w{i}',planner_mode='DYNAMIC',
        status='COMPLETED',max_bytes=1,restore_days=4,restore_tier='BULK') for i,run in enumerate(runs)])
    session.commit()
    calls=[]
    monkeypatch.setattr(m,'adaptive_restore_slot_limit',lambda *_:2)
    monkeypatch.setattr(m,'continuous_lane_backlog_seconds',lambda _session,identity,_profile:calls.append(identity) or 30)
    assert len(m.flight_board(source_id=source.id,run_id=None,session=session)['waves'])==2
    assert len(m.flight_board(source_id=source.id,run_id=None,session=session)['waves'])==2
    assert calls==[source.id,source.id]


def test_board_uses_one_profile_for_restore_backlog_and_queue(session, monkeypatch):
    source = m.Source(name='profile', s3_bucket='profile', aws_region='us-east-1', destination_bucket='target')
    session.add(source)
    session.flush()
    run = m.DynamicPipelineRun(source_id=source.id, status='RUNNING', restore_days=4, restore_tier='BULK')
    session.add(run)
    session.flush()
    wave = m.Wave(source_id=source.id, pipeline_run_id=run.id, name='profile', planner_mode='DYNAMIC',
                  status='TRANSFERRING', max_bytes=20000000, restore_days=4, restore_tier='BULK')
    session.add(wave)
    session.flush()
    obj = m.ObjectRecord(source_id=source.id, wave_id=wave.id, object_key='file', size_bytes=20000000,
                         state='RESTORED', transfer_progress_bytes=2000000)
    session.add(obj)
    session.flush()
    session.add(m.TransferQueueItem(source_id=source.id, wave_id=wave.id, object_id=obj.id,
                                    size_bytes=obj.size_bytes, state='READY'))
    m.runtime_settings(session).dynamic_restore_max_slots = 4
    session.commit()
    calls = []
    def profile(_session, identity, _limit):
        calls.append(identity)
        return {'samples':1, 'effective_mbps':8*len(calls)}
    monkeypatch.setattr(m, 'hierarchical_lane_capacity_profile', profile)
    for seconds in (18, 9):
        board = m.flight_board(source_id=source.id, run_id=None, session=session)
        assert board['waves'][0]['continuous_lane_backlog_seconds'] == seconds
    assert calls == [source.id, source.id]


def test_capacity_reuse_on_postgres(pricing_postgres, monkeypatch):
    m.Base.metadata.create_all(pricing_postgres)
    with Session(pricing_postgres) as session:
        test_capacity_cache_preserves_run_specific_restore_decisions(session, monkeypatch)
        test_board_reuses_source_backlog_only_within_each_request(session, monkeypatch)


def test_capacity_cache_never_shares_values_between_sources(session, monkeypatch):
    sources=[m.Source(name=f'capacity-scope-{i}',s3_bucket=f'scope-{i}',aws_region='us-east-1',
        destination_bucket='target') for i in range(2)]
    session.add_all(sources);session.flush()
    runs=[m.DynamicPipelineRun(source_id=source.id,status='RUNNING',restore_days=4,restore_tier='BULK')
        for source in sources]
    session.add_all(runs);session.commit()
    settings=m.RuntimeSettings(dynamic_restore_max_slots=4,max_throughput_mbps=100,
        continuous_transfer_target_buffer_seconds=0)
    seen=[]
    def profile(_session, source_id, _limit):
        seen.append(source_id)
        return {'samples':0 if source_id==sources[0].id else 1,'effective_mbps':8}
    monkeypatch.setattr(m,'hierarchical_lane_capacity_profile',profile)
    monkeypatch.setattr(m,'continuous_lane_backlog_seconds',lambda *_:0)
    monkeypatch.setattr(m,'restore_service_window_seconds',lambda _:100)
    cache={}
    assert [m.adaptive_restore_slot_limit(session,run,settings,cache) for run in runs]==[2,3]
    assert [m.adaptive_restore_slot_limit(session,run,settings,cache) for run in runs]==[2,3]
    assert seen==[sources[0].id,sources[1].id]


def test_availability_uses_existence_only_for_opt_in_and_keeps_legacy_count(session):
    source = m.Source(name='board-availability', s3_bucket='board', aws_region='us-east-1', destination_bucket='target')
    other = m.Source(name='board-availability-other', s3_bucket='other', aws_region='us-east-1', destination_bucket='target')
    session.add_all([source, other]); session.flush()
    session.add_all([m.Wave(source_id=source.id, name=f'w{i}', planner_mode='DYNAMIC', status='COMPLETED',
                            max_bytes=1, restore_days=4, restore_tier='BULK') for i in range(3)])
    session.commit()
    statements = []
    def observe(_conn, _cursor, statement, _params, _ctx, _many): statements.append(statement.lower())
    event.listen(session.bind, 'before_cursor_execute', observe)
    try:
        fast = m.flight_board_availability(source_id=source.id, session=session, existence_only=True)
        absent = m.flight_board_availability(source_id=other.id, session=session, existence_only=True)
    finally:
        event.remove(session.bind, 'before_cursor_execute', observe)
    assert fast == {'available': True, 'waves': None, 'source_id': source.id}
    assert absent == {'available': False, 'waves': None, 'source_id': other.id}
    assert len(statements) == 2 and all('limit' in sql and 'count(' not in sql for sql in statements)
    assert m.flight_board_availability(source_id=source.id, session=session) == {
        'available': True, 'waves': 3, 'source_id': source.id}


def test_board_streams_ready_queue_in_bounded_batches(session):
    source = m.Source(name='board-stream', s3_bucket='board-stream', aws_region='us-east-1', destination_bucket='target')
    session.add(source); session.flush()
    wave = m.Wave(source_id=source.id, name='wave', planner_mode='DYNAMIC', status='TRANSFERRING',
                  max_bytes=1000000, restore_days=4, restore_tier='BULK')
    session.add(wave); session.flush()
    objects = [m.ObjectRecord(source_id=source.id, wave_id=wave.id, object_key=f'item-{i}',
                              size_bytes=1024, state='RESTORED') for i in range(600)]
    session.add_all(objects); session.flush()
    queued = [m.TransferQueueItem(source_id=source.id, wave_id=wave.id, object_id=obj.id,
                                  size_bytes=1024, state='READY') for obj in objects]
    session.add_all(queued); session.flush()
    start = m.utcnow() - timedelta(hours=1)
    session.add_all([m.TransferLaneSegment(source_id=source.id, wave_id=wave.id, queue_item_id=item.id,
        started_at=start + timedelta(seconds=i), completed_at=start + timedelta(seconds=i+2),
        bytes_transferred=1024) for i, item in enumerate(queued)])
    session.commit()
    source_id, wave_id = source.id, wave.id
    session.expunge_all()
    count = [0]
    queue_statements = []
    loaded_segments = [0]

    def observe(current, instance):
        if isinstance(instance, m.TransferLaneSegment):
            loaded_segments[0] += 1
        if isinstance(instance, m.TransferQueueItem):
            count[0] += 1
    def capture(state):
        sql = str(state.statement).lower().lstrip()
        if state.execution_options.get('yield_per') == 256 and sql.startswith('select transfer_queue_items.wave_id,'):
            queue_statements.append(sql)
    event.listen(session, 'loaded_as_persistent', observe)
    event.listen(session, 'do_orm_execute', capture)
    try:
        board = m.flight_board(source_id=source_id, run_id=None, session=session)
    finally:
        event.remove(session, 'loaded_as_persistent', observe)
        event.remove(session, 'do_orm_execute', capture)
    projected = [phase for phase in board['transfer_lane']['phases']
                 if phase.get('time_basis') == 'READY_BACKLOG_PROJECTION']
    assert count[0] == 0
    assert len(queue_statements) == 1 and 'transfer_queue_items.object_id' not in queue_statements[0]
    assert loaded_segments[0] == 0
    assert sum(phase['object_count'] for phase in projected) == 600
    assert sum(phase['bytes_transferred'] for phase in projected) == 600 * 1024
    assert {phase['wave_id'] for phase in projected} == {wave_id}
    observed = [phase for phase in board['transfer_lane']['phases'] if phase.get('time_basis') == 'WINDOW_UNION']
    assert sum(phase['object_count'] for phase in observed) == 600
    assert sum(phase['bytes_transferred'] for phase in observed) == 600 * 1024


def test_board_does_not_retain_previous_segment_batches(session,monkeypatch):
    # A SQL yield_per alone is insufficient if the compositor keeps every
    # row. Track the lifetime of cursor results, not SQLAlchemy's ORM cache.
    execute=session.execute
    live=peak=seen=0

    class ObservedRow:
        def __init__(self,row):
            nonlocal live,peak,seen
            self.row=row
            live+=1
            seen+=1
            peak=max(peak,live)

        def __getattr__(self,name):
            return getattr(self.row,name)

        def __del__(self):
            nonlocal live
            live-=1

    def track(statement,*args,**kwargs):
        result=execute(statement,*args,**kwargs)
        if (getattr(statement,'get_execution_options',lambda:{})().get('yield_per')==256
                and 'logical_elapsed' in result.keys()):
            return (ObservedRow(row) for row in result)
        return result

    monkeypatch.setattr(session,'execute',track)
    test_board_streams_ready_queue_in_bounded_batches(session)
    assert seen==600 and peak<=2


def test_board_streams_ready_queue_on_postgres(pricing_postgres):
    m.Base.metadata.create_all(pricing_postgres)
    with Session(pricing_postgres) as session:
        test_board_streams_ready_queue_in_bounded_batches(session)


def test_compact_queue_projection_preserves_cross_wave_priority(session):
    source=m.Source(name='board-order',s3_bucket='board-order',aws_region='us-east-1',destination_bucket='target')
    session.add(source);session.flush()
    waves=[m.Wave(source_id=source.id,name=f'wave-{i}',planner_mode='DYNAMIC',status='TRANSFERRING',
        max_bytes=1000000,restore_days=4,restore_tier='BULK') for i in range(2)]
    session.add_all(waves);session.flush()
    for i,(wave,priority) in enumerate([(waves[1],90),(waves[0],80),(waves[1],70)]):
        obj=m.ObjectRecord(source_id=source.id,wave_id=wave.id,object_key=f'ordered-{i}',
            size_bytes=1024,state='RESTORED')
        session.add(obj);session.flush()
        session.add(m.TransferQueueItem(source_id=source.id,wave_id=wave.id,object_id=obj.id,
            size_bytes=1024,state='READY',priority_score=priority))
    session.commit()
    board=m.flight_board(source_id=source.id,run_id=None,session=session)
    projected=[phase for phase in board['transfer_lane']['phases']
        if phase.get('time_basis')=='READY_BACKLOG_PROJECTION']
    assert [phase['wave_id'] for phase in projected]==[waves[1].id,waves[0].id,waves[1].id]


def test_compact_queue_order_on_postgres(pricing_postgres):
    m.Base.metadata.create_all(pricing_postgres)
    with Session(pricing_postgres) as session:
        test_compact_queue_projection_preserves_cross_wave_priority(session)


def test_observed_lane_union_preserves_overlaps_sources_and_retried_item_bytes(session):
    sources = [m.Source(name=f'board-union-{i}', s3_bucket=f'board-{i}', aws_region='us-east-1',
                        destination_bucket='target') for i in range(2)]
    session.add_all(sources); session.flush()
    waves = [m.Wave(source_id=sources[source_index].id, name=f'wave-{i}', planner_mode='DYNAMIC',
                    status='TRANSFERRING', max_bytes=1000, restore_days=4, restore_tier='BULK')
             for i, source_index in enumerate((0, 0, 1))]
    session.add_all(waves); session.flush()
    objects = [m.ObjectRecord(source_id=wave.source_id, wave_id=wave.id, object_key=f'item-{i}',
                              size_bytes=100, state='RESTORED') for i, wave in enumerate(waves)]
    session.add_all(objects); session.flush()
    items = [m.TransferQueueItem(source_id=wave.source_id, wave_id=wave.id, object_id=obj.id,
                                 size_bytes=100, state='READY') for wave, obj in zip(waves, objects)]
    session.add_all(items); session.flush()
    start = m.utcnow() - timedelta(hours=1)
    for wave, item, begin, end, size in ((waves[0], items[0], 0, 10, 100),
                                          (waves[0], items[0], 20, 30, 1000),
                                          (waves[1], items[1], 0, 15, 50),
                                          (waves[2], items[2], 0, 2, 70)):
        session.add(m.TransferLaneSegment(source_id=wave.source_id, wave_id=wave.id, queue_item_id=item.id,
            started_at=start + timedelta(seconds=begin), completed_at=start + timedelta(seconds=end),
            bytes_transferred=size))
    session.commit()
    board = m.flight_board(source_id=None, run_id=None, session=session)
    phases=[phase for wave in board['waves'] for phase in wave['phases']]+board['transfer_lane']['phases']
    points=[point for phase in phases for point in (phase['start_at'],phase['end_at'])]
    submitted=[wave['started_at'] for wave in board['waves'] if wave['started_at'] is not None]
    assert board['timeline_start_at']==(min(submitted) if submitted else min(points))
    assert board['timeline_content_end_at']==max(points)
    observed = [phase for phase in board['transfer_lane']['phases'] if phase.get('time_basis') == 'WINDOW_UNION']
    assert len(observed) == 3
    first = next(phase for phase in observed if phase['wave_id'] is None)
    assert (first['bytes_transferred'], first['object_count'], first['elapsed_seconds']) == (50, 1, 15)
    assert f'#{waves[0].id}: wave-0' in first['entry_reason'] and f'#{waves[1].id}: wave-1' in first['entry_reason']
    remaining = {phase['wave_id']: (phase['bytes_transferred'], phase['object_count'], phase['elapsed_seconds'])
                 for phase in observed if phase['wave_id'] is not None}
    assert remaining == {waves[0].id: (1000, 1, 10), waves[2].id: (70, 1, 2)}


def test_observed_lane_union_on_postgres(pricing_postgres):
    m.Base.metadata.create_all(pricing_postgres)
    with Session(pricing_postgres) as session:
        test_observed_lane_union_preserves_overlaps_sources_and_retried_item_bytes(session)


def test_source_idle_reuses_already_merged_windows(session,monkeypatch):
    source=m.Source(name='idle-window-reuse',s3_bucket='idle-window-reuse',aws_region='us-east-1',destination_bucket='target')
    session.add(source);session.flush()
    wave=m.Wave(source_id=source.id,name='wave',planner_mode='DYNAMIC',status='TRANSFERRING',
        max_bytes=100,restore_days=4,restore_tier='BULK')
    session.add(wave);session.flush()
    obj=m.ObjectRecord(source_id=source.id,wave_id=wave.id,object_key='item',size_bytes=1,state='RESTORED')
    session.add(obj);session.flush()
    item=m.TransferQueueItem(source_id=source.id,wave_id=wave.id,object_id=obj.id,size_bytes=1,state='READY')
    session.add(item);session.flush()
    start=m.utcnow()-timedelta(hours=1)
    for begin,end in ((0,10),(5,12),(12,15),(20,25)):
        session.add(m.TransferLaneSegment(source_id=source.id,wave_id=wave.id,queue_item_id=item.id,
            started_at=start+timedelta(seconds=begin),completed_at=start+timedelta(seconds=end),bytes_transferred=1))
    session.commit()
    original=m._completion_windows; observed=[]
    def capture(_session,_source,windows,*,batch_probes=False):
        observed.extend(windows)
        assert batch_probes and windows==original(windows)
        return {'marker':True}
    def no_resort(_windows):raise AssertionError('Timeline must reuse its interval union')
    monkeypatch.setattr(m,'_completion_lane_idle_breakdown',capture)
    monkeypatch.setattr(m,'_completion_windows',no_resort)
    board=m.flight_board(source_id=source.id,run_id=None,session=session)
    assert observed==[(start,start+timedelta(seconds=15)),(start+timedelta(seconds=20),start+timedelta(seconds=25))]
    assert board['transfer_lane']['idle_breakdown']=={'marker':True}


def test_source_idle_reuses_already_merged_windows_on_postgres(pricing_postgres,monkeypatch):
    m.Base.metadata.create_all(pricing_postgres)
    with Session(pricing_postgres) as session:test_source_idle_reuses_already_merged_windows(session,monkeypatch)


def test_segment_dedup_index_is_released_before_ready_queue_scan(session):
    sizes=[]
    def observe(_conn,_cursor,statement,_parameters,_context,_many):
        if 'ORDER BY transfer_queue_items.priority_score DESC' not in statement:return
        frame=sys._getframe()
        while frame and frame.f_code is not m.flight_board.__code__:frame=frame.f_back
        if frame:sizes.append(len(frame.f_locals['latest_positive_segment']))
    event.listen(session.bind,'before_cursor_execute',observe)
    try:test_observed_lane_union_preserves_overlaps_sources_and_retried_item_bytes(session)
    finally:event.remove(session.bind,'before_cursor_execute',observe)
    assert sizes==[0]


def test_segment_dedup_index_release_on_postgres(pricing_postgres):
    m.Base.metadata.create_all(pricing_postgres)
    with Session(pricing_postgres) as session:test_segment_dedup_index_is_released_before_ready_queue_scan(session)


def test_instant_segment_uses_persisted_logical_elapsed(session):
    source=m.Source(name='board-logical-elapsed',s3_bucket='board-logical',aws_region='us-east-1',destination_bucket='target')
    session.add(source);session.flush()
    wave=m.Wave(source_id=source.id,name='wave',planner_mode='DYNAMIC',status='TRANSFERRING',
        max_bytes=100,restore_days=4,restore_tier='BULK')
    session.add(wave);session.flush()
    obj=m.ObjectRecord(source_id=source.id,wave_id=wave.id,object_key='obj',size_bytes=10,state='RESTORED',transfer_elapsed_seconds=13)
    session.add(obj);session.flush()
    item=m.TransferQueueItem(source_id=source.id,wave_id=wave.id,object_id=obj.id,size_bytes=10,state='READY')
    session.add(item);session.flush()
    start=m.utcnow()-timedelta(hours=1)
    session.add(m.TransferLaneSegment(source_id=source.id,wave_id=wave.id,queue_item_id=item.id,
        started_at=start,completed_at=start,bytes_transferred=10));session.commit()
    board=m.flight_board(source_id=source.id,run_id=None,session=session)
    observed=[phase for phase in board['transfer_lane']['phases'] if phase.get('time_basis')=='WINDOW_UNION']
    assert len(observed)==1
    assert (observed[0]['elapsed_seconds'],observed[0]['bytes_transferred'],observed[0]['object_count'])==(13,10,1)


def test_instant_segment_logical_elapsed_on_postgres(pricing_postgres):
    m.Base.metadata.create_all(pricing_postgres)
    with Session(pricing_postgres) as session:test_instant_segment_uses_persisted_logical_elapsed(session)


def test_totals_count_all_wave_objects_and_sizes_in_the_same_aggregate(session):
    source=m.Source(name='board-totals',s3_bucket='board',aws_region='us-east-1',destination_bucket='target')
    session.add(source);session.flush()
    created=m.utcnow()-timedelta(days=3)
    wave=m.Wave(source_id=source.id,name='actual-not-target',planner_mode='IMPORT_PIPELINE',
        status='COMPLETED',max_bytes=10*1024**4,restore_days=4,restore_tier='BULK',created_at=created)
    empty=m.Wave(source_id=source.id,name='empty',planner_mode='DYNAMIC',status='PLANNED',
        max_bytes=1,restore_days=4,restore_tier='BULK')
    session.add_all([wave,empty]);session.flush()
    for i,(size,state) in enumerate([(0,'DISCOVERED'),(1024,'TRANSFERRED'),(5*1024**4,'FAILED')]):
        session.add(m.ObjectRecord(source_id=source.id,wave_id=wave.id,object_key=str(i),size_bytes=size,state=state))
    session.commit()
    statements=[]
    def observe(conn,cursor,sql,params,ctx,many):statements.append(sql.lower())
    event.listen(session.bind,'before_cursor_execute',observe)
    try:result=m.flight_board(source_id=source.id,run_id=None,session=session)
    finally:event.remove(session.bind,'before_cursor_execute',observe)
    items={w['wave_id']:w for w in result['waves']}
    assert items[wave.id]['total_files']==3
    assert items[wave.id]['total_bytes']==5*1024**4+1024
    assert items[wave.id]['created_at']==wave.created_at
    assert items[empty.id]['total_files']==items[empty.id]['total_bytes']==0
    aggregates=[sql for sql in statements if 'group by objects.wave_id' in sql and 'count(objects.id)' in sql]
    assert len(aggregates)==1 and 'sum(objects.size_bytes)' in aggregates[0]


def test_bounded_board_selects_newest_500_by_creation_not_planned_schedule(session):
    source=m.Source(name='board-limit',s3_bucket='board',aws_region='us-east-1',destination_bucket='target')
    other=m.Source(name='other-limit',s3_bucket='other',aws_region='us-east-1',destination_bucket='target')
    session.add_all([source,other]);session.flush()
    now=m.utcnow();waves=[]
    for i in range(501):
        waves.append(m.Wave(source_id=source.id,name=str(i),planner_mode='IMPORT_PIPELINE',status='COMPLETED',
            max_bytes=1,restore_days=4,restore_tier='BULK',created_at=now+timedelta(seconds=i),
            planned_transfer_start_at=now-timedelta(seconds=i)))
    session.add_all(waves)
    session.add(m.Wave(source_id=other.id,name='foreign',planner_mode='DYNAMIC',max_bytes=1,
        restore_days=4,restore_tier='BULK',created_at=now+timedelta(days=1)))
    session.commit()
    board=m.flight_board(source_id=source.id,run_id=None,session=session)
    assert len(board['waves'])==500 and board['truncated']
    assert {w['wave_id'] for w in board['waves']}=={w.id for w in waves[1:]}
    assert all(w['source_name']==source.name for w in board['waves'])


def test_board_materializes_only_the_latest_task_per_wave(session):
    source=m.Source(name='board-task-history',s3_bucket='board-tasks',aws_region='us-east-1',destination_bucket='target')
    session.add(source);session.flush()
    waves=[m.Wave(source_id=source.id,name=f'wave-{i}',planner_mode='IMPORT_PIPELINE',status='COMPLETED',
        max_bytes=1,restore_days=4,restore_tier='BULK') for i in range(2)]
    session.add_all(waves);session.flush()
    for wave in waves:
        session.add_all([m.Task(wave_id=wave.id,kind='TRANSFER_CONTINUOUS',state='SUCCEEDED') for _ in range(80)])
    session.commit()
    source_id=source.id; wave_ids={wave.id for wave in waves}
    expected={wave.id:session.query(m.Task.id).filter(m.Task.wave_id==wave.id).order_by(m.Task.id.desc()).first()[0]
              for wave in waves}
    session.expunge_all()
    loaded=[]
    def observe(_session, instance):
        if isinstance(instance,m.Task):loaded.append((instance.wave_id,instance.id))
    event.listen(session,'loaded_as_persistent',observe)
    try: result=m.flight_board(source_id=source_id,run_id=None,session=session)
    finally: event.remove(session,'loaded_as_persistent',observe)
    assert {wave['wave_id'] for wave in result['waves']}==wave_ids
    assert dict(loaded)==expected and len(loaded)==len(waves)


def test_board_materializes_latest_restore_attempt_by_timestamp_then_id(session):
    source=m.Source(name='board-attempt-history',s3_bucket='board-attempts',aws_region='us-east-1',destination_bucket='target')
    session.add(source);session.flush()
    wave=m.Wave(source_id=source.id,name='wave',planner_mode='IMPORT_PIPELINE',status='COMPLETED',
        max_bytes=1,restore_days=4,restore_tier='BULK')
    session.add(wave);session.flush()
    recent=m.utcnow()
    session.add_all([m.RestoreAttempt(wave_id=wave.id,aws_region='us-east-1',created_at=recent-timedelta(days=1))
                     for _ in range(80)])
    session.add_all([m.RestoreAttempt(wave_id=wave.id,aws_region='us-east-1',created_at=recent) for _ in range(2)])
    session.add(m.RestoreAttempt(wave_id=wave.id,aws_region='us-east-1',created_at=recent-timedelta(days=2)))
    session.commit()
    source_id=source.id; wave_id=wave.id
    expected=session.query(m.RestoreAttempt.id).filter(m.RestoreAttempt.wave_id==wave_id).order_by(
        m.RestoreAttempt.created_at.desc(),m.RestoreAttempt.id.desc()).first()[0]
    session.expunge_all()
    loaded=[]
    def observe(_session, instance):
        if isinstance(instance,m.RestoreAttempt):loaded.append(instance.id)
    event.listen(session,'loaded_as_persistent',observe)
    try: result=m.flight_board(source_id=source_id,run_id=None,session=session)
    finally: event.remove(session,'loaded_as_persistent',observe)
    assert result['waves'][0]['wave_id']==wave_id
    assert loaded==[expected]


def test_bounded_history_materialization_on_postgres(pricing_postgres):
    m.Base.metadata.create_all(pricing_postgres)
    with Session(pricing_postgres) as session:
        test_board_materializes_only_the_latest_task_per_wave(session)
        test_board_materializes_latest_restore_attempt_by_timestamp_then_id(session)
