from concurrent.futures import Future, ThreadPoolExecutor
import queue

import pytest

from app.transfer_timing import BUCKETS_MS, TransferTiming
from app import transfer_timing


class Clock:
    value = 0.0
    def __call__(self):
        return self.value


@pytest.mark.parametrize('fail', [False, True])
def test_slow_claim_attributes_sql_without_exposing_parameters_or_leaking_hooks(monkeypatch, fail):
    from sqlalchemy import create_engine, event, text
    clock, reports = Clock(), []
    timing = TransferTiming(34, clock=clock)
    monkeypatch.setattr(transfer_timing, '_emit_console', lambda point, **kw: reports.append(point))
    with create_engine('sqlite://').connect() as conn:
        def delay(*args):
            clock.value += 244

        def claim(connection):
            transfer_timing.claim_stage('admission', connection)
            clock.value += 1
            transfer_timing.claim_stage('completion')
            event.listen(connection, 'before_cursor_execute', delay)
            try:
                connection.execute(text('SELECT :param'), {'param': 'private'})
            finally:
                event.remove(connection, 'before_cursor_execute', delay)
            if fail:
                raise ValueError('private')
            return 7

        if fail:
            with pytest.raises(ValueError, match='private'):
                timing.call('claim', claim, conn)
        else:
            assert timing.call('claim', claim, conn) == 7
        assert transfer_timing._claim.get() is None
        assert not list(conn.dispatch.before_cursor_execute)
        assert not list(conn.dispatch.after_cursor_execute)
        assert timing.call('claim', lambda c: 8, conn) == 8
        assert len(reports) == 1
        assert reports[0]['slow_claim'] == dict(stage_ms={'admission': 1000, 'completion': 244000},
            sql_calls=1, failed=fail, sql_ms=244000, max_sql_ms=244000,
            max_sql_stage='completion', elapsed_ms=245000)
        assert 'private' not in str(reports) and 'SELECT' not in str(reports)


def test_shared_slot_starts_are_windowed_and_disabled_with_telemetry():
    clock, reports = Clock(), []
    timing = TransferTiming(31, clock=clock, emit=reports.append)
    timing.started_in_shared_slot()
    timing.started_in_shared_slot()
    timing.checked_shared_slot_refill()
    clock.value = 60
    timing.flush()
    timing.set_enabled(False)
    timing.started_in_shared_slot()
    timing.checked_shared_slot_refill()
    timing.set_enabled(True)
    timing.decision('source_yield')
    timing.flush(final=True)
    assert [row['shared_slot_starts'] for row in reports] == [2, 0]
    assert [row['shared_slot_refill_checks'] for row in reports] == [1, 0]


@pytest.mark.parametrize('next_source,interrupt,expected', [
    (2, False, 1), (1, False, 0), (2, True, 0),
])
def test_switch_times_first_submission_only_after_direct_handoff(next_source, interrupt, expected):
    clock, reports = Clock(), []
    previous = TransferTiming(1, clock=clock, emit=reports.append)
    previous.mark_handoff()
    if interrupt:
        transfer_timing.clear_handoff()
    clock.value = 1
    with TransferTiming(next_source, clock=clock, emit=reports.append) as owner:
        clock.value = 2
        owner.submitted(1)
        owner.submitted(2)
        owner.call('guest_setup', lambda: None)
    phases = reports[-1]['phases']
    assert phases.get('source_switch', {}).get('count', 0) == expected
    if expected:
        assert phases['source_switch']['sum_ms'] == 2000
    assert phases['guest_setup']['count'] == 1


def test_aggregate_measures_wait_completion_and_slot_reuse_without_identifiers():
    clock = Clock(); reports = []
    timing = TransferTiming(31, clock=clock, emit=reports.append, interval=60)
    future = Future(); future._raijin_size_bytes = 1024
    timing.attach(future)
    clock.value = 1; future.set_result(None)
    clock.value = 1.25; timing.completed(future, 2)
    clock.value = 2.5; timing.submitted(2)
    timing.sample_occupancy(5, 8)
    clock.value = 60; timing.flush()
    report = reports[0]
    assert report['source_id'] == 31 and report['window_seconds'] == 60
    assert report['phases']['completion_observation']['sum_ms'] == 250
    assert report['phases']['slot_reuse']['sum_ms'] == 1500
    assert report['phases']['slot_reuse']['buckets'][BUCKETS_MS.index(2000)] == 1
    assert report['worker_calls']['objects_by_size'][0] == 1
    assert report['worker_calls']['requested_bytes_by_size'][0] == 1024
    assert report['occupancy_samples']['active_sum'] == 5
    assert 'object_key' not in repr(report) and 'item_id' not in repr(report)
    clock.value = 61; timing.flush(final=True)
    assert len(reports) == 1


def test_unobserved_callback_is_not_fabricated_and_failures_remain_distinct():
    clock = Clock(); reports = []; timing = TransferTiming(1, clock=clock, emit=reports.append)
    future = Future(); future.set_exception(RuntimeError('private detail'))
    future._raijin_size_bytes = 123
    timing.completed(future, 1)
    timing.flush(final=True)
    assert reports[0]['unobserved_completions'] == 1
    assert reports[0]['worker_calls']['raised_or_cancelled'] == 1
    assert 'slot_reuse' not in reports[0]['phases']
    assert 'private detail' not in repr(reports)


def test_real_executor_records_queue_wait_and_preserves_return_and_exception():
    reports = []; timing = TransferTiming(2, emit=reports.append)
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(timing.execute, timing.clock(), lambda: 42)
        timing.attach(future)
        assert future.result() == 42
        timing.completed(future, 1)
        def fail(): raise ValueError('boom')
        failing = executor.submit(timing.execute, timing.clock(), fail)
        timing.attach(failing)
        with pytest.raises(ValueError, match='boom'): failing.result()
        timing.completed(failing, 1)
    timing.flush(final=True)
    assert reports[0]['phases']['executor_wait']['count'] == 2
    assert reports[0]['worker_calls']['returned'] == 1
    assert reports[0]['worker_calls']['raised_or_cancelled'] == 1


def test_diagnostic_failure_never_replaces_transfer_result_or_exception(monkeypatch):
    timing = TransferTiming(1, emit=lambda _: (_ for _ in ()).throw(RuntimeError('log unavailable')))
    monkeypatch.setattr(timing, 'observe', lambda *_: (_ for _ in ()).throw(RuntimeError('metrics unavailable')))
    assert timing.execute(timing.clock(), lambda: 'copied') == 'copied'
    assert timing.call('claim', lambda: 7) == 7
    with pytest.raises(ValueError, match='original'):
        timing.call('claim', lambda: (_ for _ in ()).throw(ValueError('original')))
    future = Future(); timing.attach(future); future.set_result(None)
    timing.completed(future, 1)
    timing.submitted(1)
    timing.sample_occupancy(1, 2)
    timing.flush(final=True)


def test_log_output_is_bounded_and_never_waits_for_a_full_sink(monkeypatch):
    class Alive:
        def is_alive(self): return True
    monkeypatch.setattr(transfer_timing, '_outbox', queue.Queue(maxsize=1))
    monkeypatch.setattr(transfer_timing, '_output_thread', Alive())
    monkeypatch.setattr(transfer_timing, '_last_output', transfer_timing.OrderedDict())
    monkeypatch.setattr(transfer_timing.time, 'monotonic', lambda: 100.0)
    for source in range(1000):
        transfer_timing._emit_console({'source_id': source})
    assert transfer_timing._outbox.qsize() == 1
    assert len(transfer_timing._last_output) == 128


def test_rate_limit_reports_suppressed_windows(monkeypatch):
    import json
    class Alive:
        def is_alive(self): return True
    clock = Clock(); clock.value = 100
    monkeypatch.setattr(transfer_timing, '_outbox', queue.Queue(maxsize=4))
    monkeypatch.setattr(transfer_timing, '_output_thread', Alive())
    monkeypatch.setattr(transfer_timing, '_last_output', transfer_timing.OrderedDict())
    monkeypatch.setattr(transfer_timing.time, 'monotonic', clock)
    transfer_timing._emit_console({'source_id': 31})
    clock.value = 110; transfer_timing._emit_console({'source_id': 31})
    clock.value = 161; transfer_timing._emit_console({'source_id': 31})
    first = json.loads(transfer_timing._outbox.get_nowait().split(' ', 1)[1])
    second = json.loads(transfer_timing._outbox.get_nowait().split(' ', 1)[1])
    assert first['suppressed_windows'] == 0
    assert second['suppressed_windows'] == 1


def test_commit_sampling_separates_lanes_and_missing_responses(monkeypatch):
    import json
    class Alive:
        def is_alive(self): return True
    clock = Clock()
    clock.value = 100
    outbox = queue.Queue(maxsize=6)
    monkeypatch.setattr(transfer_timing, '_outbox', outbox)
    monkeypatch.setattr(transfer_timing, '_output_thread', Alive())
    monkeypatch.setattr(transfer_timing, '_last_output', transfer_timing.OrderedDict())
    monkeypatch.setattr(transfer_timing.time, 'monotonic', clock)
    for express in (True, False):
        for provider in (None, 0.5):
            for _ in range(2):
                transfer_timing.emit_multipart_commit_timing(31, 1.2, 'unconfirmed',
                    provider_seconds=provider, before_call_seconds=0.2, express=express)
            row = json.loads(outbox.get_nowait().split(' ', 1)[1])
            point = row['multipart_commit']
            assert row['suppressed_windows'] == 0 and outbox.empty()
            assert point['express'] is express and point['before_call_ms'] == 200
            assert point['elapsed_ms'] == 1200
            if provider is None:
                assert 'provider_ms' not in point
            else:
                assert point['provider_ms'] == 500
    clock.value = 161
    transfer_timing.emit_multipart_commit_timing(31, 1.2, 'unconfirmed',
        provider_seconds=None, before_call_seconds=0.2, express=True)
    assert json.loads(outbox.get_nowait().split(' ', 1)[1])['suppressed_windows'] == 1


def test_replan_log_has_independent_bounded_rate_limit(monkeypatch):
    class Alive:
        def is_alive(self): return True
    monkeypatch.setattr(transfer_timing, '_outbox', queue.Queue(maxsize=3))
    monkeypatch.setattr(transfer_timing, '_output_thread', Alive())
    monkeypatch.setattr(transfer_timing, '_last_output', transfer_timing.OrderedDict())
    monkeypatch.setattr(transfer_timing.time, 'monotonic', lambda: 100.0)
    transfer_timing._emit_console({'source_id': 31})
    transfer_timing.emit_replan_timing({'source_id': 31, 'unit_ms': 4})
    transfer_timing.emit_replan_timing({'source_id': 31, 'unit_ms': 5})
    assert transfer_timing._outbox.qsize() == 2
    assert transfer_timing._outbox.get_nowait().startswith('RAIJU_TRANSFER_TIMING ')
    assert transfer_timing._outbox.get_nowait().startswith('RAIJIN_REPLAN_TIMING ')


def test_per_file_multipart_limit_sampling(monkeypatch):
    from app import raiju_multipart as mp
    from contextlib import nullcontext
    from types import SimpleNamespace
    messages = []
    monkeypatch.setattr(transfer_timing, '_emit_console', lambda payload, key: messages.append((payload, key)))
    cap = SimpleNamespace(memory_available_bytes=8 << 30, memory_total_bytes=12 << 30,
                          effective_cap=2, factor=1)
    evidence = {}
    for oid in (71, 72):
        def report(*args):
            transfer_timing.emit_multipart_timing(31, *args, express=True, object_id=oid, concurrency=evidence)
        mp.run(range(4), 64 << 20, lambda _: cap, lambda: None,
               lambda n: (b'x', {}, {}), lambda *_: None, None, report, evidence=evidence,
               policy=mp.Parallelism(4), admit_batch=lambda batch: nullcontext(1))
    assert len({key for _, key in messages}) == 2
    first = messages[0][0]['multipart']
    assert first['object_id'] == 71 and first['parallel_parts'] == 1
    detail = first['concurrency']
    assert detail['limits'] == ['SLOTS', 'EXPRESS_WINDOW']
    assert detail['requested'] == 4 and detail['host_grant'] == 2
    assert messages[-1][0]['multipart']['concurrency']['limits'] == ['FILE_TAIL']


def test_multipart_lanes_and_outcomes_have_independent_sampling(monkeypatch):
    messages = []
    monkeypatch.setattr(transfer_timing, '_emit_console', lambda payload, key: messages.append((payload, key)))
    for express in (True, False):
        for outcome in ('success', 'incomplete'):
            transfer_timing.emit_multipart_timing(31, 2, 128, .1, {}, outcome=outcome, express=express)
    assert len({key for _, key in messages}) == 4
    assert [row['multipart']['express'] for row, _ in messages] == [True, True, False, False]


def test_reservation_sample_does_not_suppress_the_copy_sample(monkeypatch):
    import json

    class Alive:
        def is_alive(self):
            return True

    clock = Clock()
    clock.value = 100
    monkeypatch.setattr(transfer_timing, '_outbox', queue.Queue(maxsize=4))
    monkeypatch.setattr(transfer_timing, '_output_thread', Alive())
    monkeypatch.setattr(transfer_timing, '_last_output', transfer_timing.OrderedDict())
    monkeypatch.setattr(transfer_timing.time, 'monotonic', clock)
    transfer_timing.emit_multipart_reservation_timing(31, 2, .042, .008, .25)
    transfer_timing.emit_multipart_reservation_timing(31, 2, .050, .009, .27)
    transfer_timing.emit_multipart_timing(31, 2, 1024, .2, {})
    clock.value = 161
    transfer_timing.emit_multipart_reservation_timing(31, 1, .040, .007, .2)
    assert transfer_timing._outbox.qsize() == 3
    reservation, batch, next_reservation = (json.loads(transfer_timing._outbox.get_nowait().split(' ', 1)[1])
                                            for _ in range(3))
    assert reservation['multipart_reservation'] == {
        'parts': 2, 'admission_ms': 42, 'settlement_ms': 8, 'elapsed_ms': 250}
    assert batch['multipart']['parallel_parts'] == 2 and batch['suppressed_windows'] == 0
    assert next_reservation['suppressed_windows'] == 1


def test_disabled_does_not_read_clock_attach_or_emit_and_can_resume():
    clock = Clock(); reports = []
    timing = TransferTiming(1, clock=clock, emit=reports.append, enabled=False)
    def forbidden(): raise AssertionError('disabled timing read clock')
    timing.clock = forbidden
    future = Future()
    timing.attach(future)
    future.set_result(None)
    timing.completed(future, 1)
    timing.submitted(1)
    timing.sample_occupancy(1, 2)
    timing.flush(final=True)
    assert timing.call('claim', lambda: 42) == 42
    assert not reports
    timing.clock = clock
    timing.set_enabled(True)
    timing.call('claim', lambda: 42)
    timing.set_enabled(False)
    assert len(reports) == 1 and reports[0]['phases']['claim']['count'] == 1
    timing.set_enabled(True)
    timing.flush(final=True)
    assert len(reports) == 1


def test_decision_and_same_process_intercycle_gap_are_bounded(monkeypatch):
    monkeypatch.setattr(transfer_timing, '_last_cycle_end', transfer_timing.OrderedDict())
    clock = Clock(); reports = []
    with TransferTiming(31, clock=clock, emit=reports.append) as first:
        first.decision('no_ready', 0)
        first.decision('pending_completions', 4)
        first.decision('unexpected private detail', 999)
        clock.value = 5
    clock.value = 8
    with TransferTiming(31, clock=clock, emit=reports.append) as second:
        second.decision('source_yield', 3)
        clock.value = 9
    assert reports[0]['no_claim_reasons'] == {'no_ready': 1, 'pending_completions': 1}
    assert reports[0]['ready_samples'] == {'samples': 2, 'sum': 4, 'max': 4}
    assert reports[0]['previous_cycle_gap_ms'] is None
    assert reports[1]['previous_cycle_gap_ms'] == 3000
    assert reports[1]['no_claim_reasons'] == {'source_yield': 1}
    assert 'private detail' not in repr(reports)
