"""One read-only scenario and its repeatable historical half."""
from datetime import datetime, timedelta, timezone
from io import BytesIO
import json
from types import SimpleNamespace

import pytest
from sqlalchemy import event
from sqlalchemy.exc import SQLAlchemyError

from app import express_scenario_capture as capture, express_lane_comparison as comparison
from app import express_shadow as shadow, main, runtime_context
from test_express_lane_comparison import scenario
from test_restored_transfer_priority import queued, session


def inactive():
    return dict(preparation=dict(state='ABSENT', revision=0),
                dispatch=dict(state='ABSENT', revision=0), multipart_reserved=False)


@pytest.fixture
def reader(monkeypatch):
    for module in (runtime_context, shadow):
        monkeypatch.setattr(module, 'RAIJIN_BUILD_REVISION', 'a' * 40)
        monkeypatch.setattr(module, 'boot_identity', lambda: '12345678-1234-1234-1234-123456789abc')


@pytest.fixture
def clock(reader, monkeypatch):
    state = SimpleNamespace(elapsed=0, polls=[], snapshots=[], history=[], minimum=30)
    origin = datetime(2026, 12, 25, 1, tzinfo=timezone.utc)

    def now():
        return origin + timedelta(seconds=state.elapsed)

    def sleep(seconds):
        state.elapsed += seconds

    def sample(engine, **kwargs):
        assert kwargs['explain']
        state.polls.append(state.elapsed)
        return dict(at=now(), point=now(), state='STABLE' if state.minimum > 0 else 'AT_RISK',
                    _restore_slack=state.minimum, reference_file_result='WOULD_FIT',
                    reference_file_margin_seconds=None)

    def backlog(engine):
        state.snapshots.append(state.elapsed)
        stamp = now().isoformat()
        sleep(0.7)
        return dict(scenario(1)[2], captured_at=stamp)

    def read(index):
        def historical(engine, start, end):
            assert now() >= end and (end-start).total_seconds() == 605
            state.history.append((index, start, end))
            report = scenario(1)[index]
            lane = report['lanes']['RESTORED']
            if index:
                lane.update(mean_busy_workers=lane['busy_seconds']/605)
                report.update(restore_events=dict(status='COUNTED', records=0, unmatched=0,
                                                  express_markers=0, counts={}))
            else:
                lane.update(completed_mbps=lane['bytes']*8/605/1e6)
            return dict(report, start=start.isoformat(), end=end.isoformat(), captured_at=now().isoformat())
        return historical

    timer = SimpleNamespace(monotonic=lambda: state.elapsed, sleep=sleep)
    monkeypatch.setattr(main, 'engine', SimpleNamespace(dialect=SimpleNamespace(name='postgresql')))
    monkeypatch.setattr(capture, 'now', now)
    monkeypatch.setattr(shadow, 'time', timer)
    monkeypatch.setattr(capture, 'time', timer)
    monkeypatch.setattr(shadow.express_grant_observation, 'observe', lambda _: inactive())
    monkeypatch.setattr(capture, 'control_point', lambda _: dict(grants=inactive(), active_dispatch_revision=None))
    monkeypatch.setattr(shadow, 'sample', sample)
    monkeypatch.setattr(capture.evidence, 'measure_backlog', backlog)
    monkeypatch.setattr(capture.evidence, 'measure', read(0))
    monkeypatch.setattr(capture.evidence, 'measure_dispatches', read(1))
    return state


def feed(monkeypatch, raw):
    monkeypatch.setattr(capture.sys, 'stdin', SimpleNamespace(buffer=BytesIO(raw)))


def test_baseline_cannot_hide_a_grant_issued_and_revoked_between_polls(clock):
    data = capture.capture(main.engine)
    clock.elapsed += 10
    pressure = capture.capture(main.engine)
    data['shadow']['express_grants']['end'] = dict(
        preparation=dict(state='ABSENT', revision=0), dispatch=dict(state='REVOKED', revision=2),
        multipart_reserved=False)
    result = comparison.compare(comparison.capture_reports(data),
                                pressure=comparison.capture_reports(pressure))
    assert result['status'] == 'INCOMPLETE'
    assert 'baseline:CONTROL_CHANGED' in result['gaps']
    assert not result['minimum_slack_change_seconds'] and not result['changes_from_baseline']
    assert not result['restore_event_changes'] and 'pressure' in result['scenarios']


@pytest.mark.parametrize('held,reason', [
    (True, 'PREVIOUS_DISPATCH_HELD'), (None, 'PREVIOUS_DISPATCH_UNCONFIRMED'), (False, None),
])
def test_revoked_baseline_requires_clear_previous_dispatch(clock, held, reason):
    data = capture.capture(main.engine)
    observer = data['shadow']
    points = list(observer['express_grants'].values())
    points.extend(observer['scenario_controls'][key]['grants'] for key in ('before', 'after'))
    for point in points:
        point['dispatch'] = dict(state='REVOKED', revision=2)
        if held is not None:
            point['previous_dispatch_held'] = held
    clock.elapsed += 10
    pressure = capture.capture(main.engine)
    result = comparison.compare(comparison.capture_reports(data),
                                pressure=comparison.capture_reports(pressure))
    if reason:
        assert result['status'] == 'INCOMPLETE' and f'baseline:{reason}' in result['gaps']
        assert not result['changes_from_baseline']
    else:
        assert not any(gap.startswith('baseline:') for gap in result['gaps'])


def activate(data, *, effective=True):
    observer = data['shadow']
    observer['express_pilot_switch'] = dict(start=True, end=True)
    for point in observer['express_grants'].values():
        point['dispatch'] = dict(state='UNREVOKED', revision=3)
    for key in ('before', 'after'):
        point = observer['scenario_controls'][key]
        point['grants']['dispatch'] = dict(state='UNREVOKED', revision=3)
        point['active_dispatch_revision'] = 3 if effective else None


@pytest.mark.parametrize('problem,reason', [
    ('expired', 'DISPATCH_UNCONFIRMED'), ('missing', 'CONTROL_UNCONFIRMED'),
    ('legacy', 'CONTROL_UNCONFIRMED'), ('reservation', 'RESERVATION_WITHOUT_DISPATCH'),
    ('preparation', 'PREPARATION_NOT_INACTIVE'), ('switch', 'CONTROL_CHANGED'),
    ('edge', 'CONTROL_WINDOW_UNCONFIRMED'),
])
def test_refresh_cannot_repair_live_grant_coverage(clock, monkeypatch, problem, reason):
    data = capture.capture(main.engine)
    observer = data['shadow']
    if problem == 'expired':
        activate(data, effective=False)
    elif problem == 'missing':
        observer['scenario_controls']['after'] = None
    elif problem == 'legacy':
        del observer['scenario_controls']
    elif problem == 'reservation':
        observer['express_grants']['end']['multipart_reserved'] = True
    elif problem == 'preparation':
        observer['express_preparation_switch'] = dict(start=True, end=True)
    elif problem == 'switch':
        observer['express_pilot_switch']['end'] = True
    else:
        observer['scenario_controls']['before_at'] = observer['start']
    clock.elapsed += 10
    pressure = capture.capture(main.engine)
    monkeypatch.setattr(capture, 'control_point', lambda _: pytest.fail('Unexpected live read'))
    refreshed = capture.capture(main.engine, data)
    assert refreshed['shadow'] == observer
    assert 'new observation' in capture.review(refreshed)
    result = comparison.compare(comparison.capture_reports(refreshed),
                                pressure=comparison.capture_reports(pressure))
    assert result['status'] == 'INCOMPLETE' and f'baseline:{reason}' in result['gaps']


def test_active_grant_and_pilot_dispatch_are_independent_requirements(clock):
    base = capture.capture(main.engine)
    clock.elapsed += 10
    pilot = capture.capture(main.engine)

    def compare():
        return comparison.compare(comparison.capture_reports(base), pilot=comparison.capture_reports(pilot))

    pilot['dispatch']['lanes']['EXPRESS'] = pilot['dispatch']['lanes']['RESTORED'].copy()
    assert compare()['gaps'] == ['pilot:NO_ACTIVE_DISPATCH']
    activate(pilot)
    pilot['shadow']['express_grants']['end']['multipart_reserved'] = True
    # The same transfer-capable build may have no runtime grant during the baseline.
    base['shadow']['express_pilot_switch'] = dict(start=True, end=True)
    result = compare()
    assert result['status'] == 'COMPARED' and result['pilot_authorized'] is False
    assert result['control_coverage'] == 'SCENARIO_EDGES'
    assert result['scenarios']['baseline']['controls']['state'] == 'INACTIVE'
    assert result['scenarios']['pilot']['controls']['state'] == 'ACTIVE'
    activate(base)
    assert compare()['gaps'] == ['baseline:ACTIVE_DISPATCH']


def test_outside_window_requires_an_active_grant_and_never_counts_as_waiting(clock):
    base = capture.capture(main.engine)
    clock.elapsed += 10
    pressure = capture.capture(main.engine)
    lanes = pressure['backlog']['lanes']
    lanes['EXPRESS'] = {'OUTSIDE_DISPATCH_WINDOW': lanes['RESTORED'].pop('DRAINING')}

    def compare():
        return comparison.compare(comparison.capture_reports(base), pressure=comparison.capture_reports(pressure))

    assert compare()['gaps'] == ['pressure:NO_ACTIVE_DISPATCH']
    activate(pressure)
    result = compare()
    assert not result['gaps']
    express = result['scenarios']['pressure']['lanes']['EXPRESS']
    assert express['outside_dispatch_window_files'] == express['other_pending_files'] == 2
    assert express['waiting_files'] == 0 and express['waiting_due_p95_s'] is None
    lanes['RESTORED'].update(lanes.pop('EXPRESS'))
    with pytest.raises(ValueError):
        compare()


def test_inactive_pressure_cannot_hide_express_occupancy_without_a_new_start(clock):
    base = capture.capture(main.engine)
    clock.elapsed += 10
    pressure = capture.capture(main.engine)
    pressure['dispatch']['lanes']['EXPRESS'] = dict(
        pressure['dispatch']['lanes']['RESTORED'], dispatches=0, first_dispatches=0, redispatches=0,
        wait_samples=0, p95_wait_s=None, max_wait_s=None, retry_returns=0)
    result = comparison.compare(comparison.capture_reports(base), pressure=comparison.capture_reports(pressure))
    assert not result['scenarios']['pressure']['express_dispatched']
    assert result['scenarios']['pressure']['lanes']['EXPRESS']['mean_busy_workers'] > 0
    assert result['gaps'] == ['pressure:NO_ACTIVE_DISPATCH']
    assert not result['changes_from_baseline']


def test_bad_pilot_does_not_hide_independent_pressure_measurements(clock):
    base = capture.capture(main.engine)
    clock.elapsed += 10
    pilot = capture.capture(main.engine)
    clock.elapsed += 10
    pressure = capture.capture(main.engine)
    result = comparison.compare(comparison.capture_reports(base),
                                pilot=comparison.capture_reports(pilot),
                                pressure=comparison.capture_reports(pressure))
    assert result['status'] == 'INCOMPLETE'
    assert set(result['changes_from_baseline']) == {'pressure'}
    assert result['minimum_slack_change_seconds'] == {'pressure': 0}
    with pytest.raises(ValueError, match='different control coverage'):
        comparison.compare(comparison.capture_reports(base), pressure=scenario(2))


def test_single_capture_cli_to_offline_comparison(clock, tmp_path, capsys):
    for label, minimum in [('baseline', 30), ('pressure', -10)]:
        clock.minimum = minimum
        assert capture.run([]) == 0
        raw = capsys.readouterr().out
        (tmp_path/label).write_text(raw)
        data = json.loads(raw)
        assert data['pilot_authorized'] is False
        assert data['shadow']['polls'] == 121
        assert data['shadow']['poll_read_timing']['max_s'] == 0
        clock.elapsed += 10
    assert clock.snapshots == [302.5, 917.5]
    assert clock.polls[:121] == [2.5 + offset for offset in range(0, 601, 5)]
    assert len(clock.history) == 4 and clock.history[0][1:] == clock.history[1][1:]
    assert comparison.run(['--baseline', str(tmp_path/'baseline'), '--pressure', str(tmp_path/'pressure')]) == 0
    result = json.loads(capsys.readouterr().out)
    assert result['minimum_slack_change_seconds'] == {'pressure': -40}
    assert result['scenarios']['pressure']['backlog_offset_s'] == 302.5
    assert result['pilot_authorized'] is False


def test_refresh_recovers_timeout_without_resampling(clock, monkeypatch, capsys):
    def timeout(*args):
        raise SQLAlchemyError('private-error')

    with monkeypatch.context() as scoped:
        scoped.setattr(capture.evidence, 'measure_dispatches', timeout)
        assert capture.run([]) == 1
    out = capsys.readouterr()
    assert 'private' not in out.err + out.out
    data = json.loads(out.out)
    assert data['dispatch'] is None
    with pytest.raises((TypeError, ValueError)):
        comparison.capture_reports(data)
    feed(monkeypatch, out.out.encode())
    clock.elapsed += 600
    assert capture.run(['--refresh']) == 0
    updated = json.loads(capsys.readouterr().out)
    assert len(clock.snapshots) == 1 and len(clock.polls) == 121
    assert clock.history[0][1:] == clock.history[-1][1:]
    assert updated['dispatch']['status'] == 'OBSERVED'
    for key in ('shadow', 'backlog', 'start', 'end'):
        assert updated[key] == data[key]


def test_review_distinguishes_live_gaps_from_open_history(clock):
    data = capture.capture(main.engine)
    data['dispatch']['status'] = 'PARTIAL'
    assert '--refresh' in capture.review(data)
    data['shadow']['diagnostics']['restore_slack']['unavailable_polls'] = 1
    assert 'observer gaps' in capture.review(data)
    data['backlog']['status'] = 'OBJECT_LIMIT'
    assert 'new observation' in capture.review(data)


def test_capture_compares_with_optional_diagnostics(clock, tmp_path, capsys):
    from test_express_panel_comparison import bundle

    args = []
    for hour, label in [(1, 'baseline'), (2, 'pressure')]:
        clock.elapsed = (hour - 1) * 3600
        path = tmp_path/label
        path.write_text(json.dumps(capture.capture(main.engine)))
        args.extend(['--'+label, str(path), '--'+label+'-bundle', str(bundle(tmp_path, hour))])
    # The synthetic HTTP 500 at second 600 falls inside a 605 s capture.
    assert comparison.run(args) == 1
    result = json.loads(capsys.readouterr().out)
    assert result['scenarios']['baseline']['http']['panels']['transfer-queue']['errors'] == 1
    assert result['panel_p95_change_ms']['pressure']['transfer-queue'] is None


@pytest.mark.parametrize('key,value', [
    ('pilot_authorized', True), ('format', 'other'), ('start', '2026-12-25T00:00:00Z'),
    ('backlog.wave_id', 1), ('backlog.boot_id', 'private-boot'),
    ('backlog.captured_at', '2026-12-26T00:00:00Z'), ('shadow.build_revision', 'b'*40),
    ('backlog.captured_at', '2026-12-25T01:03:00Z'),
    ('shadow.mode', 'LIVE'), ('shadow.polls', 120), ('dispatch.start', '2026-12-25T00:00:00Z'),
    ('delivery.pilot_authorized', True),
    ('shadow.scenario_controls.before.active_dispatch_revision', True),
    ('shadow.express_grants.start.dispatch.revision', False),
    ('shadow.express_pilot_switch.start', 0),
    ('shadow.scenario_controls.after.grants.multipart_reserved', 'private'),
    ('shadow.scenario_controls.after.grants.previous_dispatch_held', False),
])
def test_invalid_input_never_triggers_historical_reads(clock, key, value, monkeypatch, tmp_path, capsys):
    data = capture.capture(main.engine)
    target = data
    *keys, name = key.split('.')
    for part in keys:
        target = target[part]
    target[name] = value
    raw = json.dumps(data).encode()
    feed(monkeypatch, raw)
    assert capture.run(['--refresh']) == 2 and len(clock.history) == 2
    path = tmp_path/'input'
    path.write_bytes(raw)
    assert comparison.run(['--baseline', str(path), '--pressure', str(path)]) == 2
    out = capsys.readouterr()
    assert not out.out and 'private' not in out.err


@pytest.mark.parametrize('raw', [b'null', b'{}', b'{"key":1,"key":2}', b' '*65537, b'private-error'])
def test_bad_refresh_is_not_a_new_capture(clock, monkeypatch, capsys, raw):
    feed(monkeypatch, raw)
    assert capture.run(['--refresh']) == 2
    assert not clock.polls and not clock.history
    out = capsys.readouterr()
    assert not out.out and 'private' not in out.err


def test_boot_change_aborts_before_history(clock, monkeypatch, capsys):
    ids = iter([runtime_context.boot_identity(), 'b'*8+'-1234-1234-1234-123456789abc'])
    monkeypatch.setattr(runtime_context, 'boot_identity', lambda: next(ids))
    assert capture.run([]) == 2 and not clock.history
    assert not capsys.readouterr().out


def test_late_observation_is_not_stretched_to_fit(clock, monkeypatch, capsys):
    sample = shadow.sample

    def late(*args, **kwargs):
        if len(clock.polls) == 120:
            clock.elapsed += 3
        return sample(*args, **kwargs)

    monkeypatch.setattr(shadow, 'sample', late)
    assert capture.run([]) == 2
    assert len(clock.polls) == 121 and not clock.history and not capsys.readouterr().out


def test_open_dispatch_refresh_uses_original_snapshot_on_postgres(session, reader, monkeypatch, capsys):
    if session.bind.dialect.name != 'postgresql':
        pytest.skip('Requires PostgreSQL read-only snapshots')
    monkeypatch.setattr(main, 'engine', session.bind)
    monkeypatch.setattr(comparison, 'CAPTURE_POLLS', 3)
    monkeypatch.setattr(comparison, 'CAPTURE_INTERVAL', 2)
    _, _, _, waiting = queued(session, 'private-waiting')
    _, _, _, active = queued(session, 'private-active')
    now = main.utcnow()
    active.created_at = now - timedelta(seconds=10)
    active.last_dispatched_at = now
    segment = main.TransferLaneSegment(queue_item_id=active.id, source_id=active.source_id,
        wave_id=active.wave_id, started_at=now)
    session.add(segment)
    session.commit()
    # Pin both edges to the simulated polls, not just the start. A slow
    # test host can otherwise put the real final read outside the artificial
    # two-second tolerance. The SQL reader still rejects unfinished windows.
    middle = main.utcnow()
    stamps = iter(middle + timedelta(seconds=i) for i in (-2, 0, 2))
    sample = shadow.sample

    def poll(*args, **kwargs):
        return dict(sample(*args, **kwargs), at=next(stamps))

    def capture_clock():
        yield middle - timedelta(seconds=3)  # before controls
        yield main.utcnow()  # wait until the real database window is closed
        yield middle + timedelta(seconds=3)  # after controls
        while True:
            yield main.utcnow()

    monkeypatch.setattr(capture, 'now', capture_clock().__next__)
    monkeypatch.setattr(shadow, 'sample', poll)
    monkeypatch.setattr(shadow, 'time', SimpleNamespace(monotonic=lambda: 0, sleep=lambda _: None))
    statements = []

    def record(conn, cursor, statement, *_):
        statements.append(' '.join(statement.lower().split()))

    event.listen(session.bind, 'before_cursor_execute', record)
    try:
        previous = capture.capture(session.bind)
        assert capture.review(previous)
    finally:
        event.remove(session.bind, 'before_cursor_execute', record)
    assert all(sql.startswith(('select ', 'set ', 'with ')) for sql in statements)
    assert sum(sql.endswith('repeatable read read only') for sql in statements) == 10
    raw = json.dumps(previous)
    assert 'private-' not in raw
    assert previous['shadow']['states'] == {'NO_CURRENT_POINT': 3}
    assert previous['dispatch']['status'] == 'PARTIAL'
    assert previous['backlog']['pending_files'] == previous['backlog']['previously_dispatched'] == 1
    segment.completed_at = main.utcnow()
    waiting.state = 'CANCELLED'
    session.commit()
    feed(monkeypatch, raw.encode())
    assert capture.run(['--refresh']) == 1  # No delivery or usable observer sample.
    result = json.loads(capsys.readouterr().out)
    assert result['dispatch']['status'] == 'OBSERVED'
    assert result['backlog'] == previous['backlog'] and result['shadow'] == previous['shadow']
    _, (start, end), summary = comparison.scenario(comparison.capture_reports(result))
    assert (end-start).total_seconds() == 6
    assert summary['controls'] == dict(state='INACTIVE', gaps=[])
    assert summary['lanes']['ORDINARY']['waiting_files'] == 1
    assert summary['restore_slack']['unavailable_polls'] == 3
    assert result['dispatch']['lanes']['ORDINARY']['busy_seconds'] == pytest.approx(
        (end - max(start, now)).total_seconds())
