from datetime import timedelta
from io import BytesIO
import json
import sys
from types import SimpleNamespace

import pytest
from sqlalchemy import event, select

from app import express_shadow as shadow, main, console_read_models as rm
from test_console_read_models import settle
from test_console_read_models_integration import fixture
from test_console_pipeline_statistics import pipeline_postgres
from test_cost_pricing_reads_postgres import pricing_postgres


def first_file_report(monkeypatch):
    monkeypatch.setattr(shadow, 'RAIJIN_BUILD_REVISION', 'a' * 40)
    monkeypatch.setattr(shadow, 'boot_identity', lambda: 'boot')
    return dict(local_checks_passed=True, reason='NEW', pilot_authorized=False,
                preparation_authorized=False, project_id=7, source_id=12,
                candidate_fingerprint='b' * 64, size_bytes=42_000_000_000,
                build_revision='a' * 40, boot_id='boot', captured_at=rm.now().isoformat())


@pytest.mark.parametrize('gate', ['PREPARATION_SCOPE', 'PREPARATION_OPERATOR_APPROVED',
                                  'PILOT_OPERATOR_APPROVED', 'APPROVED_BATCH', 'PILOT_ENABLED'])
def test_candidate_report_requires_an_observer_build_before_polling(monkeypatch, capsys, gate):
    from app import express_priority

    raw = json.dumps(first_file_report(monkeypatch)).encode()
    monkeypatch.setattr(sys, 'argv', ['shadow', '--explain', '--candidate-report'])
    monkeypatch.setattr(sys, 'stdin', SimpleNamespace(buffer=BytesIO(raw)))
    monkeypatch.setattr(express_priority, gate, 'private' if gate in ('PREPARATION_SCOPE', 'APPROVED_BATCH') else True)
    monkeypatch.setattr(shadow, 'collect', lambda *a, **kw: pytest.fail('unexpected poll'))
    with pytest.raises(SystemExit) as exc:
        shadow.main()
    out = capsys.readouterr()
    assert exc.value.code == 2 and not out.out and 'private' not in out.err


def inactive_grants(revision=0):
    return dict(preparation=dict(revision=revision, state='REVOKED' if revision else 'ABSENT'),
                dispatch=dict(revision=0, state='ABSENT'), multipart_reserved=False)


@pytest.mark.parametrize('first,last,polls', [
    (None, None, 0),
    (dict(inactive_grants(), multipart_reserved=True), None, 0),
    (dict(inactive_grants(), dispatch=dict(state='REVOKED', revision=2), previous_dispatch_held=True), None, 0),
    (dict(inactive_grants(), dispatch=dict(state='REVOKED', revision=2)), None, 0),
    (dict(inactive_grants(), multipart_reserved=None), None, 0),
    (inactive_grants(), dict(inactive_grants(), multipart_reserved=True), 1),
    (dict(inactive_grants(), dispatch=dict(state='UNREVOKED', revision=1)), None, 0),
    (dict(inactive_grants(), preparation=dict(state='UNREVOKED', revision=1)), None, 0),
    (inactive_grants(), None, 1),
    (inactive_grants(2), inactive_grants(4), 1),
])
def test_no_bound_report_on_uncertain_or_changed_grants(monkeypatch, capsys, first, last, polls):
    raw = json.dumps(first_file_report(monkeypatch)).encode()
    monkeypatch.setattr(sys, 'argv', ['shadow', '--explain', '--candidate-report'])
    monkeypatch.setattr(sys, 'stdin', SimpleNamespace(buffer=BytesIO(raw)))
    snapshots = iter((first, last))
    monkeypatch.setattr(shadow.express_grant_observation, 'observe', lambda _: next(snapshots))
    reads = []

    def sample(*args, **kwargs):
        reads.append(1)
        return dict(at=rm.now(), state='NO_CURRENT_POINT')

    monkeypatch.setattr(shadow, 'sample', sample)
    with pytest.raises(SystemExit) as exc:
        shadow.main()
    output = capsys.readouterr()
    assert exc.value.code == 2 and not output.out and 'express_grants' in output.err
    assert len(reads) == polls


def test_bound_observation_discards_report_if_approval_changes(monkeypatch, capsys):
    from app import express_priority

    monkeypatch.setattr(shadow.express_grant_observation, 'observe', lambda _: inactive_grants())
    raw = json.dumps(first_file_report(monkeypatch)).encode()
    monkeypatch.setattr(sys, 'argv', ['shadow', '--explain', '--candidate-report'])
    monkeypatch.setattr(sys, 'stdin', SimpleNamespace(buffer=BytesIO(raw)))

    def sample(*args, **kwargs):
        monkeypatch.setattr(express_priority, 'APPROVED_BATCH', 'private')
        return dict(at=rm.now(), state='NO_CURRENT_POINT')

    monkeypatch.setattr(shadow, 'sample', sample)
    with pytest.raises(SystemExit) as exc:
        shadow.main()
    out = capsys.readouterr()
    assert exc.value.code == 2 and not out.out and 'private' not in out.err


def test_first_file_cli_binds_only_checked_proposals(monkeypatch, capsys):
    monkeypatch.setattr(shadow.express_grant_observation, 'observe', lambda _: inactive_grants(2))
    report = first_file_report(monkeypatch)
    sizes = []

    def read(engine, *, explain, candidate_bytes):
        sizes.append(candidate_bytes)
        return dict(at=rm.now(), state='NO_CURRENT_POINT')

    monkeypatch.setattr(shadow, 'sample', read)
    for fingerprint in ('b' * 64, 'c' * 64, None):
        report['candidate_fingerprint'] = fingerprint
        args = ['--candidate-report'] if fingerprint else ['--candidate-bytes', str(report['size_bytes'])]
        monkeypatch.setattr(sys, 'argv', ['shadow', '--explain', *args])
        monkeypatch.setattr(sys, 'stdin', SimpleNamespace(buffer=BytesIO(json.dumps(report).encode())))
        shadow.main()
        out = capsys.readouterr().out
        candidate = json.loads(out)['diagnostics']['candidate_file']
        assert candidate['size_bytes'] == report['size_bytes']
        if fingerprint:
            assert fingerprint not in out
            assert candidate['observation_tag'] == shadow.observation_tag(fingerprint, report['size_bytes'])
        else:
            assert 'observation_tag' not in candidate
    assert sizes == [report['size_bytes']] * 3
    assert shadow.observation_tag('b'*64, sizes[0]) != shadow.observation_tag('c'*64, sizes[0])


@pytest.mark.parametrize('change', [
    dict(local_checks_passed=False), dict(reason='SOURCE_MISMATCH'), dict(candidate_fingerprint='private'),
    dict(boot_id='other'), dict(build_revision='c'*40), dict(captured_at='2999-01-01T00:00:00Z'),
    dict(size_bytes=True), dict(size_bytes=1), dict(pilot_authorized=True), 'duplicate', 'oversized',
])
def test_first_file_cli_rejects_invalid_input_before_polling(monkeypatch, capsys, change):
    report = first_file_report(monkeypatch)
    raw = json.dumps(dict(report, **change) if isinstance(change, dict) else report).encode()
    if change == 'duplicate':
        raw = b'{"reason":"private",' + raw[1:]
    if change == 'oversized':
        raw += b' ' * 16384
    monkeypatch.setattr(sys, 'argv', ['shadow', '--explain', '--candidate-report'])
    monkeypatch.setattr(sys, 'stdin', SimpleNamespace(buffer=BytesIO(raw)))
    monkeypatch.setattr(shadow, 'collect', lambda *a, **kw: pytest.fail('unexpected poll'))
    with pytest.raises(SystemExit) as exc:
        shadow.main()
    out = capsys.readouterr()
    assert exc.value.code == 2 and not out.out
    assert 'private' not in out.err and report['candidate_fingerprint'] not in out.err


@pytest.mark.parametrize('change', [
    dict(boot_id='previous'), dict(build_revision='c'*40), dict(unstarted_checked=False),
    dict(preparation_authorized=True), dict(pilot_authorized=True), dict(first_file_checked=False),
    dict(scope_fingerprint=None), dict(observation_tag='private'), dict(max_bytes=50_000_000_001),
    dict(job_id=True), dict(objects=2), dict(waves=2), dict(all_objects_multipart=False),
    dict(max_objects=True), dict(below_multipart_bytes=1), dict(direct_copy_limit_bytes=1),
    dict(scope_matches=False), dict(scope_format=True), dict(captured_at='2999-01-01T00:00:00Z'),
    'preparation', 'transfer',
])
def test_prepared_scope_rejects_unverified_input_before_polling(monkeypatch, change, capsys):
    from app import express_priority

    monkeypatch.setattr(shadow, 'RAIJIN_BUILD_REVISION', 'a'*40)
    monkeypatch.setattr(shadow, 'boot_identity', lambda: 'boot')
    report = dict(build_revision='a'*40, boot_id='boot', captured_at=rm.now().isoformat(),
        project_id=7, source_id=12, job_id=13, reason='MATCH', scope_matches=True,
        scope_fingerprint='f'*64, observation_tag='c'*64, unstarted_checked=True,
        pilot_authorized=False, preparation_authorized=False, first_file_checked=True,
        all_objects_multipart=True, scope_format=1, objects=1, waves=1, max_objects=1,
        bytes=50_000_000_000, max_bytes=50_000_000_000,
        below_multipart_objects=0, below_multipart_bytes=0,
        direct_copy_limit_bytes=shadow.raiju_multipart.DIRECT_SHA_LIMIT)
    if change == 'preparation':
        monkeypatch.setattr(express_priority, 'PREPARATION_OPERATOR_APPROVED', True)
    elif change == 'transfer':
        monkeypatch.setattr(express_priority, 'APPROVED_BATCH', object())
    else:
        report.update(change)
    monkeypatch.setattr(sys, 'argv', ['shadow', '--explain', '--prepared-scope'])
    monkeypatch.setattr(sys, 'stdin', SimpleNamespace(buffer=BytesIO(json.dumps(report).encode())))
    monkeypatch.setattr(shadow, 'collect', lambda *a, **kw: pytest.fail('unexpected poll'))
    with pytest.raises(SystemExit) as exc:
        shadow.main()
    out = capsys.readouterr()
    assert exc.value.code == 2 and not out.out and 'private' not in out.err


def test_critical_window_reports_only_reconciled_aggregate_costs():
    from test_restore_slack import NOW, forecast, sample

    # 72 Mbps after the safety factor: backlog fits in 8s, but the
    # additional 18 MB uses the last 2s. Equality is already at risk.
    budget = shadow.slack.observe(forecast((10, 72_000_000)), [sample(0), sample(20), sample(40)],
                                  NOW, occupied_bytes=18_000_000)
    budget['occupancy'] = dict(additional_bytes=18_000_000, batches={'private': 42})

    def read():
        return shadow.critical_window(budget, NOW, NOW, budget['valid_until'], NOW + timedelta(seconds=3))

    assert budget['reason'] == 'AT_RISK'
    window = read()
    assert window['cost_inputs'] == dict(additional_occupied_bytes=18_000_000, margin_seconds=3600)
    assert 'private' not in json.dumps(window)
    for missing in (None, {}, dict(additional_bytes=True), dict(additional_bytes=0)):
        budget['occupancy'] = missing
        assert 'cost_inputs' not in read()
        assert read()['slack_seconds'] == 0


def test_partial_window_is_counted_only_on_stable_polls_without_summing_bytes():
    from test_express_multipart_shadow import point, NOW, FILE
    assert shadow.candidate_parts(point(), NOW, FILE, 64) == 4
    assert shadow.candidate_parts(point(), NOW, FILE, None) is None
    assert shadow.candidate_parts(point(slack=1), NOW, FILE, 64) == 0
    rows = [dict(at=NOW+timedelta(seconds=i*5), state=state, candidate_parts=parts,
                 candidate_file_result='INSUFFICIENT_SLACK')
            for i, (state, parts) in enumerate([
                ('STABLE', 4), ('STABLE', 0), ('STABLE', None), ('RECOVERING', 4)])]
    data = shadow.summarize(rows, explain=True, candidate_bytes=FILE)['diagnostics']
    assert data['new_upload_simulation'] == dict(checkpoint_guard_seconds=5,
        stable_polls_by_part_count={'4':1, '0':1, 'unknown':1}, partial_only_polls=1,
        ending_window=dict(parts=None, configured_part_mib=None, polls=0, seconds=0, distinct_measurements=0))


def test_multipart_ending_fit_requires_continuity_and_same_part_geometry():
    from test_express_multipart_shadow import NOW, FILE
    rows = []

    def add(at, basis, parts, mib=64, state='STABLE'):
        rows.append(dict(at=NOW+timedelta(seconds=at), state=state, basis=NOW+timedelta(seconds=basis),
                         candidate_parts=parts, configured_part_mib=mib, candidate_file_result='INSUFFICIENT_SLACK'))
        summary = shadow.summarize(rows, explain=True, candidate_bytes=FILE)['diagnostics']
        return summary['new_upload_simulation']['ending_window']

    assert add(0, 0, 4)['polls'] == 1
    assert add(5, 0, 3)['distinct_measurements'] == 1
    assert add(10, 9, 1) == dict(parts=1, configured_part_mib=64, polls=3, seconds=10, distinct_measurements=2)
    assert add(15, 9, 2, 128)['polls'] == 1
    assert add(35, 34, 2, 128)['polls'] == 1
    assert add(40, 34, 0, 128) == dict(parts=0, configured_part_mib=128, polls=0, seconds=0, distinct_measurements=0)
    assert add(45, 44, 1)['polls'] == 1
    assert add(50, 44, None, None)['parts'] is None
    assert add(55, 54, 2)['polls'] == 1
    assert add(60, 54, 2, state='RECOVERING')['parts'] is None
    assert add(65, 64, 2)['polls'] == 1


@pytest.mark.parametrize('gap,stable,whole,parts', [
    ('overlap', 2, 2, 2),
    ('expiry', 1, 1, 1),
    ('checkpoint', 2, 2, 1),
    ('file', 2, 1, 2),
    ('regression', 1, 1, 1),
    ('corrected', 1, 1, 1),
    ('disjoint', 1, 1, 1),
    ('generation', 1, 1, 1),
    ('failure', 1, 1, 1),
])
def test_two_positive_polls_cannot_bridge_a_lost_opportunity(gap, stable, whole, parts):
    from test_express_multipart_shadow import NOW, FILE

    def row(at, observed, measured):
        return dict(at=at, point=observed, basis=measured, state='STABLE',
                    valid_until=measured+shadow.slack.TTL,
                    candidate_parts=1, configured_part_mib=64, candidate_file_result='WOULD_FIT',
                    reference_file_result='WOULD_FIT', candidate_file_margin_seconds=12,
                    part_issue_before=at+timedelta(seconds=8))

    transition = NOW+timedelta(seconds=4)
    first = row(NOW, NOW, NOW-timedelta(seconds=10))
    second = row(NOW+timedelta(seconds=5), transition, transition)
    first['_series'] = second['_series'] = ('tenant', 'initial', None, 0)
    first['_sample_basis'] = [[3, 'c', 90], [2, 'b', 85], [1, 'a', 80]]
    second['_sample_basis'] = [[4, 'd', 95], [3, 'c', 90], [2, 'b', 85]]
    if gap == 'corrected':
        second['_sample_basis'][2][2] = 84
    if gap == 'disjoint':
        second['_sample_basis'] = [[6, 'f', 95], [5, 'e', 90], [4, 'd', 85]]
    if gap == 'generation':
        second['_series'] = ('tenant', 'rebuilt', None, 0)
    if gap == 'failure':
        second['_series'] = ('tenant', 'initial', 42, 0)
    if gap == 'expiry':
        first['valid_until'] = transition
    if gap == 'checkpoint':
        first['part_issue_before'] = transition
    if gap == 'file':
        first['candidate_file_margin_seconds'] = 3
    if gap == 'regression':
        second['basis'] = first['basis']-timedelta(seconds=1)
    data = shadow.summarize([first, second], explain=True, candidate_bytes=FILE)['diagnostics']
    assert data['ending_stable_run_polls'] == stable
    assert data['interrupted_poll_gaps'] == 0
    assert data['candidate_file']['ending_fit']['distinct_measurements'] == whole
    assert data['new_upload_simulation']['ending_window']['polls'] == parts


def test_first_visibility_does_not_count_old_points_or_repeat_inputs():
    start = rm.now()
    def observation(at, stamp, basis):
        return dict(at=start+timedelta(seconds=at), point=start+timedelta(seconds=stamp),
                    basis=start+timedelta(seconds=basis), state='RECOVERING')
    records = [observation(0, -1, -2), observation(5, -1, -2),
               observation(10, 9, 6), observation(15, 14, 6),
               observation(30, 29, 28)]
    assert shadow.summarize(records[:2])['first_seen_p95_s'] is None
    report = shadow.summarize(records)
    assert report['observed_inputs'] == 2 and report['distinct_points'] == 4
    assert report['first_seen_p95_s'] == 4
    assert 'diagnostics' not in report


def test_expired_budget_requires_a_prior_read_of_newer_input_for_the_same_publication():
    start = rm.now()

    def poll(second, *, generation=1, newer=True, point=0, latest=20):
        at = start + timedelta(seconds=second)
        return dict(at=at, state='EXPIRED' if second >= 30 else 'AT_RISK',
                    reason='AT_RISK', input_newer_than_point=newer,
                    latest=start + timedelta(seconds=latest), _budget_key=(generation, point))

    def count(*rows):
        report = shadow.summarize(rows, explain=True)['diagnostics']
        return report['expired_with_newer_input_seen_before_expiry']

    assert count(poll(30), poll(35)) == 0
    assert count(poll(25), poll(30), poll(35)) == 2
    assert count(poll(25, newer=False), poll(30)) == 0
    assert count(poll(25), poll(30, newer=False)) == 0
    assert count(poll(25), poll(30, point=1)) == 0
    assert count(poll(25), poll(30, generation=2)) == 0
    assert count(poll(25), poll(30, latest=28)) == 0
    assert count(poll(15), poll(30)) == 0  # Future-dated input.


def test_first_seen_splits_delay_only_for_chronologically_valid_first_reads():
    start = rm.now()

    def observation(at, stamp=None, basis=None):
        ts = lambda seconds: start + timedelta(seconds=seconds) if seconds is not None else None
        return dict(at=ts(at), point=ts(stamp), basis=ts(basis), state='RECOVERING')

    records = [observation(0, -1, -2), observation(4, 5, 1), observation(6, None, 2),
               observation(10, 9, 1), observation(20, 13, 12),
               observation(24, 24, 12), observation(30, 25, 27)]
    empty = shadow.summarize(records[:3], explain=True)['diagnostics']['first_seen_timing']
    assert empty == dict(samples=0, sample_to_computed_p95_s=None, sample_to_computed_max_s=None,
                         computed_to_first_read_p95_s=None, computed_to_first_read_max_s=None)
    report = shadow.summarize(records, explain=True)
    assert report['first_seen_p95_s'] == 9
    assert report['diagnostics']['first_seen_timing'] == dict(
        samples=2, sample_to_computed_p95_s=8, sample_to_computed_max_s=8,
        computed_to_first_read_p95_s=7, computed_to_first_read_max_s=7)


def test_collector_reports_the_running_build_revision(monkeypatch):
    monkeypatch.setattr(shadow, 'RAIJIN_BUILD_REVISION', 'a'*40)
    monkeypatch.setattr(shadow, 'boot_identity', lambda: '12345678-1234-4567-89ab-123456789abc')
    monkeypatch.setattr(shadow, 'sample', lambda *args, **kwargs: dict(at=rm.now(), state='NO_ESTIMATE'))
    assert shadow.collect(None, 1, 5)['build_revision'] == 'a'*40
    assert shadow.collect(None, 1, 5)['boot_id'] == '12345678-1234-4567-89ab-123456789abc'


def test_observer_samples_its_own_pilot_switch_at_capture_edges(monkeypatch):
    from app import express_priority
    monkeypatch.setattr(express_priority, 'PILOT_ENABLED', False)

    def sample(*args, **kwargs):
        monkeypatch.setattr(express_priority, 'PILOT_ENABLED', True)
        return dict(at=rm.now(), state='NO_ESTIMATE')

    monkeypatch.setattr(shadow, 'sample', sample)
    report = shadow.collect(None, 1, 5)
    assert report['express_pilot_switch'] == {'start': False, 'end': True}
    assert report['mode'] == 'OBSERVE_ONLY'


def test_preparation_evidence_never_reports_a_scope_or_transfer_approval(monkeypatch):
    from app import express_priority
    monkeypatch.setattr(express_priority, 'PREPARATION_SCOPE', 'private-route')
    monkeypatch.setattr(express_priority, 'PREPARATION_OPERATOR_APPROVED', True)
    def sample(*args, **kwargs):
        monkeypatch.setattr(express_priority, 'PREPARATION_OPERATOR_APPROVED', False)
        return dict(at=rm.now(), state='NO_ESTIMATE')
    monkeypatch.setattr(shadow, 'sample', sample)
    report = shadow.collect(None, 1, 5)
    assert report['express_preparation_switch'] == {'start': True, 'end': False}
    assert report['express_pilot_switch'] == {'start': False, 'end': False}
    assert 'private-route' not in str(report)


def test_observer_counts_query_time_without_catch_up_bursts(monkeypatch):
    stamp = rm.now()
    current = 0
    starts = []
    durations = iter((2, 6, 1, 0))

    def sleep(seconds):
        nonlocal current
        current += seconds

    def sample(*args, **kwargs):
        nonlocal current
        starts.append(current)
        row = dict(at=stamp+timedelta(seconds=current), state='READ_ERROR')
        current += next(durations)
        return row

    monkeypatch.setattr(shadow.time, 'monotonic', lambda: current)
    monkeypatch.setattr(shadow.time, 'sleep', sleep)
    monkeypatch.setattr(shadow, 'sample', sample)
    report = shadow.collect(None, 4, 5, explain=True)
    assert starts == [0, 5, 16, 21]
    assert report['polls'] == 4
    assert report['diagnostics']['interrupted_poll_gaps'] == 1
    assert report['diagnostics']['max_poll_gap_seconds'] == 11
    assert report['poll_read_timing'] == dict(interval_s=5, samples=4, p95_s=6, max_s=6, overruns=1)


@pytest.mark.parametrize('first_read', [0.066, 6])
def test_observer_covers_ten_minutes_from_first_result_without_padding_timestamps(monkeypatch, first_read):
    origin = rm.now()
    elapsed = 0
    observations = []
    grant_reads = []

    def advance(seconds):
        nonlocal elapsed
        elapsed += seconds

    def sample(*args, **kwargs):
        advance(0.004 if observations else first_read)
        observations.append(origin + timedelta(seconds=elapsed))
        return dict(at=observations[-1], state='AT_RISK')

    def controls(_):
        grant_reads.append(len(observations))
        advance(0.2)
        return inactive_grants()

    monkeypatch.setattr(shadow.express_grant_observation, 'observe', controls)
    monkeypatch.setattr(shadow.time, 'monotonic', lambda: elapsed)
    monkeypatch.setattr(shadow.time, 'sleep', advance)
    monkeypatch.setattr(shadow, 'sample', sample)
    report = shadow.collect(None, 121, 5, explain=True)
    assert grant_reads == [0, 121]
    assert report['poll_read_timing']['max_s'] == pytest.approx(first_read)
    assert report['polls'] == len(observations) == 121
    assert report['start'] == observations[0].isoformat()
    assert report['end'] == observations[-1].isoformat()
    assert timedelta(minutes=10) <= observations[-1] - observations[0] < timedelta(seconds=601)
    assert report['poll_read_timing']['overruns'] == int(first_read >= 5)
    assert report['diagnostics']['interrupted_poll_gaps'] == 0


def test_explain_distinguishes_sustained_stability_from_isolated_polls():
    start = rm.now()
    states = ('STABLE', 'AT_RISK', 'STABLE', 'STABLE', 'STABLE', 'RECOVERING', 'STABLE')
    rows = [dict(at=start+timedelta(seconds=5*i), state=state) for i, state in enumerate(states)]
    diagnostics = shadow.summarize(rows, explain=True)['diagnostics']
    assert diagnostics['longest_sampled_stable_run_seconds'] == 10
    assert diagnostics['ending_stable_run_polls'] == 1

    interrupted = [dict(at=start+timedelta(seconds=i), state='STABLE') for i in (0, 5, 60, 65)]
    diagnostics = shadow.summarize(interrupted, explain=True, interval=5)['diagnostics']
    assert diagnostics['longest_sampled_stable_run_seconds'] == 5
    assert diagnostics['ending_stable_run_polls'] == 2
    assert diagnostics['interrupted_poll_gaps'] == 1 and diagnostics['max_poll_gap_seconds'] == 55


def test_reference_fit_streak_ends_on_inadequate_slack_or_poll_gap():
    start = rm.now()
    rows = [dict(at=start+timedelta(seconds=at), state='STABLE', reference_file_result=result)
            for at, result in [(0, 'WOULD_FIT'), (5, 'INSUFFICIENT_SLACK'), (10, 'WOULD_FIT'),
                               (15, 'WOULD_FIT'), (40, 'WOULD_FIT')]]
    report = shadow.summarize(rows, explain=True)['diagnostics']
    assert report['longest_sampled_stable_run_seconds'] == 15
    assert report['reference_file']['longest_sampled_fit_run_seconds'] == 5
    for row in rows:
        row['basis'] = start
        row['point'] = row['at']
    report = shadow.summarize(rows, explain=True)['diagnostics']['reference_file']
    assert report['max_distinct_measurements_in_fit_run'] == 1
    rows[3]['basis'] += timedelta(seconds=1)
    report = shadow.summarize(rows, explain=True)['diagnostics']['reference_file']
    assert report['max_distinct_measurements_in_fit_run'] == 2


def test_candidate_end_does_not_reuse_an_earlier_fit():
    start = rm.now()
    rows = [dict(at=start+timedelta(seconds=i*5), point=start+timedelta(seconds=i*5),
                 basis=start+timedelta(seconds=i),
                 state='STABLE', candidate_file_result='WOULD_FIT') for i in range(3)]
    def fit():
        return shadow.summarize(rows, explain=True, candidate_bytes=123)['diagnostics']['candidate_file']
    assert fit()['ending_fit'] == dict(fits=True, seconds=10, distinct_measurements=3)
    rows.append(dict(at=start+timedelta(seconds=15), state='AT_RISK'))
    assert fit()['longest_sampled_fit_run_seconds'] == 10
    assert fit()['ending_fit'] == dict(fits=False, seconds=0, distinct_measurements=0)


@pytest.mark.parametrize('backend', ['fixture', 'pipeline_postgres'])
def test_observe_persisted_grants_even_without_a_current_budget(request, backend, monkeypatch):
    from app.express_authorization import grants
    from app.express_dispatch_control import dispatch_control
    from app.express_grant_observation import observe

    engine, factory, _, _ = request.getfixturevalue(backend)
    now = main.utcnow()
    expired = now - timedelta(hours=1)
    with factory.begin() as db:
        common = dict(id=1, revision=1, source_id=34, build='b'*40, fingerprint='f'*64, expires_at=expired)
        db.execute(grants.insert().values(**common, proposal='private-key'))
        db.execute(dispatch_control.insert().values(**common, job_id=2, boot='private-boot',
            generation=2, candidate='a'*64, issued_at=expired-timedelta(hours=1)))

    def poll(*args, **kwargs):
        with factory.begin() as db:
            db.execute(grants.update().values(proposal=None, revision=2))
            db.execute(dispatch_control.update().values(revoked_at=now, revision=2))
        return dict(at=now, state='NO_CURRENT_POINT')

    monkeypatch.setattr(shadow, 'sample', poll)
    report = shadow.collect(engine, 1, 5, explain=True)
    assert report['states'] == {'NO_CURRENT_POINT': 1}
    for edge, state, revision in [('start', 'UNREVOKED', 1), ('end', 'REVOKED', 2)]:
        point = dict(state=state, revision=revision)
        expected = dict(preparation=point, dispatch=point, multipart_reserved=False)
        if state == 'REVOKED':
            expected['previous_dispatch_held'] = True  # No matching job membership.
        assert report['express_grants'][edge] == expected
    for stamp in (now+timedelta(hours=2), now-timedelta(hours=4)):
        with factory.begin() as db:
            db.execute(dispatch_control.update().values(revoked_at=stamp))
        assert observe(engine)['dispatch'] == dict(state='UNCONFIRMED', revision=2)


@pytest.mark.parametrize('backend', ['fixture', 'pipeline_postgres'])
def test_expired_reservation_blocks_bound_observation_without_active_grants(request, backend, monkeypatch):
    from app.express_window_reservation import reservation

    engine, factory, _, _ = request.getfixturevalue(backend)
    now = rm.now()
    with factory.begin() as db:
        db.execute(reservation.insert().values(id=1, token='private-token', item_id=721,
            lease_token='private-lease', part_count=0, reserved_bytes=0, valid_until=now-timedelta(hours=1)))
    with pytest.raises(shadow.express_grant_observation.GrantConflict):
        shadow.collect(engine, 1, 5, bound=True)
    monkeypatch.setattr(shadow, 'sample', lambda *a, **kw: dict(at=now, state='NO_CURRENT_POINT'))
    report = shadow.collect(engine, 1, 5)
    held = dict(inactive_grants(), multipart_reserved=True)
    assert report['express_grants'] == dict(start=held, end=held)
    with factory() as db:
        assert shadow.express_grant_observation.bundle_snapshot(db) == held
        assert db.scalar(select(reservation.c.token)) == 'private-token'


def test_control_read_failure_is_not_proof_of_absence():
    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session
    from app.express_grant_observation import bundle_snapshot, observe

    engine = create_engine('sqlite://')
    assert observe(engine) is None
    with Session(engine) as session:
        assert bundle_snapshot(session) is None
        assert session.scalar(select(1)) == 1


@pytest.mark.parametrize('backend', ['fixture', 'pipeline_postgres'])
def test_observe_without_changing_dispatch(request, backend, monkeypatch):
    engine, factory, _, _ = request.getfixturevalue(backend)
    now = rm.now() + timedelta(seconds=1)
    monkeypatch.setattr(rm, 'now', lambda: now)
    with factory.begin() as db:
        db.add_all(main.RuntimeLaneMeasurement(observed_at=now-timedelta(seconds=age),
                   aggregate_mbps=900, active_workers=2) for age in (40,20,0))
    settle(engine)
    queries = []
    def record(conn, cursor, sql, *args):
        queries.append(' '.join(sql.lower().split()))
    event.listen(engine, 'before_cursor_execute', record)
    try:
        report = shadow.collect(engine, 1, 5, explain=True, candidate_bytes=123)
    finally:
        event.remove(engine, 'before_cursor_execute', record)
    assert report['states'] == {'RECOVERING': 1}
    assert report['diagnostics']['worst_at_risk_window'] is None
    assert report['diagnostics']['restore_slack'] == dict(
        measured_polls=0, no_deadline_polls=1, unavailable_polls=0,
        nonpositive_polls=0, minimum_seconds=None, minimum_at=None)
    assert report['diagnostics']['candidate_file']['stable_poll_results'] == {}
    assert 'sample_basis' not in json.dumps(report)
    absent = dict(state='ABSENT', revision=0)
    controls = dict(preparation=absent, dispatch=absent, multipart_reserved=False)
    assert report['express_grants'] == dict(start=controls, end=controls)
    reads = [q for q in queries if q.startswith('select ')]
    assert len(reads) == 4
    assert all('express_multipart_window_reservations' in q for q in (reads[0], reads[-1]))
    assert all('express_preparation_control' in q and 'express_dispatch_control' in q
               for q in (reads[0], reads[-1]))
    assert all(q.startswith(('select ', 'set ')) for q in queries)
    # Only the initial/final grant checks may inspect the unique prior
    # dispatch object. Repeated observation must never read inventory.
    assert all('from objects' not in q and 'from transfer_queue_items' not in q for q in reads[1:-1])
    assert all('from objects' in q and 'objects.id = (select' in q and
               'express_dispatch_control.revoked_at is not null' in q for q in (reads[0], reads[-1]))
    if backend == 'pipeline_postgres':
        assert 'read only' in queries[0]
    now += timedelta(seconds=1)
    with factory.begin() as db:
        db.add(main.RuntimeLaneMeasurement(observed_at=now, aggregate_mbps=900, active_workers=2))
    assert shadow.sample(engine)['state'] == 'NEW_INPUT'
    settle(engine)
    assert shadow.sample(engine)['state'] == 'STABLE'
    stable = shadow.sample(engine, explain=True)
    assert stable['reference_file_result'] == 'WOULD_FIT'
    assert shadow.summarize([stable], explain=True)['diagnostics']['reference_file'] == dict(
        size_bytes=50_000_000_000, stable_poll_results={'WOULD_FIT': 1}, worst_margin_seconds=None,
        longest_sampled_fit_run_seconds=0, max_distinct_measurements_in_fit_run=1)
    candidate = shadow.sample(engine, explain=True, candidate_bytes=123)
    assert candidate['candidate_file_result'] == 'WOULD_FIT'
    pair = shadow.summarize([candidate], explain=True, candidate_bytes=123)['diagnostics']
    assert pair['candidate_file']['size_bytes'] == 123
    assert 'new_upload_simulation' not in pair
    simulated = shadow.sample(engine, explain=True, candidate_bytes=50_000_000_000)
    assert simulated['candidate_parts'] == 4
    assert simulated['configured_part_mib'] == 64
    assert simulated['valid_until'] == now + shadow.slack.TTL
    # One 64 MiB part costs one second at 810 Mbps, plus the checkpoint guard.
    assert simulated['part_issue_before'] == simulated['valid_until'] - timedelta(
        seconds=1 + shadow.DISPATCH_CHECKPOINT_GUARD_SECONDS)
    assert pair['reference_file']['size_bytes'] == 50_000_000_000
    with factory.begin() as db:
        original_limit = db.get(main.RuntimeSettings, 1).max_throughput_mbps
        db.get(main.RuntimeSettings, 1).max_throughput_mbps = 100
    blocked = shadow.sample(engine, explain=True)
    assert blocked['state'] == 'NO_ESTIMATE' and 'reference_file_result' not in blocked
    assert shadow.summarize([blocked], explain=True)['diagnostics']['no_estimate_reasons'] == {
        'BANDWIDTH_LIMIT_CHANGED': 1,
    }
    # The settings write alone must republish, without advancing the
    # physical measurement or counting it as another confirmation.
    now += timedelta(seconds=1)
    settle(engine)
    recovering = shadow.sample(engine, explain=True)
    assert recovering['state'] == 'RECOVERING'
    assert recovering['basis'] == stable['basis'] and recovering['point'] > stable['point']
    now += timedelta(seconds=1)
    with factory.begin() as db:
        db.add(main.RuntimeLaneMeasurement(observed_at=now, aggregate_mbps=100, active_workers=2))
    settle(engine)
    after = shadow.sample(engine, explain=True, candidate_bytes=50_000_000_000)
    assert after['state'] == 'STABLE'
    # A slow observer missed the recovery poll after a bandwidth cap change.
    report = shadow.summarize([simulated, after], explain=True, candidate_bytes=50_000_000_000)
    assert report['states'] == {'STABLE': 2}
    assert 'sample_basis' not in json.dumps(report)
    diagnostic = report['diagnostics']
    assert diagnostic['ending_stable_run_polls'] == 1
    assert diagnostic['candidate_file']['ending_fit']['distinct_measurements'] == 1
    assert diagnostic['new_upload_simulation']['ending_window']['polls'] == 1
    with factory.begin() as db:
        db.get(main.RuntimeSettings, 1).max_throughput_mbps = original_limit
    assert shadow.sample(engine, explain=True)['reason'] == 'BANDWIDTH_LIMIT_CHANGED'
    now += timedelta(seconds=30)
    assert shadow.sample(engine)['state'] == 'EXPIRED'
    now -= timedelta(seconds=30)
    with factory.begin() as db:
        db.get(main.RuntimeSettings, 1).max_throughput_mbps = 100
    snapshots = rm.snapshots
    target = (snapshots.c.scope_type == shadow.slack.SCOPE) & (snapshots.c.scope_id == 0)
    with engine.connect() as conn:
        budget = json.loads(conn.scalar(select(snapshots.c.payload_json).where(target)))
    for invalid in (dict(conservative_mbps=0), dict(windows=[dict(slack_seconds=-60)]),
                    dict(healthy_samples=True), dict(healthy_samples=1, sample_at=(now-timedelta(seconds=1)).isoformat())):
        with engine.begin() as conn:
            conn.execute(snapshots.update().where(target).values(payload_json=json.dumps(dict(budget, **invalid))))
        for explain in (False, True):
            assert shadow.sample(engine, explain=explain)['state'] == 'INVALID_POINT'


def test_explain_captures_worst_current_window_and_separates_expired_points(fixture, monkeypatch):
    engine, factory, _, _ = fixture
    now = rm.now() + timedelta(seconds=1)
    monkeypatch.setattr(rm, 'now', lambda: now)
    with factory.begin() as db:
        db.add_all(main.RuntimeLaneMeasurement(observed_at=now-timedelta(seconds=age),
                   aggregate_mbps=900, active_workers=2) for age in (40, 20, 0))
    settle(engine)
    table = rm.snapshots
    scoped = (table.c.scope_type == shadow.slack.SCOPE) & (table.c.scope_id == 0)
    with engine.begin() as conn:
        budget = json.loads(conn.execute(select(table.c.payload_json).where(scoped)).scalar_one())
        first = (now + timedelta(hours=1)).isoformat()
        second = (now + timedelta(hours=2)).isoformat()
        estimate = (now + timedelta(days=2)).replace(hour=0, minute=0, second=0, microsecond=0).isoformat()
        budget.update(reason='AT_RISK', conservative_mbps=810, minimum_slack_seconds=-70, windows=[
            dict(expires_at=first, slack_seconds=-50, remaining_bytes=100,
                 pending_restore_bytes=0, cumulative_bytes=100),
            dict(expires_at=second, slack_seconds=-70, remaining_bytes=300,
                 pending_restore_bytes=20, cumulative_bytes=400, estimated_pending_expiry_at=estimate),
        ], rate_inputs=dict(lane_samples_mbps=[900, 950, 910],
                            bandwidth_cap_mbps=None, active_forecast_mbps=None),
           private_debug='not exported', critical_wave_breakdown={
            'wave_count': 1, 'other_bytes': 0,
            'waves': [dict(wave_id=42, restored_bytes=380, pending_bytes=20)],
        })
        conn.execute(table.update().where(scoped).values(payload_json=json.dumps(budget)))
    at_risk = shadow.sample(engine, explain=True)
    assert at_risk['state'] == 'AT_RISK'
    assert at_risk['critical_window']['window_expires_at'] == second
    assert at_risk['critical_window']['estimated_pending_expiry_at'] == estimate
    assert at_risk['critical_window']['window_bytes'] == 300
    assert at_risk['critical_window']['cumulative_bytes'] == 400
    assert at_risk['critical_window']['window_pending_restore_bytes'] == 20
    assert at_risk['critical_window']['conservative_mbps'] == 810
    assert at_risk['critical_window']['rate_inputs']['lane_samples_mbps'] == [900, 950, 910]
    assert at_risk['critical_window']['wave_breakdown']['waves'][0]['wave_id'] == 42
    assert 'private_debug' not in at_risk['critical_window']
    with factory.begin() as db:
        lane = main.RuntimeLaneMeasurement
        latest = db.scalar(select(lane).order_by(lane.observed_at.desc()).limit(1))
        latest.aggregate_mbps = 850
    revised = shadow.sample(engine, explain=True)
    assert revised['state'] == 'AT_RISK'
    assert not revised['input_newer_than_point']
    assert revised['input_changed_without_newer_timestamp']
    now += timedelta(seconds=20)
    with factory.begin() as db:
        db.add(main.RuntimeLaneMeasurement(observed_at=now, aggregate_mbps=900, active_workers=2))
    newer = shadow.sample(engine, explain=True)
    now += timedelta(seconds=11)
    expired = shadow.sample(engine, explain=True)
    assert 'critical_window' not in expired
    report = shadow.summarize([at_risk, revised, newer, expired], explain=True)['diagnostics']
    assert report['expired_with_newer_input'] == report['at_risk_with_newer_input'] == 1
    assert report['expired_with_newer_input_seen_before_expiry'] == 1
    assert report['changed_inputs_without_newer_timestamp'] == {'AT_RISK': 1}
    assert report['max_expired_by_seconds'] == 1
    assert report['expired_reasons'] == {'AT_RISK': 1}
    assert report['worst_at_risk_window']['slack_seconds'] == -70
    assert report['restore_slack']['unavailable_polls'] == 4
    assert 'private_debug' not in json.dumps(report)
    assert '_budget_key' not in json.dumps(report)
    with factory.begin() as db:
        latest = db.scalar(select(lane).order_by(lane.observed_at.desc()).limit(1))
        latest.aggregate_mbps = 800
    changed = shadow.sample(engine, explain=True)
    fresh = shadow.summarize([newer, changed], explain=True)['diagnostics']
    assert fresh['expired_with_newer_input'] == 1
    assert fresh['expired_with_newer_input_seen_before_expiry'] == 0


@pytest.mark.parametrize('backend', ['fixture', 'pipeline_postgres'])
def test_file_shortfall_uses_its_own_stable_observation(request, backend, monkeypatch):
    engine, factory, _, source = request.getfixturevalue(backend)
    now = rm.now() + timedelta(seconds=1)
    monkeypatch.setattr(rm, 'now', lambda: now)
    with factory.begin() as db:
        db.add_all(main.RuntimeLaneMeasurement(observed_at=now-timedelta(seconds=age),
                   aggregate_mbps=80, active_workers=1) for age in (40, 20, 0))
        wave = main.Wave(source_id=source, name='private', status='PAUSED',
                         max_bytes=10**12, restore_days=3, restore_tier='BULK')
        db.add(wave)
        db.flush()
        deadline = now + timedelta(hours=1, seconds=21)
        db.add(main.ObjectRecord(source_id=source, wave_id=wave.id, object_key='private',
               storage_class='DEEP_ARCHIVE', size_bytes=90_000_000, state='RESTORED',
               restore_expires_at=deadline, restore_requested_at=deadline-timedelta(days=3)))
    settle(engine)
    size = 72_000_000
    def read():
        return shadow.sample(engine, explain=True, candidate_bytes=size)
    cold = read()
    assert cold['state'] == 'RECOVERING' and 'shortfall_window' not in cold
    now += timedelta(seconds=1)
    with factory.begin() as db:
        db.add(main.RuntimeLaneMeasurement(observed_at=now, aggregate_mbps=80, active_workers=1))
    settle(engine)
    first = read()
    now += timedelta(seconds=2)
    last = read()
    assert first['candidate_file_result'] == 'WOULD_FIT'
    assert last['candidate_file_margin_seconds'] == 0
    diagnostics = shadow.summarize([cold, first, last], explain=True, candidate_bytes=size)['diagnostics']
    assert diagnostics['restore_slack'] == dict(measured_polls=3, no_deadline_polls=0,
        unavailable_polls=0, nonpositive_polls=0, minimum_seconds=8, minimum_at=now.isoformat())
    assert diagnostics['worst_at_risk_window'] is None
    assert diagnostics['candidate_file']['shortfall_window']['checked_at'] == now.isoformat()
    window = diagnostics['reference_file']['shortfall_window']
    assert window['window_expires_at'] == deadline.isoformat()
    assert window['wave_breakdown']['waves'][0]['wave_id'] == wave.id
    assert window['slack_seconds'] == 10
    assert 'private' not in json.dumps(diagnostics)
    assert 'shortfall_window' not in shadow.file_fit([first], 'candidate_file', size, 5)
    now += timedelta(seconds=9)
    aged = read()
    assert aged['state'] == 'STABLE'
    assert shadow.restore_slack_summary([aged])['minimum_seconds'] == -1
    with factory.begin() as db:
        db.add(main.RuntimeLaneMeasurement(observed_at=now, aggregate_mbps=80, active_workers=1))
    settle(engine)
    now += timedelta(seconds=3)
    risk = read()
    assert risk['state'] == 'AT_RISK'
    assert risk['critical_window']['slack_seconds'] == -1
    assert '_restore_slack' not in shadow.sample(engine)
    with factory.begin() as db:
        db.add(main.RuntimeLaneMeasurement(observed_at=now, aggregate_mbps=100, active_workers=1))
    newer = read()
    assert newer['state'] == 'AT_RISK' and '_restore_slack' not in newer
    now += timedelta(seconds=30)
    expired = read()
    assert 'shortfall_window' not in expired
    assert shadow.restore_slack_summary([cold, aged, risk, newer, expired]) == dict(
        measured_polls=3, no_deadline_polls=0, unavailable_polls=2, nonpositive_polls=2,
        minimum_seconds=-4, minimum_at=risk['at'].isoformat())


@pytest.mark.parametrize('backend', ['fixture', 'pipeline_postgres'])
@pytest.mark.parametrize('uncertainty', ['INTERRUPTED_SUBMISSION', 'MISSING_REQUEST_TIME'])
def test_partial_restore_pressure_retains_known_risk_until_expiry(request, backend, monkeypatch, uncertainty):
    from app import express_priority, express_queue, restore_submission_state as store

    engine, factory, _, source = request.getfixturevalue(backend)
    now = rm.now() + timedelta(seconds=1)
    monkeypatch.setattr(rm, 'now', lambda: now)
    monkeypatch.setattr(express_priority, 'PILOT_ENABLED', True)
    with factory.begin() as db:
        db.add_all(main.RuntimeLaneMeasurement(observed_at=now-timedelta(seconds=age),
                   aggregate_mbps=80, active_workers=1) for age in (40, 20, 0))
        wave = main.Wave(source_id=source, name='partial', status='PAUSED',
                         max_bytes=10**12, restore_days=3, restore_tier='BULK')
        db.add(wave)
        db.flush()
        if uncertainty == 'INTERRUPTED_SUBMISSION':
            task = main.Task(wave=wave, kind='SUBMIT_BATCH_RESTORE', state='CANCELLED')
            db.add(task)
            db.flush()
            family = dict(phase='AWS_ACCEPTED', applied_cursor=1, issue_started=True)
            db.execute(store.preparations.insert().values(task_id=task.id, wave_id=wave.id,
                protocol=store.VERSION, context_json='private', updated_at=now,
                progress_json=json.dumps(dict(phase='SUBMIT', families={'GLACIER': family}))))
        else:
            other = main.Wave(source_id=source, name='missing', status='RESTORING',
                              max_bytes=10**12, restore_days=3, restore_tier='BULK')
            db.add(other)
            db.flush()
            db.add(main.ObjectRecord(source_id=source, wave_id=other.id, object_key='private',
                storage_class='GLACIER', size_bytes=10**12, state='RESTORE_REQUESTED'))
        # Neither 45 MB alone is critical. Together they use exactly the
        # ten seconds available at 72 Mbps after the safety margin.
        due = now + timedelta(hours=1, seconds=10)
        for state in ('RESTORED', 'RESTORE_REQUESTED'):
            db.add(main.ObjectRecord(source_id=source, wave_id=wave.id, object_key=state,
                storage_class='DEEP_ARCHIVE', size_bytes=45_000_000, state=state,
                restore_expires_at=due if state == 'RESTORED' else None,
                restore_requested_at=due-timedelta(days=3)))
    settle(engine)
    with factory() as db:
        c = db.connection()
        budget = rm.read_snapshot(c, shadow.slack.SCOPE, 0)['payload']
        assert budget['reason'] == 'AT_RISK'
        assert budget['healthy_samples'] == budget['free_mbps'] == 0
        assert shadow.slack.simulate(budget, 1, now) == 'AT_RISK'
        health = dict(generation=rm.state(c)['generation'], availability='AVAILABLE')
        report = express_queue.read(db, health)
        assert report['budget_reason'] == 'AT_RISK' and report['risk_partial']
        assert not report.get('observed_rates') and report['minimum_slack_seconds'] is None
        assert report['critical_window']['cumulative_bytes'] == 90_000_000
    observed = shadow.collect(engine, 1, 5, explain=True, candidate_bytes=50_000_000_000)
    assert observed['states'] == {'AT_RISK': 1}
    diagnostics = observed['diagnostics']
    assert diagnostics['candidate_file']['stable_poll_results'] == {}
    worst = diagnostics['worst_at_risk_window']
    assert worst['pending_uncertainty'] == uncertainty
    assert diagnostics['restore_slack']['unavailable_polls'] == 1
    assert diagnostics['restore_slack']['minimum_seconds'] is None
    assert worst['slack_seconds'] == 0 and worst['cumulative_bytes'] == 90_000_000
    assert worst['wave_breakdown']['waves'] == [
        dict(wave_id=wave.id, pending_bytes=45_000_000, restored_bytes=45_000_000)]
    assert 'private' not in json.dumps(observed)
    now += timedelta(seconds=30)
    with factory() as db:
        expired = express_queue.read(db, health)
        assert expired['budget_reason'] == 'STALE_BUDGET' and not expired.get('risk_partial')
    assert shadow.sample(engine)['state'] == 'EXPIRED'


@pytest.mark.parametrize('backend', ['fixture', 'pipeline_postgres'])
def test_interrupted_submission_veto_survives_publication(request, backend, monkeypatch):
    from app import restore_submission_state as store

    engine, factory, _, source = request.getfixturevalue(backend)
    now = rm.now() + timedelta(seconds=1)
    monkeypatch.setattr(rm, 'now', lambda: now)
    with factory.begin() as db:
        db.add_all(main.RuntimeLaneMeasurement(observed_at=now-timedelta(seconds=age),
                   aggregate_mbps=900, active_workers=2) for age in (40, 20, 0))
        wave = main.Wave(source_id=source, name='interrupted', status='PAUSED',
                         max_bytes=10**12, restore_days=3, restore_tier='BULK')
        task = main.Task(wave=wave, kind='SUBMIT_BATCH_RESTORE', state='CANCELLED')
        db.add(task)
        db.flush()
        family = dict(phase='MANIFEST_READY', applied_cursor=0, issue_started=True)
        db.execute(store.preparations.insert().values(task_id=task.id, wave_id=wave.id,
            protocol=store.VERSION, context_json='private', updated_at=now,
            progress_json=json.dumps(dict(phase='SUBMIT', families={'GLACIER': family}))))
    settle(engine)
    report = shadow.collect(engine, 1, 5, explain=True, candidate_bytes=50_000_000_000)
    assert report['states'] == {'NO_ESTIMATE': 1}
    assert report['diagnostics']['pending_uncertainty_reasons'] == {'INTERRUPTED_SUBMISSION': 1}
    assert report['diagnostics']['candidate_file']['stable_poll_results'] == {}
    assert 'private' not in json.dumps(report)
    with factory.begin() as db:
        assert db.get(main.Task, task.id).state == 'CANCELLED'
        db.get(main.Wave, wave.id).status = 'COMPLETED'
        now += timedelta(seconds=1)
        db.add(main.RuntimeLaneMeasurement(observed_at=now, aggregate_mbps=900, active_workers=2))
    settle(engine)
    assert shadow.sample(engine)['state'] == 'RECOVERING'


def test_occupancy_veto_reports_allowlisted_reason_without_changing_eligibility(fixture, monkeypatch):
    engine, factory, _, _ = fixture
    now = rm.now() + timedelta(seconds=1)
    monkeypatch.setattr(rm, 'now', lambda: now)
    monkeypatch.setattr(shadow.slack, 'occupancy', lambda *_: (None, 'ACTIVE_WITHOUT_LEASE'))
    with factory.begin() as db:
        db.add_all(main.RuntimeLaneMeasurement(observed_at=now-timedelta(seconds=age),
                   aggregate_mbps=900, active_workers=2) for age in (40, 20, 0))
    settle(engine)
    fresh = shadow.sample(engine, explain=True)
    assert fresh['state'] == 'NO_ESTIMATE'
    assert fresh['reason'] == 'OCCUPANCY_UNCERTAIN'
    assert fresh['occupancy_uncertainty'] == 'ACTIVE_WITHOUT_LEASE'
    now += timedelta(seconds=31)
    expired = shadow.sample(engine, explain=True)
    assert expired['state'] == 'EXPIRED'
    report = shadow.summarize([fresh, expired], explain=True)
    assert report['diagnostics']['occupancy_uncertainty_reasons'] == {'ACTIVE_WITHOUT_LEASE': 2}


def test_explain_counts_missing_details_without_treating_risk_as_healthy():
    now = rm.now()
    budget = {'windows': [{'expires_at': now.isoformat()}], 'conservative_mbps': 810}
    assert shadow.critical_window(budget, now, None, now, now) is None
    report = shadow.summarize([dict(at=now, state='AT_RISK'),
                               dict(at=now, state='NO_ESTIMATE', reason='MISSING_SAMPLES'),
                               dict(at=now, state='NO_ESTIMATE', reason='PENDING_RESTORE_UNCERTAIN',
                                    pending_uncertainty='MISSING_REQUEST_TIME')], explain=True)
    assert report['diagnostics']['at_risk_without_valid_window'] == 1
    assert report['diagnostics']['no_estimate_reasons'] == {
        'MISSING_SAMPLES': 1, 'PENDING_RESTORE_UNCERTAIN': 1,
    }
    assert report['diagnostics']['pending_uncertainty_reasons'] == {'MISSING_REQUEST_TIME': 1}
