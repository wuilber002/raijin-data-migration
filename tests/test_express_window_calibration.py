from io import BytesIO
import json
from zipfile import ZipFile

import pytest

from app import express_window_calibration as calibration


def report(*members, observation=None):
    data = BytesIO()
    with ZipFile(data, 'w') as archive:
        for name, body in members:
            archive.writestr(name, body)
    with ZipFile(data) as archive:
        return calibration.summarize(archive, observation=observation)


def sample(duration, checkpoint, parts=2, size=128, omit=0):
    return 'timestamp RAIJU_TRANSFER_TIMING ' + json.dumps(dict(protocol=1, source_id=17,
        multipart=dict(parallel_parts=parts, bytes=size, window_ms=duration,
                       phase_total_ms=dict(checkpoint=checkpoint)), suppressed_windows=omit))


def test_shared_slot_evidence_excludes_windows_that_started_before_observation():
    start, end = '2026-12-25T03:00:00Z', '2026-12-25T03:10:00Z'
    runtime = dict(boot_id='boot', build_revision='build')
    data = '\n'.join(
        f'2026-12-25T03:{at}Z RAIJU_TRANSFER_TIMING ' +
        json.dumps(dict(protocol=1, window_seconds=60, shared_slot_starts=count,
                        **({'shared_slot_refill_checks': 4} if at != '01:00' else {})))
        for at, count in [('00:30', 12), ('01:00', 0), ('02:00', 3), ('03:00', True)])
    result = report((calibration.MEMBER, data),
        ('runtime.json', json.dumps(runtime)),
        ('application-log-collection.json', json.dumps(dict(
            **{'from':start, 'until':end}, status='SUCCEEDED', full_export=True, truncated=False))),
        observation=dict(runtime, mode='OBSERVE_ONLY', start=start, end=end))
    assert result['shared_slot_admissions'] == {'sampled_windows':2, 'starts':3}
    assert result['shared_slot_refill_checks'] == {'sampled_windows':1, 'checks':4}
    assert result['invalid_lines'] == 1
    assert not result['available'] and not result['pilot_authorized']
    assert report((calibration.MEMBER, sample(100, 8)))['shared_slot_admissions'] is None
    assert report((calibration.MEMBER, sample(100, 8)))['shared_slot_refill_checks'] is None


def test_journal_mirrors_are_matched_one_for_one_without_deduplicating_real_samples():
    payload = ' RAIJU_TRANSFER_TIMING ' + json.dumps(dict(
        protocol=1, window_seconds=60, shared_slot_starts=3, shared_slot_refill_checks=3))
    journal = '2026-12-25T11:18:36-0300 host raijin-transfer-worker[42]:' + payload
    stdout = '2026-12-25T14:18:36.732012000Z' + payload
    following = '2026-12-25T11:18:37-0300 host raijin-transfer-worker[42]:' + payload
    result = report((calibration.MEMBER, '\n'.join((journal, stdout, stdout, journal, journal, following))))
    assert result['mirrored_journal_lines_skipped'] == 2
    assert result['shared_slot_admissions'] == {'sampled_windows':4, 'starts':12}
    assert result['shared_slot_refill_checks'] == {'sampled_windows':4, 'checks':12}


def test_groups_windows_by_volume_and_parallelism_without_recommending_guard():
    data = '\n'.join([sample(100, 8, omit=4), sample(200, 9), sample(400, 12),
                      sample(100, 2, parts=1, size=55), sample(100, 101), 'arbitrary secret'])
    result = report((calibration.MEMBER, data))
    assert result['successful_samples'] == 4 and result['invalid_lines'] == 1
    assert result['suppressed_windows_reported'] == 4
    assert not result['pilot_authorized'] and result['guard_seconds'] is None
    assert result['groups'][1]['byte_upper_bound'] == 128
    assert result['groups'][1]['batch_wall_ms'] == {'p50': 200, 'p95': 400, 'max': 400}
    assert 'arbitrary secret' not in str(result) and 'source_id' not in str(result)


def test_missing_and_oversized_members_are_not_evidence(monkeypatch):
    assert report()['reason'] == 'TELEMETRY_MISSING'
    monkeypatch.setattr(calibration, 'MAX_MEMBER_BYTES', 15)
    assert report((calibration.MEMBER, 'x' * 16))['reason'] == 'TELEMETRY_UNSAFE_OR_OVERSIZED'
    monkeypatch.setattr(calibration, 'MAX_LINE_BYTES', 5)
    assert report((calibration.MEMBER, 'x' * 6))['reason'] == 'TELEMETRY_LINE_OVERSIZED'


def test_express_guard_timing_does_not_mix_legacy_upload_spans():
    data = [sample(100, 8)]
    for guard in (120, 210):
        data.append('RAIJU_TRANSFER_TIMING ' + json.dumps(dict(protocol=1, multipart=dict(
            parallel_parts=2, bytes=128, window_ms=100,
            phase_total_ms=dict(checkpoint=8, client=10, express_guard=guard, upload=15)))))
    result = report((calibration.MEMBER, '\n'.join(data)))
    assert result['successful_samples'] == 2 and result['invalid_lines'] == 1
    cohorts = {group['lane']: group for group in result['groups']}
    assert set(cohorts) == {'legacy', 'express'}
    group = cohorts['express']
    assert group['express_timing_samples'] == 1
    assert group['express_phase_total_ms']['express_guard']['max'] == 120
    assert group['express_phase_total_ms']['client']['max'] == 10
    assert group['express_phase_total_ms']['upload']['max'] == 15


def test_lane_and_window_boundaries_apply_to_parts_even_without_a_commit():
    start, end = '2026-12-25T03:00:00Z', '2026-12-25T03:10:00Z'
    runtime = dict(boot_id='boot', build_revision='build')
    rows = [dict(multipart=dict(parallel_parts=2, bytes=128, window_ms=elapsed, express=express,
                outcome=outcome, phase_total_ms=dict(checkpoint=8)))
            for elapsed, express, outcome in [(1000, False, 'success'), (1000.01, False, 'success'),
                (500, True, 'success'), (700, True, 'incomplete'), (1200, True, 'incomplete'),
                (800, False, 'incomplete'), (900, 1, 'success')]]
    rows.extend(dict(multipart_reservation=dict(parts=2, admission_ms=10, settlement_ms=50, **extra))
                for extra in ({'elapsed_ms': 1000}, {'elapsed_ms': 1001}, {}, {'elapsed_ms': 20}))
    lines = ['2026-12-25T03:00:01Z RAIJU_TRANSFER_TIMING ' +
             json.dumps(dict(protocol=1, **row)) for row in rows]
    result = report((calibration.MEMBER, '\n'.join(lines)), ('runtime.json', json.dumps(runtime)),
        ('application-log-collection.json', json.dumps(dict(
            **{'from':start, 'until':end}, status='SUCCEEDED', full_export=True, truncated=False))),
        observation=dict(runtime, mode='OBSERVE_ONLY', start=start, end=end))
    assert result['invalid_lines'] == 2
    assert result['batch_samples_crossing_start'] == 2
    assert result['reservation_samples_crossing_start'] == result['reservation_duration_unknown'] == 1
    assert result['reservation_groups'][0]['samples'] == 1
    assert result['reservation_groups'][0]['elapsed_ms']['max'] == 1000
    assert {g['lane']: g['batch_wall_ms']['max'] for g in result['groups']} == {
        'ordinary': 1000, 'express': 500}
    assert result['incomplete_samples'] == 2
    assert {g['lane']: g['batch_wall_ms']['max'] for g in result['incomplete_groups']} == {
        'ordinary': 800, 'express': 700}
    assert result['pilot_authorized'] is False


def test_incomplete_batch_does_not_create_success_or_remote_proof():
    raw = dict(protocol=1, multipart=dict(outcome='incomplete', parallel_parts=4,
               bytes=0, window_ms=2500, phase_total_ms={}))
    result = report((calibration.MEMBER, 'RAIJU_TRANSFER_TIMING ' + json.dumps(raw)))
    assert result['available'] and result['successful_samples'] == 0
    assert result['incomplete_samples'] == 1 and result['incomplete_batch_wall_ms']['max'] == 2500
    assert not result['groups'] and not result['pilot_authorized'] and result['guard_seconds'] is None


def test_commit_timings_stay_separate_from_batch_and_never_authorize_pilot():
    rows = [dict(protocol=1, multipart_commit=dict(outcome=outcome, elapsed_ms=elapsed))
            for outcome, elapsed in [('recorded', 125), ('unconfirmed', 4000)]]
    data = '\n'.join('RAIJU_TRANSFER_TIMING ' + json.dumps(row) for row in rows)
    result = report((calibration.MEMBER, data))
    assert result['available'] and result['successful_samples'] == 0
    assert result['commit_outcomes']['recorded']['elapsed_ms']['max'] == 125
    assert result['commit_outcomes']['unconfirmed']['elapsed_ms']['max'] == 4000
    assert not result['pilot_authorized'] and result['guard_seconds'] is None


def test_commit_phases_exclude_local_checks_and_keep_legacy_and_missing_receipts_separate():
    base = dict(outcome='recorded', elapsed_ms=600, before_call_ms=200, provider_ms=350, express=True)
    lost = dict(outcome='unconfirmed', elapsed_ms=2500, before_call_ms=300, express=True)
    rows = [base, dict(base, express=False, provider_ms=10), dict(base, outcome='unconfirmed'), lost,
            dict(outcome='recorded', elapsed_ms=5000, provider_ms=4500), dict(lost, outcome='recorded'),
            dict(base, before_call_ms=255), dict(base, express=1), dict(base, before_call_ms=False),
            dict(base, provider_ms=None), dict(base, before_call_ms=250.01)]
    result = report((calibration.MEMBER, '\n'.join(
        'RAIJU_TRANSFER_TIMING ' + json.dumps(dict(protocol=1, source_id=31, multipart_commit=row,
            suppressed_windows=3)) for row in rows)))
    assert result['available'] and result['invalid_lines'] == 5
    assert result['commit_outcomes']['recorded']['samples'] == 1
    assert result['commit_outcomes']['recorded']['provider_response_ms']['max'] == 4500
    groups = {(r['lane'], r['outcome'], r['response_observed']):r for r in result['commit_phases']}
    assert len(groups) == 4
    success = groups['express', 'recorded', True]
    assert success['samples'] == 2 and success['suppressed_windows_reported'] == 6
    assert success['after_response_ms'] == dict(p50=0, p95=50, max=50)
    assert success['before_call_ms']['p50'] == 200 and success['provider_response_ms']['max'] == 350
    assert groups['ordinary', 'recorded', True]['provider_response_ms']['max'] == 10
    assert groups['express', 'unconfirmed', True]['after_response_ms']['max'] == 50
    failure = groups['express', 'unconfirmed', False]
    assert failure['until_call_failed_ms']['max'] == 2200
    assert not {'provider_response_ms', 'after_response_ms'} & failure.keys()
    assert not result['pilot_authorized'] and result['guard_seconds'] is None
    assert 'source_id' not in str(result)


def test_paired_commit_must_fit_the_observer_window():
    start, end = '2026-12-25T03:00:00Z', '2026-12-25T03:10:00Z'
    runtime = dict(boot_id='boot', build_revision='build')
    data = '\n'.join(
        '2026-12-25T03:00:01Z RAIJU_TRANSFER_TIMING ' +
        json.dumps(dict(protocol=1, multipart_commit=dict(outcome='recorded', elapsed_ms=elapsed,
            before_call_ms=100, provider_ms=800, express=False))) for elapsed in (1000, 1000.01))
    result = report((calibration.MEMBER, data), ('runtime.json', json.dumps(runtime)),
        ('application-log-collection.json', json.dumps(dict(
            **{'from':start, 'until':end}, status='SUCCEEDED', full_export=True, truncated=False))),
        observation=dict(runtime, mode='OBSERVE_ONLY', start=start, end=end))
    assert result['commit_samples_crossing_start'] == 1 and result['available']
    assert result['commit_phases'][0]['samples'] == 1 and not result['commit_outcomes']


def test_ambiguous_express_commit_crossing_start_remains_an_alert_not_a_duration():
    runtime = dict(boot_id='boot', build_revision='build')
    start, end = '2026-12-25T03:00:00Z', '2026-12-25T03:10:00Z'
    data = '2026-12-25T03:00:01Z RAIJU_TRANSFER_TIMING ' + json.dumps(dict(
        protocol=1, multipart_commit=dict(outcome='unconfirmed', elapsed_ms=1100,
                                          before_call_ms=10, express=True)))
    result = report((calibration.MEMBER, data), ('runtime.json', json.dumps(runtime)),
        ('application-log-collection.json', json.dumps(dict(
            **{'from':start, 'until':end}, status='SUCCEEDED', full_export=True, truncated=False))),
        observation=dict(runtime, mode='OBSERVE_ONLY', start=start, end=end))
    assert not result['available'] and not result['commit_phases']
    assert result['commit_samples_crossing_start'] == result['unconfirmed_commit_events'] == 1
    assert result['express_timing_events'] == {'commit': 1}


def test_reservation_timings_group_by_grant_width_with_separate_sampling_counts():
    rows = [(4, 40, 10, 3), (4, 70, 12, 0), (1, 35, 9, 2), (1, -1, 8, 99),
            (True, 20, 5, 99), (2, 20, 5, -1)]
    data = '\n'.join('RAIJU_TRANSFER_TIMING ' + json.dumps(dict(protocol=1, source_id=17,
        suppressed_windows=omitted, multipart_reservation=dict(
            parts=parts, admission_ms=admission, settlement_ms=settlement)))
        for parts, admission, settlement, omitted in rows)
    result = report((calibration.MEMBER, data))
    assert result['available'] and result['successful_samples'] == 0
    assert result['invalid_lines'] == 3 and result['reservation_suppressed_windows_reported'] == 5
    assert result['suppressed_windows_reported'] == 0 and not result['groups']
    single, wide = result['reservation_groups']
    assert single['parts'] == 1 and single['samples'] == 1
    assert wide == {'parts': 4, 'samples': 2, 'admission_ms': {'p50': 40, 'p95': 70, 'max': 70},
                    'settlement_ms': {'p50': 10, 'p95': 12, 'max': 12}}
    assert not result['pilot_authorized'] and result['guard_seconds'] is None
    assert 'source_id' not in str(result)


def test_post_response_tail_never_includes_calls_without_a_provider_receipt():
    rows = [{'outcome': 'recorded', 'elapsed_ms': 200, 'provider_ms': 80},
            {'outcome': 'unconfirmed', 'elapsed_ms': 180, 'provider_ms': 30},
            {'outcome': 'unconfirmed', 'elapsed_ms': 400},
            {'outcome': 'recorded', 'elapsed_ms': 10, 'provider_ms': 15}]
    result = report((calibration.MEMBER, '\n'.join(
        'RAIJU_TRANSFER_TIMING ' + json.dumps(dict(protocol=1, multipart_commit=row)) for row in rows)))
    assert result['invalid_lines'] == 1
    assert result['commit_outcomes']['recorded']['after_response_ms']['max'] == 120
    unconfirmed = result['commit_outcomes']['unconfirmed']
    assert unconfirmed['samples'] == 2 and unconfirmed['provider_response_samples'] == 1
    assert unconfirmed['after_response_ms']['max'] == 150
    assert not result['pilot_authorized'] and result['guard_seconds'] is None


def test_observer_window_matches_runtime_checks_coverage_and_parses_host_timestamps():
    runtime = dict(boot_id='boot', build_revision='revision')
    observation = dict(runtime, mode='OBSERVE_ONLY', start='2026-12-24T14:29:14.496114Z',
                       end='2026-12-24T14:39:14.895138Z')
    collection = {'from': '2026-12-24T14:20:00Z', 'until': '2026-12-24T14:40:00Z',
                  'status': 'SUCCEEDED', 'full_export': True, 'truncated': False}
    data = '\n'.join([
        sample(100, 8).replace('timestamp', '2026-12-24T11:29:14.496113001-03:00'),
        sample(200, 9, omit=3).replace('timestamp', '2026-12-24T11:29:14.496115000-03:00'),
        sample(300, 10).replace('timestamp', '2026-12-24T11:30:00-0300 host worker[1]:'),
        sample(400, 11).replace('timestamp', '2026-12-24T11:40:00-0300'),
    ])
    members = (('runtime.json', json.dumps(runtime)), ('application-log-collection.json', json.dumps(collection)),
               (calibration.MEMBER, data))
    result = report(*members, observation=observation)
    assert result['successful_samples'] == 1 and result['suppressed_windows_reported'] == 0
    assert result['batch_samples_crossing_start'] == 1
    assert result['groups'][0]['batch_wall_ms']['max'] == 300
    assert result['observation_window']['runtime_matches']
    with pytest.raises(ValueError, match='do not match'):
        report(*members, observation=dict(observation, boot_id='different'))
    with pytest.raises(ValueError, match='does not cover'):
        report(*members, observation=dict(observation, end='2026-12-24T14:41:00Z'))
