import csv
import json
import subprocess
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path
from zipfile import ZipFile

import pytest

from scripts.compare_ui_reads import GLOBAL_PANELS
from app.raiju_multipart import DIRECT_SHA_LIMIT


ROOT = Path(__file__).resolve().parents[1]
STAMP = datetime(2026, 12, 24, 3, 24, tzinfo=timezone.utc)
BOOT_ID = '12345678-1234-4567-89ab-123456789abc'
NO_TIMING = ('empty_timing_history', 'unavailable_timing', 'missing_timing')


@pytest.mark.parametrize('reason,count,accepted', [
    ('ACTIVE_WITHOUT_LEASE', 2, True),
    ('ACTIVE_WITHOUT_LEASE', 3, False),
    ('unknown private value', 1, False),
])
def test_review_validates_occupancy_reason_counts(tmp_path, reason, count, accepted):
    bundle, observer = tmp_path/'bundle.zip', tmp_path/'observer.json'
    with ZipFile(bundle, 'w') as archive:
        archive.writestr('runtime.json', json.dumps(dict(build_revision='a'*40, boot_id=BOOT_ID)))
    observer.write_text(json.dumps(dict(start=(STAMP-timedelta(minutes=10)).isoformat(),
        end=STAMP.isoformat(), mode='OBSERVE_ONLY', polls=121,
        states={'AT_RISK':119,'NO_ESTIMATE':1,'EXPIRED':1},
        build_revision='a'*40, boot_id=BOOT_ID, diagnostics=dict(
            no_estimate_reasons={'OCCUPANCY_UNCERTAIN':1}, expired_reasons={'OCCUPANCY_UNCERTAIN':1},
            occupancy_uncertainty_reasons={reason:count}))))
    process = subprocess.run([sys.executable, str(ROOT/'scripts/express-pilot-evidence.py'),
                              str(observer), str(bundle), '--express-only'], capture_output=True, text=True)
    if accepted:
        assert process.returncode == 0, process.stderr
        assert json.loads(process.stdout)['observer']['budget_reasons']['occupancy_uncertainty'] == {reason:count}
    else:
        assert process.returncode == 2 and not process.stdout


@pytest.mark.parametrize('status,matched,gap', [
    ('READY', True, None), ('READY', False, 'RUNTIME_NOT_MATCHED'),
    ('INCOMPATIBLE', True, 'INCOMPATIBLE'), ('MISSING', True, 'MISSING'),
    (None, True, 'UNCONFIRMED'), ({'private': 'unknown'}, True, 'UNCONFIRMED'),
])
def test_restore_index_evidence_is_redacted_and_bound_to_runtime(tmp_path, status, matched, gap):
    bundle, observer = tmp_path/'bundle.zip', tmp_path/'observer.json'
    runtime = dict(build_revision=('a' if matched else 'b')*40, boot_id=BOOT_ID)
    if status is not None:
        runtime['express_restore_index'] = status
    with ZipFile(bundle, 'w') as archive:
        archive.writestr('runtime.json', json.dumps(runtime))
    observer.write_text(json.dumps(dict(start=(STAMP-timedelta(minutes=10)).isoformat(),
        end=STAMP.isoformat(), mode='OBSERVE_ONLY', polls=121, states={'AT_RISK':121},
        build_revision='a'*40, boot_id=BOOT_ID)))
    result = subprocess.run([sys.executable, str(ROOT/'scripts/express-pilot-evidence.py'),
        str(observer), str(bundle), '--express-only'], capture_output=True, text=True, check=True)
    report = json.loads(result.stdout)
    assert not report['pilot_authorized'] and 'private' not in result.stdout
    assert report['bundle_restore_index'] == ('UNCONFIRMED' if gap == 'UNCONFIRMED' else status)
    assert report['operational_checklist'].get('restore_protection_index') == ([gap] if gap else None)


@pytest.mark.parametrize('binding', ['same', 'different_revision', 'different_boot', 'missing_boot'])
def test_standalone_cadence_review_requires_matching_runtime(tmp_path, binding):
    bundle, observer = tmp_path/'bundle.zip', tmp_path/'observer.json'
    bundle_file(bundle, scenario='lane_window')
    observation = dict(start=(STAMP-timedelta(minutes=10)).isoformat(), end=STAMP.isoformat(),
                       mode='OBSERVE_ONLY', build_revision='a'*40, boot_id=BOOT_ID)
    if binding == 'different_revision':
        observation['build_revision'] = 'b'*40
    elif binding == 'different_boot':
        observation['boot_id'] = 'a' + BOOT_ID[1:]
    elif binding == 'missing_boot':
        observation.pop('boot_id')
    observer.write_text(json.dumps(observation))
    process = subprocess.run([sys.executable, '-m', 'app.express_calibration', str(bundle),
                              '--observer-json', str(observer)], cwd=ROOT, capture_output=True, text=True)
    assert process.returncode == 0, process.stderr
    report = json.loads(process.stdout)
    if binding == 'same':
        assert report['available'] and report['samples'] == 3
    else:
        assert report == dict(available=False, reason='RUNTIME_NOT_MATCHED')


@pytest.mark.parametrize('invalid', [False, True])
def test_express_review_reports_first_seen_timing_and_rejects_inconsistent_counts(tmp_path, invalid):
    bundle, observer = tmp_path/'bundle.zip', tmp_path/'observer.json'
    with ZipFile(bundle, 'w') as archive:
        archive.writestr('runtime.json', json.dumps(dict(build_revision='a'*40, boot_id=BOOT_ID)))
    timing = dict(samples=1 if invalid else 2, sample_to_computed_p95_s=8,
                  sample_to_computed_max_s=8, computed_to_first_read_p95_s=7,
                  computed_to_first_read_max_s=7)
    observer.write_text(json.dumps(dict(start=(STAMP-timedelta(minutes=10)).isoformat(),
        end=STAMP.isoformat(), mode='OBSERVE_ONLY', polls=121, states={'AT_RISK':121},
        build_revision='a'*40, boot_id=BOOT_ID, latest_inputs_seen=2, observed_inputs=2,
        first_seen_p95_s=9, diagnostics=dict(first_seen_timing=timing))))
    process = subprocess.run([sys.executable, str(ROOT/'scripts/express-pilot-evidence.py'),
                              str(observer), str(bundle), '--express-only'], capture_output=True, text=True)
    if invalid:
        assert process.returncode == 2
        assert 'Invalid or incomplete Express or UI diagnostic evidence' in process.stderr
    else:
        assert process.returncode == 0, process.stderr
        report = json.loads(process.stdout)
        assert report['observer']['first_seen_timing'] == timing
        assert report['pilot_authorized'] is False


@pytest.mark.parametrize('switch, expected', [(None, 'UNCONFIRMED'), (True, 'ENABLED'),
                                               (False, 'DISABLED'), ('false', 'UNCONFIRMED')])
def test_express_only_does_not_require_or_assess_http_evidence(tmp_path, switch, expected):
    bundle, observer = tmp_path/'bundle.zip', tmp_path/'observer.json'
    with ZipFile(bundle, 'w') as archive:
        runtime = dict(build_revision='a'*40, boot_id=BOOT_ID)
        if switch is not None:
            runtime['express_pilot_enabled'] = switch
        archive.writestr('runtime.json', json.dumps(runtime))
    observer.write_text(json.dumps(dict(start=(STAMP-timedelta(minutes=10)).isoformat(),
        end=STAMP.isoformat(), mode='OBSERVE_ONLY', polls=121, states={'AT_RISK':121},
        build_revision='a'*40, boot_id=BOOT_ID, express_pilot_switch=(
            {'start': False, 'end': not switch} if type(switch) is bool else None),
        poll_read_timing=dict(interval_s=5, samples=121, p95_s=1, max_s=6, overruns=1))))
    process = subprocess.run([sys.executable, str(ROOT/'scripts/express-pilot-evidence.py'),
                              str(observer), str(bundle), '--express-only'], capture_output=True, text=True)
    assert process.returncode == 0, process.stderr
    report = json.loads(process.stdout)
    assert report['ui_async_review'] == 'DEFERRED'
    assert report['vm_boot_matches'] is True and report['pilot_authorized'] is False
    assert 'global_ui' not in report and 'concurrent_ui' not in report
    assert 'RESTORE_RISK_OBSERVED' in report['observer']['gaps']
    assert report['lane_cadence_gaps'] == ['LANE_CADENCE_UNAVAILABLE']
    assert report['multipart_calibration']['reason'] == 'OBSERVER_WINDOW_NOT_COVERED'
    checklist = report['operational_checklist']
    assert report['bundle_pilot_mode'] == expected
    assert report['bundle_preparation_mode'] == 'UNCONFIRMED'
    assert checklist['runtime_preparation_switch'] == checklist['observer_preparation_switch'] == ['UNCONFIRMED']
    assert checklist['persisted_preparation_grant'] == checklist['persisted_dispatch_grant'] == ['UNCONFIRMED']
    assert checklist.get('runtime_pilot_switch') == (None if expected == 'DISABLED' else [expected])
    assert checklist.get('observer_pilot_switch') == (
        ['UNCONFIRMED'] if type(switch) is not bool else None if switch else ['CHANGED'])
    assert 'RESTORE_RISK_OBSERVED' in checklist['observer_capacity']
    assert 'OBSERVER_READS_EXCEEDED_POLL_INTERVAL' in checklist['observer_capacity']
    assert report['observer']['poll_read_timing']['overruns'] == 1
    assert checklist['lane_cadence'] == ['LANE_CADENCE_UNAVAILABLE']
    assert checklist['multipart_baseline'] == ['OBSERVER_WINDOW_NOT_COVERED']
    assert checklist['candidate_scope'] == ['CANDIDATE_SCOPE_NOT_PROVIDED']
    assert checklist['rollback_database_evidence'] == {
        'staged_discovery': 'NOT_PROVIDED', 'parked_multipart': 'NOT_PROVIDED'}
    assert report['rollback_capture_pairing'] == 'COVERAGE_INCOMPLETE'
    assert 'UI_ASYNC_ACCEPTANCE_DEFERRED' in checklist['required_manual_checks']


@pytest.mark.parametrize('kind', ['preparation', 'dispatch'])
@pytest.mark.parametrize('start,end,runtime,expected', [
    (0, 0, 0, None), (2, 2, 2, None), (1, 1, 1, ['UNREVOKED']),
    (2, 4, 4, ['CHANGED']), (0, 0, 1, ['UNREVOKED', 'CHANGED']),
    (1, 2, None, ['UNCONFIRMED', 'UNREVOKED', 'CHANGED']),
    (None, 2, 2, ['UNCONFIRMED']), (2, 2, None, ['UNCONFIRMED']),
    (2, True, 2, ['INVALID']), (2, 2, 'private', ['INVALID']),
])
def test_observer_and_runtime_grants(tmp_path, kind, start, end, runtime, expected):
    def point(value):
        if value is None:
            return None
        result = {name: dict(state='ABSENT', revision=0) for name in ('preparation', 'dispatch')}
        state = 'ABSENT' if not value else 'UNREVOKED' if value == 1 else 'REVOKED'
        result[kind] = dict(state=state, revision=value)
        return result

    bundle, observer = tmp_path/'bundle.zip', tmp_path/'observer.json'
    with ZipFile(bundle, 'w') as archive:
        archive.writestr('runtime.json', json.dumps(dict(build_revision='a'*40, boot_id=BOOT_ID,
            express_pilot_enabled=False, express_preparation_enabled=False, express_grants=point(runtime))))
    off = dict(start=False, end=False)
    observer.write_text(json.dumps(dict(start=(STAMP-timedelta(minutes=10)).isoformat(),
        end=STAMP.isoformat(), mode='OBSERVE_ONLY', polls=121, states={'AT_RISK':121},
        build_revision='a'*40, boot_id=BOOT_ID, express_pilot_switch=off, express_preparation_switch=off,
        express_grants=dict(start=point(start), end=point(end)))))
    process = subprocess.run([sys.executable, str(ROOT/'scripts/express-pilot-evidence.py'),
                              str(observer), str(bundle), '--express-only'], capture_output=True, text=True)
    if expected == ['INVALID']:
        assert process.returncode == 2 and 'private' not in process.stdout + process.stderr
        return
    assert process.returncode == 0, process.stderr
    report = json.loads(process.stdout)
    assert report['pilot_authorized'] is False
    assert report['bundle_express_grants'] == point(runtime)
    assert report['operational_checklist'].get(f'persisted_{kind}_grant') == expected
    assert report['operational_checklist']['multipart_reservation'] == ['UNCONFIRMED']


@pytest.mark.parametrize('first,last,runtime,expected', [
    (False, False, False, None),
    (True, True, True, ['RESERVED']),
    (False, True, False, ['RESERVED', 'CHANGED']),
    (False, False, True, ['RESERVED', 'CHANGED']),
    (True, False, None, ['UNCONFIRMED', 'RESERVED', 'CHANGED']),
    (False, None, False, ['UNCONFIRMED']),
    (False, False, 'private-token', ['INVALID']),
    (0, False, False, ['INVALID']),
])
@pytest.mark.parametrize('field,key', [
    ('multipart_reserved', 'multipart_reservation'),
    ('previous_dispatch_held', 'previous_dispatch'),
])
def test_multipart_hold_requires_three_known_clear_readings(tmp_path, first, last, runtime, expected, field, key):
    def snapshot(flag):
        point = {kind: dict(state='REVOKED', revision=2) for kind in ('preparation', 'dispatch')}
        if field == 'previous_dispatch_held':
            point['multipart_reserved'] = False
        if flag is not None:
            point[field] = flag
        return point

    bundle, observer = tmp_path/'bundle.zip', tmp_path/'observer.json'
    with ZipFile(bundle, 'w') as archive:
        archive.writestr('runtime.json', json.dumps(dict(build_revision='a'*40, boot_id=BOOT_ID,
            express_grants=snapshot(runtime))))
    observer.write_text(json.dumps(dict(start=(STAMP-timedelta(minutes=10)).isoformat(),
        end=STAMP.isoformat(), mode='OBSERVE_ONLY', polls=121, states={'AT_RISK':121},
        build_revision='a'*40, boot_id=BOOT_ID, express_grants=dict(start=snapshot(first), end=snapshot(last)))))
    process = subprocess.run([sys.executable, str(ROOT/'scripts/express-pilot-evidence.py'),
                              str(observer), str(bundle), '--express-only'], capture_output=True, text=True)
    if expected == ['INVALID']:
        assert process.returncode == 2 and 'private-token' not in process.stdout + process.stderr
        return
    assert process.returncode == 0, process.stderr
    report = json.loads(process.stdout)
    assert report['pilot_authorized'] is False
    if field == 'previous_dispatch_held' and expected:
        expected = ['HELD' if gap == 'RESERVED' else gap for gap in expected]
    if field == 'multipart_reserved':
        assert report['operational_checklist']['previous_dispatch'] == ['UNCONFIRMED']
    assert report['operational_checklist'].get(key) == expected


@pytest.mark.parametrize('start,end,expected', [
    (True, True, ['ENABLED']), (False, True, ['CHANGED']), (False, False, None),
    ('false', False, ['INVALID']),
])
def test_preparation_switch_is_distinct_from_dispatch(tmp_path, start, end, expected):
    bundle, observer = tmp_path/'bundle.zip', tmp_path/'observer.json'
    with ZipFile(bundle, 'w') as archive:
        archive.writestr('runtime.json', json.dumps(dict(build_revision='a'*40, boot_id=BOOT_ID,
            express_pilot_enabled=False, express_preparation_enabled=end)))
    observer.write_text(json.dumps(dict(start=(STAMP-timedelta(minutes=10)).isoformat(),
        end=STAMP.isoformat(), mode='OBSERVE_ONLY', polls=121, states={'AT_RISK':121},
        build_revision='a'*40, boot_id=BOOT_ID, express_pilot_switch=dict(start=False, end=False),
        express_preparation_switch=dict(start=start, end=end))))
    process = subprocess.run([sys.executable, str(ROOT/'scripts/express-pilot-evidence.py'),
                              str(observer), str(bundle), '--express-only'], capture_output=True, text=True)
    if expected == ['INVALID']:
        assert process.returncode == 2
        return
    assert process.returncode == 0, process.stderr
    report = json.loads(process.stdout)
    assert report['pilot_authorized'] is False
    assert report['bundle_pilot_mode'] == 'DISABLED'
    assert report['bundle_preparation_mode'] == ('ENABLED' if end else 'DISABLED')
    checks = report['operational_checklist']
    assert checks.get('observer_preparation_switch') == expected
    assert checks.get('runtime_preparation_switch') == (['ENABLED'] if end else None)
    assert not any(key in checks for key in ('observer_pilot_switch', 'runtime_pilot_switch'))


@pytest.mark.parametrize('scenario, reason', [
    ('paired', None),
    ('outside', 'NO_MULTIPART_SAMPLES_IN_OBSERVER_WINDOW'),
    ('revision', 'RUNTIME_NOT_MATCHED'),
    ('boot', 'RUNTIME_NOT_MATCHED'),
    ('truncated', 'OBSERVER_WINDOW_NOT_COVERED'),
    ('worker_restarted', 'WORKER_STARTED_AFTER_OBSERVER_START'),
    ('worker_covers_window', None),
    ('worker_capture_early', None),
    ('worker_host_mismatch', None),
    ('express_commit', None),
    ('express_part', None),
    ('ordinary_only', None),
    ('legacy_reservation', 'NO_MULTIPART_SAMPLES_IN_OBSERVER_WINDOW'),
    ('express_crossing', 'NO_MULTIPART_SAMPLES_IN_OBSERVER_WINDOW'),
    ('ordinary_unconfirmed', None),
    ('legacy_unconfirmed', None),
    ('missing_telemetry', 'TELEMETRY_MISSING'),
])
def test_express_review_uses_only_paired_multipart_timings(tmp_path, scenario, reason):
    bundle, observer = tmp_path/'bundle.zip', tmp_path/'observer.json'
    start = STAMP - timedelta(minutes=10)
    observer.write_text(json.dumps(dict(start=start.isoformat(), end=STAMP.isoformat(),
        mode='OBSERVE_ONLY', polls=121, states={'AT_RISK': 121}, build_revision='a'*40, boot_id=BOOT_ID)))
    with ZipFile(bundle, 'w') as archive:
        archive.writestr('runtime.json', json.dumps(dict(
            build_revision=('b' if scenario == 'revision' else 'a')*40,
            boot_id=BOOT_ID.replace('1234', '9999') if scenario == 'boot' else BOOT_ID)))
        archive.writestr('manifest.json', json.dumps(dict(capture_finished_at=STAMP.isoformat())))
        archive.writestr('runtime-lane-measurements.json', json.dumps(dict(
            available=True, coverage=dict(more=False), rows=[
                dict(observed_at=(start+timedelta(seconds=20*i)).isoformat(), aggregate_mbps=300)
                for i in range(30, -1, -1)
            ])))
        archive.writestr('application-log-collection.json', json.dumps({
            'from': start.isoformat(), 'until': STAMP.isoformat(), 'status': 'SUCCEEDED',
            'full_export': True, 'truncated': scenario == 'truncated',
        }))
        if scenario.startswith('worker_'):
            captured = STAMP - timedelta(seconds=1) if scenario == 'worker_capture_early' else STAMP
            started = start + timedelta(seconds=2 if scenario == 'worker_restarted' else -1)
            archive.writestr('container-resources.json', json.dumps(dict(available=True, evidence=dict(
                boot_id='different' if scenario == 'worker_host_mismatch' else BOOT_ID,
                generated_at=captured.isoformat(),
                containers=[dict(name='raijin-transfer-worker', state='running', started_at=started.isoformat())]))))
        if scenario != 'missing_telemetry':
            rows = [(start - timedelta(seconds=1), 400)]
            if scenario not in ('outside', 'ordinary_only', 'express_crossing'):
                rows.append((start + timedelta(seconds=1), 24))
            lines = [
                f'{at.isoformat()} RAIJU_TRANSFER_TIMING ' + json.dumps(dict(protocol=1, source_id=17,
                    multipart_reservation=dict(parts=2, admission_ms=elapsed, settlement_ms=5,
                        **({} if scenario == 'legacy_reservation' else {'elapsed_ms': 800}))))
                for at, elapsed in rows]
            if scenario in ('ordinary_only', 'express_part', 'express_crossing'):
                lines.append((start + timedelta(seconds=1)).isoformat() + ' RAIJU_TRANSFER_TIMING ' +
                    json.dumps(dict(protocol=1, multipart=dict(parallel_parts=1, bytes=512,
                        outcome='success' if scenario == 'ordinary_only' else 'incomplete',
                        express=scenario != 'ordinary_only', phase_total_ms=dict(checkpoint=10),
                        window_ms=1100 if scenario == 'express_crossing' else 100))))
            if scenario in ('express_commit', 'ordinary_unconfirmed', 'legacy_unconfirmed'):
                point = dict(outcome='unconfirmed', elapsed_ms=500)
                if scenario != 'legacy_unconfirmed':
                    point.update(before_call_ms=50, express=scenario == 'express_commit')
                if scenario == 'express_commit':
                    point.update(outcome='recorded', provider_ms=400)
                lines.append((start + timedelta(seconds=2)).isoformat() + ' RAIJU_TRANSFER_TIMING ' +
                             json.dumps(dict(protocol=1, source_id=17, multipart_commit=point)))
            archive.writestr('telemetry/transfer.log', '\n'.join(lines))
    process = subprocess.run([sys.executable, str(ROOT/'scripts/express-pilot-evidence.py'),
                              str(observer), str(bundle), '--express-only'], capture_output=True, text=True)
    assert process.returncode == 0, process.stderr
    report = json.loads(process.stdout)
    timing = report['multipart_calibration']
    assert report['pilot_authorized'] is False and timing['pilot_authorized'] is False
    assert 'global_ui' not in report and BOOT_ID not in process.stdout and 'source_id' not in process.stdout
    if scenario in ('revision', 'boot'):
        assert report['lane_cadence'] == dict(available=False, reason='RUNTIME_NOT_MATCHED')
        assert report['operational_checklist']['lane_cadence'] == ['LANE_CADENCE_RUNTIME_NOT_MATCHED']
    else:
        assert report['lane_cadence']['available']
        assert report['lane_cadence']['samples'] == 30
    gaps = report['operational_checklist'].get('multipart_baseline', [])
    if scenario == 'express_crossing':
        assert 'EXPRESS_BATCH_DURING_OBSERVATION' in gaps
    if scenario == 'legacy_reservation':
        assert 'EXPRESS_RESERVATION_DURING_OBSERVATION' in gaps
        assert 'RESERVATION_DURATION_UNCONFIRMED' in gaps
    if reason:
        assert timing['reason'] == reason and not timing['available']
        assert not timing.get('reservation_groups')
    else:
        assert timing['available'] and timing['observation_window']['runtime_matches']
        assert timing['worker_continuity'] == ('CONTAINER_LIFETIME_COVERS_WINDOW'
            if scenario == 'worker_covers_window' else 'WORKER_CONTINUITY_UNCONFIRMED')
        if scenario == 'ordinary_only':
            assert not timing['reservation_groups']
            assert not any(gap.startswith('EXPRESS_') for gap in gaps)
            assert 'ORDINARY_BATCH_BASELINE_MISSING' not in gaps
        else:
            group, = timing['reservation_groups']
            assert group['samples'] == 1 and group['admission_ms']['max'] == 24
            assert 'EXPRESS_RESERVATION_DURING_OBSERVATION' in gaps
            assert 'ORDINARY_BATCH_BASELINE_MISSING' in gaps
        assert ('EXPRESS_BATCH_DURING_OBSERVATION' in gaps) == (scenario == 'express_part')
        assert ('MULTIPART_COMMIT_UNCONFIRMED' in gaps) == scenario.endswith('_unconfirmed')
        assert ('EXPRESS_COMMIT_DURING_OBSERVATION' in gaps) == (scenario == 'express_commit')


@pytest.mark.parametrize('count,partial,valid', [(121,121,True),(121,120,False),(122,121,False)])
def test_new_upload_simulation_cannot_clear_whole_file_gaps(tmp_path, count, partial, valid):
    bundle, observer = tmp_path/'bundle.zip', tmp_path/'observer.json'
    with ZipFile(bundle, 'w') as archive:
        archive.writestr('runtime.json', json.dumps(dict(build_revision='a'*40, boot_id=BOOT_ID)))
    simulation = dict(stable_polls_by_part_count={'4':count}, partial_only_polls=partial,
                      checkpoint_guard_seconds=5)
    observer.write_text(json.dumps(dict(start=(STAMP-timedelta(minutes=10)).isoformat(),
        end=STAMP.isoformat(), mode='OBSERVE_ONLY', polls=121, states={'STABLE':121},
        build_revision='a'*40, boot_id=BOOT_ID, diagnostics=dict(new_upload_simulation=simulation,
            candidate_file=dict(size_bytes=50_000_000_000, stable_poll_results={'INSUFFICIENT_SLACK':121})))))
    process = subprocess.run([sys.executable, str(ROOT/'scripts/express-pilot-evidence.py'),
                              str(observer), str(bundle), '--express-only'], capture_output=True, text=True)
    if not valid:
        assert process.returncode == 2 and not process.stdout
        return
    assert process.returncode == 0, process.stderr
    report = json.loads(process.stdout)
    assert report['observer']['candidate_file']['new_upload_simulation'] == simulation
    assert 'CANDIDATE_FILE_NEVER_FITS_OBSERVED_SLACK' in report['observer']['gaps']
    assert 'MULTIPART_END_UNMEASURED' in report['operational_checklist']['observer_capacity']
    assert report['pilot_authorized'] is False


@pytest.mark.parametrize('case,expected', [
    ('confirmed', None), ('single', 'MULTIPART_END_NOT_CONFIRMED_ACROSS_MEASUREMENTS'),
    ('checkpoint_gap', 'MULTIPART_END_NOT_CONFIRMED_ACROSS_MEASUREMENTS'),
    ('stale_then_stable', None),
    ('late', 'MULTIPART_NO_PART_FITS_AT_END'), ('unknown', 'MULTIPART_END_UNMEASURED'),
    ('recovering', 'MULTIPART_END_UNMEASURED'), ('guard', 'MULTIPART_GUARD_MISMATCH'),
    ('invalid_tail', 'invalid'), ('short_stable_run', 'invalid'), ('impossible_fit', 'invalid'),
    ('impossible_parts', 'invalid'), ('impossible_streak', 'invalid'), ('wrong_count', 'invalid'),
    ('invalid_flag', 'invalid'), ('invalid_duration', 'invalid'),
])
def test_review_multipart_ending_evidence(tmp_path, case, expected):
    from app import express_shadow as shadow
    from test_express_multipart_shadow import NOW, FILE, point

    # The whole file has no restore deadline, but a nearly expired
    # publication cannot pay for a single part plus its checkpoint.
    bundle, observer = tmp_path/'bundle.zip', tmp_path/'observer.json'
    with ZipFile(bundle, 'w') as archive:
        archive.writestr('runtime.json', json.dumps(dict(build_revision='a'*40, boot_id=BOOT_ID)))
    rows = []
    for i in range(121):
        at = NOW + timedelta(seconds=5*i)
        age = max(0, (i - 115) * 5) if case == 'late' else 0
        basis = NOW if case == 'single' else at - timedelta(seconds=age)
        mib = None if i == 120 and case == 'unknown' else 64
        parts = shadow.candidate_parts(point(slack=None), NOW+timedelta(seconds=age), FILE, mib)
        state = 'RECOVERING' if i == 120 and case == 'recovering' else 'STABLE'
        rows.append(dict(at=at, point=at, basis=basis, latest=basis, state=state,
                         candidate_file_result='WOULD_FIT', reference_file_result='WOULD_FIT',
                         candidate_parts=parts, configured_part_mib=mib))
    if case == 'stale_then_stable':
        rows[1].update(state='NO_ESTIMATE', reason='STALE_SAMPLES')
    if case == 'checkpoint_gap':
        # Positive at both polls but the first-part cutoff fell between them.
        rows[-2]['part_issue_before'] = rows[-1]['point'] - timedelta(seconds=1)
    data = shadow.summarize(rows, explain=True, candidate_bytes=FILE)
    data.update(build_revision='a'*40, boot_id=BOOT_ID)
    diagnostics = data['diagnostics']
    simulation = diagnostics['new_upload_simulation']
    ending = simulation['ending_window']
    if case == 'checkpoint_gap':
        assert ending['polls'] == ending['distinct_measurements'] == 1
        assert diagnostics['candidate_file']['ending_fit']['distinct_measurements'] == 121
    if case == 'guard':
        simulation['checkpoint_guard_seconds'] += 1
    elif case == 'impossible_parts':
        diagnostics['candidate_file']['size_bytes'] = DIRECT_SHA_LIMIT + 1
    elif case == 'impossible_streak':
        diagnostics['ending_stable_run_polls'] = 1
    elif case == 'invalid_tail':
        diagnostics['ending_stable_run_polls'] = 0
        ending.update(parts=None, configured_part_mib=None, polls=0, seconds=0, distinct_measurements=0)
    elif case == 'short_stable_run':
        diagnostics['longest_sampled_stable_run_seconds'] = 300
    elif case == 'impossible_fit':
        diagnostics['candidate_file'].update(size_bytes=4 * 64 * 1024**2,
            stable_poll_results={'INSUFFICIENT_SLACK': 121},
            ending_fit=dict(fits=False, seconds=0, distinct_measurements=0))
        simulation['partial_only_polls'] = 121
    elif case == 'wrong_count':
        ending['parts'] = 3
    elif case == 'invalid_flag':
        ending['polls'] = True
    elif case == 'invalid_duration':
        ending['seconds'] = 601
    observer.write_text(json.dumps(data))
    process = subprocess.run([sys.executable, str(ROOT/'scripts/express-pilot-evidence.py'),
                              str(observer), str(bundle), '--express-only'], capture_output=True, text=True)
    if expected == 'invalid':
        assert process.returncode == 2 and not process.stdout
        return
    assert process.returncode == 0, process.stderr
    report = json.loads(process.stdout)
    gaps = report['operational_checklist'].get('observer_capacity', [])
    assert ('RESTORE_BUDGET_UNAVAILABLE' in gaps) == (case == 'stale_then_stable')
    assert [gap for gap in gaps if gap.startswith('MULTIPART_')] == ([expected] if expected else [])
    assert report['observer']['candidate_file']['new_upload_simulation'] == simulation
    assert not report['pilot_authorized']


@pytest.mark.parametrize('size', [DIRECT_SHA_LIMIT, DIRECT_SHA_LIMIT + 1])
@pytest.mark.parametrize('candidate_count, ending', [
    (120, None), (121, None), (121, dict(fits=False, seconds=0, distinct_measurements=0)),
    (121, dict(fits=True, seconds=10, distinct_measurements=2)),
    (121, dict(fits=False, seconds=10, distinct_measurements=2)),
])
def test_candidate_fit_is_separate_from_reference_and_never_authorizes(tmp_path, candidate_count, ending, size):
    bundle, observer = tmp_path/'bundle.zip', tmp_path/'observer.json'
    with ZipFile(bundle, 'w') as archive:
        archive.writestr('runtime.json', json.dumps(dict(build_revision='a'*40, boot_id=BOOT_ID)))
    stable = 120 if ending is not None and not ending['fits'] else 121
    states = {'STABLE': stable}
    if stable < 121:
        states['RECOVERING'] = 1
    observer.write_text(json.dumps(dict(start=(STAMP-timedelta(minutes=10)).isoformat(),
        end=STAMP.isoformat(), mode='OBSERVE_ONLY', polls=121, states=states,
        build_revision='a'*40, boot_id=BOOT_ID, diagnostics={
            'reference_file': dict(size_bytes=50_000_000_000, stable_poll_results={'INSUFFICIENT_SLACK':stable},
                                   worst_margin_seconds=-1),
            'candidate_file': dict(size_bytes=size, stable_poll_results={'WOULD_FIT':min(candidate_count, stable)},
                                   longest_sampled_fit_run_seconds=600, max_distinct_measurements_in_fit_run=20,
                                   worst_margin_seconds=1, ending_fit=ending)})))
    process = subprocess.run([sys.executable, str(ROOT/'scripts/express-pilot-evidence.py'),
                              str(observer), str(bundle), '--express-only'], capture_output=True, text=True)
    if candidate_count != 121 or (ending and not ending['fits'] and ending['seconds']):
        assert process.returncode == 2 and not process.stdout
        return
    assert process.returncode == 0, process.stderr
    report = json.loads(process.stdout)
    assert report['pilot_authorized'] is False
    assert report['observer']['candidate_file']['stable_poll_results'] == {'WOULD_FIT':stable}
    eligible = size > DIRECT_SHA_LIMIT
    assert report['observer']['candidate_file']['multipart_size_eligible'] is eligible
    assert ('CANDIDATE_BELOW_MULTIPART_MINIMUM' in report['observer']['gaps']) is not eligible
    assert 'REFERENCE_FILE_NEVER_FITS_OBSERVED_SLACK' in report['observer']['gaps']
    assert ('CANDIDATE_ENDING_FIT_UNMEASURED' in report['observer']['gaps']) == (ending is None)
    assert ('CANDIDATE_NOT_FITTING_AT_WINDOW_END' in report['observer']['gaps']) == (
        ending is not None and not ending['fits'])


@pytest.mark.parametrize('scenario, reason', [
    ('prepared', 'SINGLE_OBJECT_SIZE_MATCH'), ('changed_batch', 'PREPARED_SCOPE_CHANGED'),
    ('wrong_cap', 'FIRST_FILE_LIMITS_UNCONFIRMED'),
    ('extra_wave', 'FIRST_FILE_LIMITS_UNCONFIRMED'),
    ('missing_source', 'FIRST_FILE_LIMITS_UNCONFIRMED'),
    ('bool_limit', 'FIRST_FILE_LIMITS_UNCONFIRMED'),
    ('wrong_threshold', 'FIRST_FILE_LIMITS_UNCONFIRMED'),
    ('direct_bytes', 'FIRST_FILE_LIMITS_UNCONFIRMED'),
    ('changed_job', 'PREPARED_SCOPE_CHANGED'), ('started', 'UNSTARTED_SCOPE_UNCONFIRMED'),
    ('old_inspection', 'UNSTARTED_SCOPE_UNCONFIRMED'),
    ('no_prepared_tag', 'PREPARED_SCOPE_UNBOUND'), ('bad_prepared_tag', None),
    ('match', 'SINGLE_OBJECT_SIZE_MATCH'), ('different_size', 'CANDIDATE_SCOPE_SIZE_MISMATCH'),
    ('multiple', 'CANDIDATE_SCOPE_NOT_SINGLETON'), ('missing_candidate', 'CANDIDATE_MEASUREMENT_MISSING'),
    ('small', 'CANDIDATE_SCOPE_NOT_MULTIPART'), ('invalid', None),
    ('other_build', 'CANDIDATE_SCOPE_RUNTIME_MISMATCH'), ('other_boot', 'CANDIDATE_SCOPE_RUNTIME_MISMATCH'),
    ('old_scope', 'CANDIDATE_SCOPE_RUNTIME_UNCONFIRMED'),
    ('before_observer_end', 'CANDIDATE_SCOPE_CAPTURE_BEFORE_OBSERVER_END'),
    ('no_capture_time', 'CANDIDATE_SCOPE_CAPTURE_TIME_UNCONFIRMED'),
    ('legacy', 'FIRST_FILE_BINDING_UNCONFIRMED'), ('generic', 'FIRST_FILE_BINDING_UNCONFIRMED'),
    ('malformed', 'FIRST_FILE_BINDING_UNCONFIRMED'),
    ('different_file', 'FIRST_FILE_OBSERVATION_MISMATCH'),
    ('size_only', 'FIRST_FILE_OBSERVATION_UNBOUND'),
    ('old_binding', 'FIRST_FILE_OBSERVATION_UNBOUND'),
])
def test_candidate_scope_pairing_checks_same_file_without_disclosing_it(tmp_path, scenario, reason):
    bundle, observer, scope = (tmp_path/name for name in ('bundle.zip', 'observer.json', 'scope.json'))
    with ZipFile(bundle, 'w') as archive:
        archive.writestr('runtime.json', json.dumps(dict(build_revision='a'*40, boot_id=BOOT_ID)))
    size = DIRECT_SHA_LIMIT if scenario == 'small' else 50_000_000_000
    candidate = dict(size_bytes=size, stable_poll_results={'WOULD_FIT': 121},
        longest_sampled_fit_run_seconds=600, max_distinct_measurements_in_fit_run=20,
        ending_fit={'fits': True, 'seconds': 600, 'distinct_measurements': 20})
    if scenario != 'size_only':
        candidate['observation_tag'] = 'c'*64
    prepared = scenario in ('prepared', 'wrong_cap', 'extra_wave', 'changed_batch', 'changed_job', 'started', 'old_inspection',
                            'no_prepared_tag', 'bad_prepared_tag')
    if scenario == 'bad_prepared_tag':
        candidate['prepared_scope_tag'] = None
    elif prepared and scenario != 'no_prepared_tag':
        from app.express_sample_contract import prepared_observation_tag
        candidate['prepared_scope_tag'] = prepared_observation_tag('f'*64, 'c'*64, 1, size)
    observer.write_text(json.dumps(dict(start=(STAMP-timedelta(minutes=10)).isoformat(),
        end=STAMP.isoformat(), mode='OBSERVE_ONLY', polls=121, states={'STABLE': 121},
        build_revision='a'*40, boot_id=BOOT_ID,
        diagnostics={} if scenario == 'missing_candidate' else {'candidate_file': candidate})))
    scope.write_text(json.dumps(dict(scope_matches=scenario != 'invalid', pilot_authorized=False,
        reason='MATCH', scope_format=1, scope_fingerprint=('e' if scenario == 'changed_batch' else 'f')*64,
        job_id=2 if scenario == 'changed_job' else 1,
        source_id=None if scenario == 'missing_source' else 12, project_id=7,
        max_bytes=size + (scenario == 'wrong_cap'), max_objects=True if scenario == 'bool_limit' else 1,
        waves=2 if scenario == 'extra_wave' else 1, below_multipart_objects=0,
        below_multipart_bytes=1 if scenario == 'direct_bytes' else 0,
        direct_copy_limit_bytes=DIRECT_SHA_LIMIT + (scenario == 'wrong_threshold'),
        **(dict(preparation_authorized=False, unstarted_checked=scenario != 'started')
           if prepared and scenario != 'old_inspection' else {}),
        objects=2 if scenario == 'multiple' else 1, bytes=size + (scenario == 'different_size'),
        build_revision=None if scenario == 'old_scope' else ('b' if scenario == 'other_build' else 'a')*40,
        boot_id='a' + BOOT_ID[1:] if scenario == 'other_boot' else BOOT_ID,
        captured_at=None if scenario == 'no_capture_time' else (
            STAMP + timedelta(seconds=-1 if scenario == 'before_observer_end' else 1)).isoformat(),
        all_objects_multipart=scenario != 'small', prefix='do-not-output',
        observation_tag=None if scenario == 'old_binding' else ('d' if scenario == 'different_file' else 'c')*64,
        **({} if scenario == 'legacy' else dict(first_file_checked=(
            'false' if scenario == 'malformed' else scenario != 'generic'))))))
    process = subprocess.run([sys.executable, str(ROOT/'scripts/express-pilot-evidence.py'),
        str(observer), str(bundle), '--express-only', '--candidate-scope', str(scope)],
        capture_output=True, text=True)
    if reason is None:
        assert process.returncode == 2 and not process.stdout
        return
    assert process.returncode == 0, process.stderr
    report = json.loads(process.stdout)
    assert not report['pilot_authorized']
    assert report['candidate_scope']['reason'] == reason
    assert report['candidate_scope']['size_matches'] is (
        prepared or reason == 'FIRST_FILE_LIMITS_UNCONFIRMED' or scenario in ('match', 'small', 'before_observer_end', 'no_capture_time',
                     'legacy', 'generic', 'malformed', 'different_file', 'size_only', 'old_binding'))
    matched = scenario in ('match', 'prepared')
    if prepared:
        assert candidate.get('prepared_scope_tag', 'missing-tag') not in process.stdout
        assert report['candidate_scope']['prepared_scope_matches'] is matched
    assert (reason in report['gaps']) is not matched
    check = report['operational_checklist']
    assert check.get('candidate_scope') == (None if matched else [reason])
    assert 'OPERATIONAL_ROLLBACK_REHEARSAL' in check['required_manual_checks']
    assert 'evidence_pairing' not in check
    assert 'do-not-output' not in process.stdout and 'f'*64 not in process.stdout
    assert 'c'*64 not in process.stdout and 'd'*64 not in process.stdout


def test_review_rechecks_rollback_csvs_without_authorizing_resume(tmp_path):
    before, after = tmp_path/'before.csv', tmp_path/'after.csv'
    observer, bundle = tmp_path/'observer.json', tmp_path/'bundle.zip'
    fingerprint = 'a'*64
    row = dict(evidence_format=15, run_ownership_verified='t', operator_pauses=0,
        owner_holds_fingerprint=fingerprint, global_drain_fingerprint=fingerprint,
        job_id=1, requested_job_id=1, truncated='f', maintenance_active='t',
        preparation_off='t', dispatch_off='t', authorization_fingerprint=fingerprint,
        discovery_scope_fingerprint=fingerprint,
        import_membership=json.dumps(dict(items=0, fingerprint=fingerprint)),
        sei_preparation=json.dumps(dict(tasks=0, receipts=0, fingerprint=fingerprint)),
        maintenance_workers_held='t', active_discovery_lease='f', active_transfer_leases=0, non_p0_waves=0,
        aws_restore_evidence='f', maintenance_execution_id='c'*32, maintenance_target_revision='a'*40,
        revision=1, current_configuration_revision=1, discovery_attempts=1, checkpoint_pages_completed=1,
        checkpoint_objects_observed=1, checkpoint_bytes_observed=50, waves=0, configuration_id=4, generation=2,
        schema_revision=171, state='LISTING', discovery_state='READY', has_cursor='t',
        cursor_fingerprint=fingerprint, configuration_scope_fingerprint=fingerprint,
        wave_membership_fingerprint=fingerprint, queue_membership_fingerprint=fingerprint,
        multipart_uploads_fingerprint=fingerprint, schema_lineage_fingerprint=fingerprint, queue='{}',
        express_lane_fence=json.dumps(dict(reserved=False, in_batch=False, commit_intent=False,
            part_requests=0, fingerprint=fingerprint)),
        decision_history=json.dumps(dict(records=0, fingerprint=fingerprint)),
        unconfirmed_creates=json.dumps(dict(items=0, fingerprint=fingerprint)),
        multipart_parts=json.dumps(dict(parts=0, parked_parts=0, parts_fingerprint=fingerprint)),
        staged_discovery=json.dumps(dict(items=1, fingerprint=fingerprint)))

    def write(path, **fields):
        entry = dict(row, **fields)
        entry.setdefault('worker_revision', entry['maintenance_target_revision']
                         if entry['maintenance_state'] == 'PAUSED_AFTER_UPDATE' else 'e'*40)
        with path.open('w', newline='') as handle:
            writer = csv.DictWriter(handle, entry)
            writer.writeheader()
            writer.writerow(entry)

    write(before, captured_at=STAMP.isoformat(), maintenance_state='QUIESCENT', expected_update_succeeded='')
    write(after, captured_at=(STAMP+timedelta(seconds=1)).isoformat(),
          maintenance_state='PAUSED_AFTER_UPDATE', expected_update_succeeded='t')
    observer.write_text(json.dumps(dict(start=(STAMP-timedelta(minutes=10)).isoformat(), end=STAMP.isoformat(),
        mode='OBSERVE_ONLY', polls=121, states={'AT_RISK':121}, build_revision='a'*40, boot_id=BOOT_ID)))
    with ZipFile(bundle, 'w') as archive:
        archive.writestr('runtime.json', json.dumps(dict(build_revision='a'*40, boot_id=BOOT_ID)))

    def review(discovery, multipart):
        process = subprocess.run([sys.executable, str(ROOT/'scripts/express-pilot-evidence.py'),
            str(observer), str(bundle), '--express-only', '--rollback-discovery', *map(str, discovery),
            '--rollback-multipart', *map(str, multipart)], capture_output=True, text=True)
        assert process.returncode == 0, process.stderr
        assert row['maintenance_execution_id'] not in process.stdout
        return json.loads(process.stdout)

    report = review((before, after), (before, after))
    assert report['rollback_database_evidence']['staged_discovery']['state'] == 'PRESERVED'
    assert report['rollback_database_evidence']['staged_discovery']['target_revision_matches'] is True
    assert report['rollback_database_evidence']['staged_discovery']['baseline_coverage']['discovery_cursor']
    assert report['rollback_database_evidence']['parked_multipart']['state'] == 'INSUFFICIENT_COVERAGE'
    assert report['operational_checklist']['rollback_database_evidence'] == {
        'parked_multipart': 'INSUFFICIENT_COVERAGE'}
    assert 'OPERATIONAL_ROLLBACK_REHEARSAL' in report['operational_checklist']['required_manual_checks']
    assert not report['pilot_authorized']
    report = review((before, after), (after, before))
    assert report['rollback_database_evidence']['parked_multipart']['state'] == 'INVALID_CAPTURE'
    for invalid in (dict(sei_preparation=json.dumps(dict(tasks=0, receipts=1, fingerprint=fingerprint))),
                    dict(multipart_parts=json.dumps(dict(parts=1, parked_parts=1, parts_fingerprint=fingerprint))),
                    dict(multipart_parts=json.dumps(dict(parts=20001, parked_parts=0, parts_fingerprint=fingerprint))),
                    dict(import_membership=json.dumps(dict(items=10001, fingerprint=fingerprint))),
                    dict(sei_preparation=''), dict(import_membership=''),
                    dict(discovery_scope_fingerprint=''), dict(evidence_format=14), dict(schema_revision=170),
                    dict(owner_holds_fingerprint=''), dict(global_drain_fingerprint=''), dict(operator_pauses=1),
                    dict(run_ownership_verified='f'), dict(run_ownership_verified=''),
                    dict(worker_revision=''), dict(worker_revision='f'*40), dict(maintenance_workers_held='f'),
                    dict(authorization_fingerprint=''), dict(preparation_off='f'), dict(dispatch_off='f')):
        write(after, captured_at=(STAMP+timedelta(seconds=1)).isoformat(),
              maintenance_state='PAUSED_AFTER_UPDATE', expected_update_succeeded='t', **invalid)
        report = review((before, after), (before, after))
        assert report['rollback_database_evidence']['staged_discovery']['state'] == 'INVALID_CAPTURE'
        assert not report['pilot_authorized']
    write(after, captured_at=(STAMP+timedelta(seconds=1)).isoformat(),
          maintenance_state='PAUSED_AFTER_UPDATE', expected_update_succeeded='t',
          discovery_scope_fingerprint='f'*64)
    report = review((before, after), (before, after))
    discovery = report['rollback_database_evidence']['staged_discovery']
    assert discovery['state'] == 'CHANGED' and not report['pilot_authorized']
    assert discovery['changed_fields'] == ['discovery_scope_fingerprint']
    assert 'f'*64 not in str(report)
    row['maintenance_target_revision'] = 'b'*40
    write(before, captured_at=STAMP.isoformat(), maintenance_state='QUIESCENT', expected_update_succeeded='')
    write(after, captured_at=(STAMP+timedelta(seconds=1)).isoformat(),
          maintenance_state='PAUSED_AFTER_UPDATE', expected_update_succeeded='t')
    report = review((before, after), (before, after))
    assert report['rollback_database_evidence']['staged_discovery']['state'] == 'TARGET_REVISION_MISMATCH'
    assert report['rollback_database_evidence']['staged_discovery']['target_revision_matches'] is False

    row.update(job_id=2, requested_job_id=2, maintenance_target_revision='a'*40,
               queue=json.dumps(dict(MULTIPART_RESUME=dict(items=1, bytes=50, attempts=1,
                                                          checkpoints=1, transfer_stamps=0))),
               multipart_parts=json.dumps(dict(parts=1, parked_parts=1, parts_fingerprint=fingerprint)))
    multipart_before, multipart_after = tmp_path/'multipart-before.csv', tmp_path/'multipart-after.csv'
    write(multipart_before, captured_at=STAMP.isoformat(), maintenance_state='QUIESCENT',
          expected_update_succeeded='')
    write(multipart_after, captured_at=(STAMP+timedelta(seconds=1)).isoformat(),
          maintenance_state='PAUSED_AFTER_UPDATE', expected_update_succeeded='t')
    row.update(job_id=1, requested_job_id=1, maintenance_execution_id='d'*32)
    write(before, captured_at=STAMP.isoformat(), maintenance_state='QUIESCENT', expected_update_succeeded='')
    write(after, captured_at=(STAMP+timedelta(seconds=1)).isoformat(),
          maintenance_state='PAUSED_AFTER_UPDATE', expected_update_succeeded='t')
    report = review((before, after), (multipart_before, multipart_after))
    assert report['rollback_capture_pairing'] == 'SEPARATE_MAINTENANCE_EXECUTIONS'
    assert report['operational_checklist']['rollback_database_evidence'] == {
        'pairing': 'SEPARATE_MAINTENANCE_EXECUTIONS'}
    assert 'OPERATIONAL_ROLLBACK_REHEARSAL' in report['operational_checklist']['required_manual_checks']
    row['maintenance_execution_id'] = 'c'*32
    write(before, captured_at=STAMP.isoformat(), maintenance_state='QUIESCENT', expected_update_succeeded='')
    write(after, captured_at=(STAMP+timedelta(seconds=1)).isoformat(),
          maintenance_state='PAUSED_AFTER_UPDATE', expected_update_succeeded='t')
    report = review((before, after), (multipart_before, multipart_after))
    assert report['rollback_capture_pairing'] == 'SAME_MAINTENANCE_EXECUTION'
    assert not report['pilot_authorized']
    assert 'rollback_database_evidence' not in report['operational_checklist']
    # A same-build restart can preserve every byte without exercising a rollback.
    for path, job in ((before, 1), (multipart_before, 2)):
        write(path, captured_at=STAMP.isoformat(), maintenance_state='QUIESCENT',
              expected_update_succeeded='', job_id=job, requested_job_id=job, worker_revision='a'*40)
    report = review((before, after), (multipart_before, multipart_after))
    assert report['rollback_capture_pairing'] == 'UNCHANGED_WORKER_REVISION'
    assert report['operational_checklist']['rollback_database_evidence'] == {
        'pairing': 'UNCHANGED_WORKER_REVISION'}
    assert all(item['state'] == 'PRESERVED' for item in report['rollback_database_evidence'].values())
    assert not report['pilot_authorized']
    write(multipart_before, captured_at=STAMP.isoformat(), maintenance_state='QUIESCENT',
          expected_update_succeeded='', job_id=2, requested_job_id=2)
    for changes, offset in (
        (dict(worker_revision='d'*40), 0),
        (dict(revision=2, current_configuration_revision=2), 0),
        (dict(configuration_scope_fingerprint='b'*64), 0),
        (dict(generation=3), 0),
        (dict(schema_revision=172), 0),
        (dict(authorization_fingerprint='b'*64), 0),
        (dict(global_drain_fingerprint='b'*64), 0),
        (dict(owner_holds_fingerprint='b'*64), 0),
        (dict(schema_lineage_fingerprint='b'*64), 0),
        (dict(express_lane_fence=json.dumps(dict(reserved=True, in_batch=False, commit_intent=False,
                                               part_requests=0, fingerprint='b'*64))), 0),
        (dict(job_id=2, requested_job_id=2), 0),
        ({}, 1),  # The second baseline cannot coincide with an after-update snapshot.
        ({}, 2),
    ):
        start = STAMP + timedelta(seconds=offset)
        write(before, captured_at=start.isoformat(), maintenance_state='QUIESCENT',
              expected_update_succeeded='', **changes)
        changes.pop('worker_revision', None)
        write(after, captured_at=(start+timedelta(seconds=1)).isoformat(),
              maintenance_state='PAUSED_AFTER_UPDATE', expected_update_succeeded='t', **changes)
        report = review((before, after), (multipart_before, multipart_after))
        assert report['rollback_capture_pairing'] == 'INCONSISTENT_MAINTENANCE_EVIDENCE'
        assert 'b'*64 not in json.dumps(report)
        assert report['operational_checklist']['rollback_database_evidence'] == {
            'pairing': 'INCONSISTENT_MAINTENANCE_EVIDENCE'}
        assert not report['pilot_authorized']

    # Job-specific scope and independent configurations need not match.
    for path, phase, offset in ((before, 'QUIESCENT', 0), (after, 'PAUSED_AFTER_UPDATE', 1)):
        write(path, captured_at=(STAMP+timedelta(seconds=offset)).isoformat(),
              maintenance_state=phase, expected_update_succeeded='t' if offset else '',
              configuration_id=5, revision=2, current_configuration_revision=2,
              configuration_scope_fingerprint='b'*64, discovery_scope_fingerprint='c'*64)
    report = review((before, after), (multipart_before, multipart_after))
    assert report['rollback_capture_pairing'] == 'SAME_MAINTENANCE_EXECUTION'
    assert 'b'*64 not in json.dumps(report)

    def capture_with_reservation(left, right, job, owns):
        fence = json.dumps(dict(reserved=True, in_batch=owns, commit_intent=False,
                                part_requests=1, fingerprint='f'*64))
        fields = dict(job_id=job, requested_job_id=job, express_lane_fence=fence)
        write(left, captured_at=STAMP.isoformat(), maintenance_state='QUIESCENT',
              expected_update_succeeded='', **fields)
        write(right, captured_at=(STAMP+timedelta(seconds=1)).isoformat(),
              maintenance_state='PAUSED_AFTER_UPDATE', expected_update_succeeded='t', **fields)

    capture_with_reservation(multipart_before, multipart_after, 2, True)
    capture_with_reservation(before, after, 1, False)
    report = review((before, after), (multipart_before, multipart_after))
    assert report['rollback_capture_pairing'] == 'SAME_MAINTENANCE_EXECUTION'
    assert 'f'*64 not in json.dumps(report)
    capture_with_reservation(before, after, 1, True)
    report = review((before, after), (multipart_before, multipart_after))
    assert report['rollback_capture_pairing'] == 'INCONSISTENT_MAINTENANCE_EVIDENCE'


@pytest.mark.parametrize('change', ['valid', 'bad_age', 'bad_cost', 'missing_cost', 'expired', 'wrong_margin'])
def test_file_shortfall_reconciles_age_and_protected_load(tmp_path, change):
    observer, bundle = tmp_path/'observer.json', tmp_path/'bundle.zip'
    bundle_file(bundle)
    published = STAMP - timedelta(seconds=2)
    window = dict(checked_at=STAMP.isoformat(), published_at=published.isoformat(),
        valid_until=(published+timedelta(seconds=30)).isoformat(),
        window_expires_at=(published+timedelta(seconds=3620)).isoformat(),
        cumulative_bytes=90_000_000, slack_seconds=10, conservative_mbps=72,
        cost_inputs=dict(additional_occupied_bytes=0, margin_seconds=3600))
    candidate = dict(size_bytes=72_000_000, stable_poll_results={'INSUFFICIENT_SLACK':121},
                     worst_margin_seconds=0, shortfall_window=window)
    if change == 'bad_age':
        window['checked_at'] = published.isoformat()
    elif change == 'bad_cost':
        window['cost_inputs']['additional_occupied_bytes'] = 1
    elif change == 'missing_cost':
        del window['cost_inputs']
    elif change == 'expired':
        window['valid_until'] = STAMP.isoformat()
    elif change == 'wrong_margin':
        candidate['worst_margin_seconds'] = -1
    observer.write_text(json.dumps(dict(start=(STAMP-timedelta(minutes=10)).isoformat(),
        end=STAMP.isoformat(), mode='OBSERVE_ONLY', polls=121, states={'STABLE':121},
        build_revision='a'*40, boot_id=BOOT_ID, diagnostics=dict(candidate_file=candidate))))
    result = subprocess.run([sys.executable, str(ROOT/'scripts/express-pilot-evidence.py'),
        str(observer), str(bundle), '--express-only'], capture_output=True, text=True)
    if change != 'valid':
        assert result.returncode == 2 and not result.stdout
        return
    assert result.returncode == 0, result.stderr
    report = json.loads(result.stdout)['observer']
    assert report['critical_window'] is None and 'RESTORE_RISK_OBSERVED' not in report['gaps']
    deadline = report['candidate_file']['shortfall_window']
    assert deadline['age_seconds'] == 2 and deadline['file_copy_seconds'] == 8
    assert deadline['protected_load']['copy_seconds'] == 10


@pytest.mark.parametrize('extra,margin,slack,valid', [
    (18_000_000, 3600, 0, True), (0, 3602, 0, True),
    (18_000_000, 3602, -2, True),
    (18_000_001, 3600, -1, True), (18_000_000, 3600, -1, False),
    (True, 3602, -1, False), (0, -1, 0, False), (None, 3602, 0, False),
])
def test_review_reconciles_protected_load_at_publication(tmp_path, extra, margin, slack, valid):
    observer, bundle = tmp_path/'observer.json', tmp_path/'bundle.zip'
    bundle_file(bundle)
    published = STAMP - timedelta(seconds=3)
    window = dict(checked_at=STAMP.isoformat(), published_at=published.isoformat(),
        valid_until=(published+timedelta(seconds=30)).isoformat(),
        window_expires_at=(published+timedelta(seconds=3610)).isoformat(),
        cumulative_bytes=72_000_000, slack_seconds=slack, conservative_mbps=72,
        cost_inputs=dict(additional_occupied_bytes=extra, margin_seconds=margin))
    observer.write_text(json.dumps(dict(start=(STAMP-timedelta(minutes=10)).isoformat(),
        end=STAMP.isoformat(), mode='OBSERVE_ONLY', polls=121, states={'AT_RISK': 121},
        build_revision='a'*40, boot_id=BOOT_ID, diagnostics=dict(worst_at_risk_window=window))))
    result = subprocess.run([sys.executable, str(ROOT/'scripts/express-pilot-evidence.py'),
        str(observer), str(bundle), '--express-only'], capture_output=True, text=True)
    if not valid:
        assert result.returncode == 2 and not result.stdout
        return
    assert result.returncode == 0, result.stderr
    report = json.loads(result.stdout)['observer']
    assert 'RESTORE_RISK_OBSERVED' in report['gaps']
    critical = report['critical_window']
    assert critical['backlog_only']['seconds_to_deadline'] == 3607
    cost = critical['protected_load']
    assert cost['charged_bytes'] == 72_000_000 + extra
    assert cost['copy_seconds'] == 3610 - margin - slack
    assert cost['slack_without_occupancy_seconds'] == 3610 - margin - 8
    assert cost['occupancy_tipped_window'] is (3610 - margin > 8)


@pytest.mark.parametrize('reason', ['INTERRUPTED_SUBMISSION', 'private value', ['OVERLAPPING_EXPIRY']])
def test_partial_pressure_evidence_only_accepts_known_reason_codes(tmp_path, reason):
    observer, bundle = tmp_path/'observer.json', tmp_path/'bundle.zip'
    bundle_file(bundle)
    window = dict(checked_at=STAMP.isoformat(), published_at=STAMP.isoformat(),
        valid_until=(STAMP+timedelta(seconds=30)).isoformat(),
        window_expires_at=(STAMP+timedelta(seconds=3610)).isoformat(),
        cumulative_bytes=90_000_000, slack_seconds=0, conservative_mbps=72,
        pending_uncertainty=reason)
    observer.write_text(json.dumps(dict(start=(STAMP-timedelta(minutes=10)).isoformat(),
        end=STAMP.isoformat(), mode='OBSERVE_ONLY', polls=121, states={'AT_RISK': 121},
        build_revision='a'*40, boot_id=BOOT_ID, diagnostics=dict(worst_at_risk_window=window))))
    result = subprocess.run([sys.executable, str(ROOT/'scripts/express-pilot-evidence.py'),
        str(observer), str(bundle), '--express-only'], capture_output=True, text=True)
    if reason != 'INTERRUPTED_SUBMISSION':
        assert result.returncode == 2 and not result.stdout and 'private value' not in result.stderr
        return
    assert result.returncode == 0, result.stderr
    report = json.loads(result.stdout)['observer']
    assert report['critical_window']['pending_uncertainty'] == reason
    assert 'RESTORE_RISK_OBSERVED' in report['gaps']


def bundle_file(path, build='a'*40, *, verified=True, scenario=None):
    samples = [dict(at=(STAMP-timedelta(seconds=second)).isoformat(), method='GET', path='/api/'+family,
                    reader_scope='GLOBAL', reader_mode='PERSISTED', status_code=200, elapsed_ms=100)
               for family in GLOBAL_PANELS for second in range(0, 601, 30)]
    panels = [dict(family=family, scope='global', route_policy='ON', snapshot_present=True,
                   snapshot_generation_matches=True, snapshot_contract_matches=True,
                   route_verified_version=100, snapshot_version=120,
                   route_verified_at=(STAMP-timedelta(minutes=12)).isoformat())
              for family in GLOBAL_PANELS]
    if not verified:
        panels[0].pop('route_verified_at')
        panels[1]['snapshot_version'] = 99
        panels[2]['route_verified_at'] = (STAMP+timedelta(minutes=1)).isoformat()
    if scenario == 'late_verification':
        panels[0]['route_verified_at'] = (STAMP-timedelta(minutes=5)).isoformat()
        panels[1]['route_verified_at'] = STAMP.isoformat()
    if scenario == 'slow_queue':
        for sample in samples:
            if sample['path'] == '/api/transfer-queue':
                sample['elapsed_ms'] = 500
    if scenario == 'waiting_queue':
        samples.append(dict(at=STAMP.isoformat(), method='GET', path='/api/transfer-queue',
                            reader_scope='GLOBAL', reader_mode='WAITING', status_code=202, elapsed_ms=5))
    control = dict(capture_enabled=True, baseline_complete=True, consecutive_failures=0)
    early_capture = scenario in ('early_control', 'early_control_with_failure')
    control_at = STAMP - timedelta(seconds=5) if early_capture else STAMP
    if scenario in ('consolidator_error', 'old_consolidator_error', 'early_control_with_failure'):
        age = 11 if scenario == 'old_consolidator_error' else 1
        control.update(last_error_at=(STAMP-timedelta(minutes=age)).isoformat(),
                       last_error_code='STATEMENT_CANCELED')
    with ZipFile(path, 'w') as archive:
        capture_time = STAMP + timedelta(minutes=2) if scenario == 'delayed_bundle' else STAMP
        timing = dict(captured_at=capture_time.isoformat(), samples=samples)
        if scenario == 'http_restart':
            started = STAMP - timedelta(minutes=7)
            timing.update(timing_started_at=started.isoformat(),
                          samples=[sample for sample in samples if sample['at'] >= started.isoformat()])
        if scenario == 'global_slice':
            timing.update(global_panel_samples=samples, samples=samples[-1:])
        if scenario == 'empty_timing_history':
            timing.update(global_panel_samples=[], samples=[])
        if scenario in ('unavailable_timing', 'missing_timing'):
            archive.writestr('manifest.json', json.dumps(dict(
                format='raijin-diagnostic-bundle/v1', partial=True,
                unavailable_datasets=['api-latency.json'], capture_finished_at=capture_time.isoformat())))
        if scenario == 'unavailable_timing':
            timing = dict(available=False, reason='DIAGNOSTIC_DATASET_UNAVAILABLE')
        if scenario != 'missing_timing':
            archive.writestr('api-latency.json', json.dumps(timing))
        archive.writestr('async-read-metadata.json', json.dumps(dict(
            available=True, panels=panels, observed_at=control_at.isoformat(),
            control=None if scenario == 'missing_control' else control)))
        if build is not None:
            archive.writestr('runtime.json', json.dumps(dict(build_revision=build, boot_id=BOOT_ID,
                                                            settings={'secret': 'not-output'})))
        if scenario in ('lane_window', 'lane_before_observer'):
            captured = STAMP + timedelta(seconds=30 if scenario == 'lane_window' else -10)
            archive.writestr('manifest.json', json.dumps(dict(capture_finished_at=captured.isoformat())))
            archive.writestr('runtime-lane-measurements.json', json.dumps(dict(
                available=True, coverage=dict(more=True), rows=[
                    dict(observed_at=(STAMP-timedelta(seconds=age)).isoformat(), aggregate_mbps=300)
                    for age in ((-10, 10, 30, 50, 610) if scenario == 'lane_window' else (20, 40, 610))
                ])))


@pytest.mark.parametrize('scenario', ['stable', 'risk', 'overlap', 'old', 'idle', 'expired',
                                     'mismatch', 'legacy', 'missing_bundle_build', 'boot_mismatch', 'boot_unknown', 'unverified',
                                     'slow_queue', 'waiting_queue', 'missing_control', 'consolidator_error',
                                     'old_consolidator_error', 'early_control', 'early_control_with_failure', 'http_restart',
                                     'lane_window', 'lane_before_observer', 'reference_held', 'reference_missing',
                                     'reference_wrong_size', 'reference_isolated_fit', 'reference_repeated_point',
                                     'invalid_fit_duration', 'delayed_bundle',
                                     'late_verification', 'global_slice', *NO_TIMING,
                                     'invalid', 'invalid_delay', 'invalid_breakdown', 'invalid_freshness',
                                     'invalid_early_visibility',
                                     'no_estimate', 'invalid_reason_count', 'invalid_reason_name'])
def test_review_is_never_authorization(tmp_path, scenario):
    observer, bundle = tmp_path/'shadow.json', tmp_path/'bundle.zip'
    bundle_file(bundle, None if scenario == 'missing_bundle_build' else 'a'*40,
                verified=scenario != 'unverified', scenario=scenario)
    end = STAMP - timedelta(minutes={'old': 20, 'overlap': 5}.get(scenario, 0))
    summary = dict(start=(end-timedelta(minutes=10)).isoformat(), end=end.isoformat(), polls=121,
                   mode='OBSERVE_ONLY', states={'STABLE': 121}, diagnostics={},
                   latest_inputs_seen=24, observed_inputs=23, first_seen_p95_s=12.75,
                   build_revision='b'*40 if scenario == 'mismatch' else 'a'*40,
                   boot_id=BOOT_ID)
    if scenario == 'boot_mismatch':
        summary['boot_id'] = 'a' + BOOT_ID[1:]
    if scenario == 'boot_unknown':
        summary.pop('boot_id')
    if scenario == 'legacy':
        summary.pop('build_revision')
    if scenario == 'stable':
        summary['diagnostics'].update(longest_sampled_stable_run_seconds=600, ending_stable_run_polls=121,
                                     interrupted_poll_gaps=0, max_poll_gap_seconds=5)
    if scenario == 'reference_held':
        summary['diagnostics']['reference_file'] = dict(
            size_bytes=50_000_000_000, stable_poll_results={'INSUFFICIENT_SLACK': 121},
            worst_margin_seconds=-123)
    if scenario in ('risk', 'invalid_breakdown'):
        summary['states'] = {'AT_RISK': 121}
        summary['diagnostics']['worst_at_risk_window'] = dict(
            checked_at=end.isoformat(), published_at=end.isoformat(),
            valid_until=(end+timedelta(seconds=15)).isoformat(),
            window_expires_at=(end+timedelta(hours=2)).isoformat(),
            cumulative_bytes=10**12, slack_seconds=-60, conservative_mbps=300,
            window_bytes=7*10**11,
            window_pending_restore_bytes=8*10**11 if scenario == 'invalid_breakdown' else 4*10**11)
        if scenario == 'risk':
            summary['diagnostics']['worst_at_risk_window']['wave_breakdown'] = {
                'wave_count': 2, 'other_bytes': 0,
                'waves': [dict(wave_id=10, restored_bytes=3*10**11, pending_bytes=4*10**11),
                          dict(wave_id=11, restored_bytes=3*10**11, pending_bytes=0)],
            }
        summary['diagnostics'].update(at_risk_without_valid_window=3, at_risk_with_newer_input=7,
                                     changed_inputs_without_newer_timestamp={'AT_RISK': 5})
    if scenario == 'invalid':
        summary['polls'] = 1
    if scenario == 'invalid_delay':
        summary['first_seen_p95_s'] = -1
    if scenario == 'idle':
        summary.update(latest_inputs_seen=0, observed_inputs=0, first_seen_p95_s=None)
    if scenario in ('expired', 'invalid_freshness', 'invalid_early_visibility'):
        summary['states'] = {'STABLE': 120, 'EXPIRED': 1}
        summary['diagnostics'].update(max_expired_by_seconds=4.5,
                                      expired_reasons={'AT_RISK': 1},
                                      expired_with_newer_input_seen_before_expiry=2 if scenario == 'invalid_early_visibility' else 1,
                                      expired_with_newer_input=2 if scenario == 'invalid_freshness' else 1)
    if scenario in ('no_estimate', 'invalid_reason_count', 'invalid_reason_name'):
        summary['states'] = {'STABLE': 110, 'NO_ESTIMATE': 11}
        summary['diagnostics']['no_estimate_reasons'] = {
            'PENDING_RESTORE_UNCERTAIN': 3 if scenario == 'invalid_reason_count' else 4,
            'private-value' if scenario == 'invalid_reason_name' else 'BANDWIDTH_LIMIT_CHANGED': 7,
        }
        summary['diagnostics']['pending_uncertainty_reasons'] = {'OVERLAPPING_EXPIRY': 4}
    if scenario not in ('reference_held', 'reference_missing'):
        summary['diagnostics']['reference_file'] = dict(
            size_bytes=5_000_000_000 if scenario == 'reference_wrong_size' else 50_000_000_000,
            stable_poll_results={'WOULD_FIT': summary['states']['STABLE']} if summary['states'].get('STABLE') else {},
            worst_margin_seconds=None)
    if scenario in ('reference_isolated_fit', 'invalid_fit_duration'):
        summary['diagnostics']['reference_file'].update(
            stable_poll_results={'WOULD_FIT': 1, 'INSUFFICIENT_SLACK': 120},
            longest_sampled_fit_run_seconds=1 if scenario == 'invalid_fit_duration' else 0)
    if scenario == 'reference_repeated_point':
        summary['diagnostics']['reference_file'].update(
            longest_sampled_fit_run_seconds=5, max_distinct_measurements_in_fit_run=1)
    observer.write_text(json.dumps(summary))
    process = subprocess.run([sys.executable, str(ROOT/'scripts/express-pilot-evidence.py'),
                              str(observer), str(bundle)], capture_output=True, text=True)
    if scenario.startswith('invalid'):
        assert process.returncode == 2 and not process.stdout
        return
    assert process.returncode == 0, process.stderr
    report = json.loads(process.stdout)
    if scenario == 'stable':
        assert report['observer']['sampled_stability'] == dict(longest_run_seconds=600, ending_run_polls=121,
            interrupted_poll_gaps=0, max_poll_gap_seconds=5)
    if scenario == 'no_estimate':
        assert report['observer']['budget_reasons']['no_estimate'] == {
            'PENDING_RESTORE_UNCERTAIN': 4, 'BANDWIDTH_LIMIT_CHANGED': 7,
        }
        assert report['observer']['budget_reasons']['pending_uncertainty'] == {'OVERLAPPING_EXPIRY': 4}
    if scenario == 'expired':
        assert report['observer']['budget_reasons']['expired'] == {'AT_RISK': 1}
    assert report['pilot_authorized'] is False and len(report['manual_review_required']) == 6
    assert 'UI_ASYNC_ACCEPTANCE_REVIEW' in report['operational_checklist']['required_manual_checks']
    assert 'not-output' not in process.stdout
    assert BOOT_ID not in process.stdout
    assert report['vm_boot_matches'] is (None if scenario in ('boot_unknown', 'missing_bundle_build')
                                         else scenario != 'boot_mismatch')
    lane = report['lane_cadence']
    if scenario == 'lane_window':
        assert lane['samples'] == 3 and lane['gap_p95_s'] == 20
        assert lane['newest_age_s'] == 10 and lane['retention_reaches_window_start']
        assert lane['first_sample_delay_s'] == 550
        assert lane['longest_unobserved_interval_s'] == 550
        assert report['lane_cadence_gaps'] == [
            'LANE_WINDOW_HAS_TTL_GAP', 'LANE_NO_ELIGIBLE_MEASUREMENT_PAIR']
    elif scenario == 'lane_before_observer':
        assert lane == dict(available=False, reason='BUNDLE_BEFORE_OBSERVER_END')
    elif scenario in ('mismatch', 'legacy', 'missing_bundle_build', 'boot_unknown', 'boot_mismatch'):
        assert lane == dict(available=False, reason='RUNTIME_NOT_MATCHED')
    else:
        assert lane == dict(available=False, reason='NO_MEASUREMENTS')
    panel_gaps = {'transfer-queue': ['PERSISTED_P95_AT_LEAST_500MS']} if scenario == 'slow_queue' else {}
    if scenario == 'waiting_queue':
        panel_gaps = {'transfer-queue': ['HTTP_WAITING_FOR_PUBLICATION']}
    if scenario == 'delayed_bundle':
        panel_gaps = {panel: ['INSUFFICIENT_PERSISTED_200'] for panel in GLOBAL_PANELS}
    if scenario == 'http_restart':
        panel_gaps = {panel: ['SHORT_WINDOW', 'INSUFFICIENT_PERSISTED_200'] for panel in GLOBAL_PANELS}
    if scenario in NO_TIMING:
        panel_gaps = {panel: ['SHORT_WINDOW', 'GLOBAL_PANEL_NOT_EXERCISED', 'INSUFFICIENT_PERSISTED_200']
                      for panel in GLOBAL_PANELS}
    assert {row['family']: row['gaps'] for row in report['global_ui']['panels'] if row['gaps']} == panel_gaps
    if scenario == 'unverified':
        assert report['route_verification_unconfirmed'] == list(GLOBAL_PANELS[:3])
        assert [row['route_verification']['state'] for row in report['global_ui']['panels'][:3]] == [
            'UNCONFIRMED', 'SNAPSHOT_BEHIND_VERIFICATION', 'AFTER_METADATA_CAPTURE']
    else:
        assert report['route_verification_unconfirmed'] == []
    if scenario == 'risk':
        assert report['observer']['critical_window']['slack_seconds'] == -60
        assert 'protected_load' not in report['observer']['critical_window']
        backlog = report['observer']['critical_window']['backlog_only']
        assert backlog == dict(seconds_to_deadline=7200, copy_seconds_at_observed_rate=8_000_000/300,
                               minimum_mbps_before_deadline=8_000_000/7200)
        assert report['observer']['critical_window']['window_pending_restore_bytes'] == 4*10**11
        assert report['observer']['critical_window']['wave_breakdown']['waves'][0]['wave_id'] == 10
        assert report['observer']['freshness']['at_risk_without_valid_window'] == 3
        assert report['observer']['freshness']['at_risk_with_newer_input'] == 7
        assert report['observer']['freshness']['changed_inputs_without_newer_timestamp'] == {'AT_RISK': 5}
        assert report['observer']['gaps'] == ['NO_STABLE_CAPACITY_OBSERVED', 'RESTORE_RISK_OBSERVED']
    elif scenario == 'idle':
        assert report['observer']['gaps'] == ['TOO_FEW_NEW_PHYSICAL_SAMPLES', 'FIRST_VISIBILITY_DELAY_UNMEASURED']
        assert report['observer']['first_seen_p95_s'] is None
    elif scenario == 'expired':
        assert report['observer']['gaps'] == ['EXPIRED_BUDGET_OBSERVED']
        assert report['observer']['freshness']['expired_with_newer_input'] == 1
        assert report['observer']['freshness']['expired_with_newer_input_seen_before_expiry'] == 1
        assert report['observer']['freshness']['max_expired_by_seconds'] == 4.5
    elif scenario == 'reference_held':
        assert report['observer']['gaps'] == ['REFERENCE_FILE_NEVER_FITS_OBSERVED_SLACK']
        assert report['observer']['reference_file']['stable_poll_results'] == {'INSUFFICIENT_SLACK': 121}
        assert report['observer']['reference_file']['worst_margin_seconds'] == -123
    elif scenario == 'no_estimate':
        assert report['observer']['gaps'] == [
            'RESTORE_BUDGET_UNAVAILABLE', 'BANDWIDTH_BASIS_CHANGED_DURING_OBSERVATION']
    elif scenario in ('reference_missing', 'reference_wrong_size'):
        assert report['observer']['gaps'] == [
            'REFERENCE_FILE_NOT_MEASURED' if scenario == 'reference_missing'
            else 'REFERENCE_FILE_SIZE_NOT_COMPARABLE',
        ]
    elif scenario == 'reference_isolated_fit':
        assert report['observer']['gaps'] == ['REFERENCE_FILE_FITS_ONLY_ISOLATED_POLLS']
    elif scenario == 'reference_repeated_point':
        assert report['observer']['gaps'] == ['REFERENCE_FILE_FIT_NOT_CONFIRMED_ACROSS_MEASUREMENTS']
    else:
        assert not report['observer']['gaps']
        assert report['observer']['first_seen_p95_s'] == 12.75
    assert report['overlap_seconds'] == (0 if scenario in NO_TIMING or scenario == 'old'
                                         else {'overlap': 300, 'http_restart': 420}.get(scenario, 600))
    if scenario == 'old':
        assert report['concurrent_ui'] is None
        assert report['concurrent_late_route_verifications'] is None
        assert report['concurrent_panel_gaps'] is None
        assert report['gaps'] == ['EVIDENCE_WINDOWS_DO_NOT_OVERLAP']
    elif scenario == 'overlap':
        assert report['gaps'] == ['SHORT_CONCURRENT_WINDOW', 'CONCURRENT_UI_PANEL_GAPS']
        assert report['concurrent_panel_gaps'] == {
            panel: ['SHORT_WINDOW', 'INSUFFICIENT_PERSISTED_200'] for panel in GLOBAL_PANELS}
        assert all(row['persisted']['ok'] == 11 and row['gaps'] == ['SHORT_WINDOW', 'INSUFFICIENT_PERSISTED_200']
                   for row in report['concurrent_ui']['panels'])
    elif scenario == 'http_restart':
        assert report['gaps'] == ['HTTP_HISTORY_STARTED_AFTER_OBSERVER_START',
                                  'SHORT_CONCURRENT_WINDOW', 'CONCURRENT_UI_PANEL_GAPS']
    elif scenario == 'delayed_bundle':
        assert not report['gaps'] and not report['concurrent_panel_gaps']
        assert all(row['persisted']['ok'] == 20 for row in report['concurrent_ui']['panels'])
    elif scenario in NO_TIMING:
        assert report['concurrent_ui'] is None
        assert not report['global_ui']['timing_history_available']
        assert report['global_ui']['oldest_sample'] is None
        assert report['gaps'] == ['UI_TIMING_HISTORY_UNAVAILABLE']
    elif scenario == 'late_verification':
        assert report['gaps'] == ['ROUTE_VERIFIED_AFTER_CONCURRENT_START']
        assert report['concurrent_late_route_verifications'] == {
            'operations': 'DURING_WINDOW', 'transfer-queue': 'AFTER_WINDOW',
        }
    else:
        assert report['gaps'] == {
            'mismatch': ['BUILD_REVISION_MISMATCH'],
            'legacy': ['BUILD_REVISION_UNCONFIRMED'],
            'missing_bundle_build': ['BUILD_REVISION_UNCONFIRMED', 'VM_BOOT_UNCONFIRMED'],
            'boot_unknown': ['VM_BOOT_UNCONFIRMED'],
            'boot_mismatch': ['VM_BOOT_MISMATCH'],
            'unverified': ['GLOBAL_ROUTE_VERIFICATION_UNCONFIRMED'],
            'slow_queue': ['CONCURRENT_UI_PANEL_GAPS'],
            'waiting_queue': ['CONCURRENT_UI_PANEL_GAPS'],
            'missing_control': ['CONSOLIDATOR_HEALTH_UNCONFIRMED'],
            'consolidator_error': ['CONSOLIDATOR_FAILURE_EVIDENCE'],
            'early_control': ['CONSOLIDATOR_CAPTURE_BEFORE_CONCURRENT_END'],
            'early_control_with_failure': ['CONSOLIDATOR_CAPTURE_BEFORE_CONCURRENT_END',
                                           'CONSOLIDATOR_FAILURE_EVIDENCE'],
        }.get(scenario, [])
        assert report['concurrent_panel_gaps'] == panel_gaps
        assert report['concurrent_ui'] == report['global_ui']
