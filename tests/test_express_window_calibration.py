from io import BytesIO
import json
from zipfile import ZipFile

from app import express_window_calibration as calibration


def report(*members):
    data = BytesIO()
    with ZipFile(data, 'w') as archive:
        for name, body in members:
            archive.writestr(name, body)
    with ZipFile(data) as archive:
        return calibration.summarize(archive)


def sample(duration, checkpoint, parts=2, size=128, omit=0):
    return 'timestamp RAIJU_TRANSFER_TIMING ' + json.dumps(dict(protocol=1, source_id=17,
        multipart=dict(parallel_parts=parts, bytes=size, window_ms=duration,
                       phase_total_ms=dict(checkpoint=checkpoint)), suppressed_windows=omit))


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
