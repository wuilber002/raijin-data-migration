from copy import deepcopy
from datetime import datetime, timedelta, timezone

import pytest

from app import console_flight_public_scope as public
from test_console_flight_public_wave import material


NOW = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)


def values():
    active = material(status='RESTORING', request=NOW - timedelta(hours=4),
                      attempts=1, latest={'id': 1,
                      'created_at': NOW - timedelta(hours=4)})
    active['wave_id'] = 10
    active['wave']['name'] = 'active'
    waiting = material()
    waiting['wave_id'] = 11
    waiting['wave']['name'] = 'waiting'
    waiting['wave']['created_at'] = (NOW - timedelta(hours=1)).isoformat()
    return active, waiting


def phase(start, end, *, planned=False):
    return {'kind': 'TRANSFER', 'start_at': start, 'end_at': end,
        'planned': planned, 'time_basis': ('READY_BACKLOG_PROJECTION'
            if planned else 'WINDOW_UNION'), 'expected_seconds': 60,
        'elapsed_seconds': 0 if planned else 60, 'bytes_transferred': 1,
        'object_count': 1, 'wave_id': 10, 'wave_name': 'active',
        'entry_reason': 'evidence', 'exit_reason': None,
        'nearest_expiry_at': None}


def test_projects_waiting_wave_after_active_restore_release():
    active, waiting = values()

    result = public.restore_projections([waiting, active], now=NOW)

    assert result[11]['basis'] == 'EARLIEST_ACTIVE_RESTORE_SLOT'
    assert result[11]['projected_at'] == NOW + timedelta(hours=44)


def test_composes_exact_scope_in_requested_order_and_timeline_bounds():
    active, waiting = values()
    observed = phase(NOW - timedelta(minutes=5), NOW - timedelta(minutes=4))
    forecast = phase(NOW + timedelta(hours=50), NOW + timedelta(hours=51),
                     planned=True)
    before = deepcopy([active, waiting])

    result = public.compose(scope={'wave_ids': [11, 10], 'truncated': True},
        materials=[active, waiting], observed_phases=[observed],
        forecast_phases=[forecast], forecast_sampled_at=NOW, now=NOW,
        source_id=2,
        source_name='source-a', idle_breakdown={'NO_READY_WORK': 3},
        active_pipeline=True, governance_by_run={'4': {'capacity': 2,
            'occupied': 1, 'backlog_seconds': 0,
            'maximum_buffer_seconds': 100}})

    assert [item['wave_id'] for item in result['waves']] == [11, 10]
    assert result['waves'][0]['projected_restore_submission_at'] == (
        NOW + timedelta(hours=44))
    assert result['timeline_start_at'] == NOW - timedelta(hours=4)
    assert result['timeline_content_end_at'] == NOW + timedelta(hours=92)
    assert result['timeline_end_at'] == NOW + timedelta(hours=140)
    assert result['transfer_lane']['phases'] == [observed, forecast]
    assert result['truncated'] is True
    assert [active, waiting] == before


def test_rebases_frozen_ready_forecast_and_exposes_wave_bounds():
    active, _waiting = values()
    forecast = phase(NOW, NOW + timedelta(minutes=1), planned=True)
    before = deepcopy(forecast)

    result = public.compose(scope={'wave_ids': [10], 'truncated': False},
        materials=[active], observed_phases=[], forecast_phases=[forecast],
        forecast_sampled_at=NOW, now=NOW + timedelta(seconds=30))

    shifted = result['transfer_lane']['phases'][0]
    assert shifted['start_at'] == NOW + timedelta(seconds=30)
    assert shifted['end_at'] == NOW + timedelta(seconds=90)
    assert result['waves'][0]['transfer_queue_projected_start_at'] == (
        shifted['start_at'])
    assert result['waves'][0]['transfer_queue_projected_end_at'] == (
        shifted['end_at'])
    assert forecast == before


@pytest.mark.parametrize(('scope', 'materials'), [
    ({'wave_ids': [10, 11], 'truncated': False}, lambda a, w: [a]),
    ({'wave_ids': [10], 'truncated': False}, lambda a, w: [a, w]),
    ({'wave_ids': [10, 10], 'truncated': False}, lambda a, w: [a]),
])
def test_rejects_missing_extra_or_duplicate_scope(scope, materials):
    active, waiting = values()
    with pytest.raises(ValueError):
        public.compose(scope=scope, materials=materials(active, waiting),
            observed_phases=[], forecast_phases=[], now=NOW)
