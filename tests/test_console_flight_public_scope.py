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


def phase(start, end, *, planned=False, wave_id=10, wave_name='active'):
    return {'kind': 'TRANSFER', 'start_at': start, 'end_at': end,
        'planned': planned, 'time_basis': ('READY_BACKLOG_PROJECTION'
            if planned else 'WINDOW_UNION'), 'expected_seconds': int(
                (end - start).total_seconds()),
        'elapsed_seconds': 0 if planned else int(
            (end - start).total_seconds()), 'bytes_transferred': 1,
        'object_count': 1, 'wave_id': wave_id, 'wave_name': wave_name,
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

    assert [item['wave_id'] for item in result['waves']] == [10, 11]
    assert result['waves'][1]['projected_restore_submission_at'] == (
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


def test_rebases_each_source_ready_clock_without_serializing_sources():
    first, second = values()
    first['source_id'] = first['source']['id'] = 20
    second['source_id'] = second['source']['id'] = 30
    forecasts = [
        phase(NOW, NOW + timedelta(seconds=60), planned=True),
        phase(NOW, NOW + timedelta(seconds=90), planned=True,
              wave_id=11, wave_name='waiting'),
    ]

    result = public.compose(
        scope={'wave_ids': [10, 11], 'truncated': False},
        materials=[first, second], observed_phases=[],
        forecast_phases=forecasts, forecast_sampled_at=NOW,
        now=NOW + timedelta(seconds=30))

    shifted = result['transfer_lane']['phases']
    assert [(item['wave_id'], item['start_at'], item['end_at'])
            for item in shifted] == [
        (10, NOW + timedelta(seconds=30),
         NOW + timedelta(seconds=90)),
        (11, NOW + timedelta(seconds=30),
         NOW + timedelta(seconds=120)),
    ]


def test_rejects_retired_dispatched_virtual_occupancy_as_ready_forecast():
    active, _waiting = values()
    dispatched = phase(NOW, NOW + timedelta(minutes=1), planned=True)
    dispatched['time_basis'] = 'DISPATCHED_VIRTUAL_OCCUPANCY'

    with pytest.raises(ValueError, match='Ready forecast ownership changed'):
        public.compose(scope={'wave_ids': [10], 'truncated': False},
            materials=[active], observed_phases=[],
            forecast_phases=[dispatched], forecast_sampled_at=NOW, now=NOW)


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
