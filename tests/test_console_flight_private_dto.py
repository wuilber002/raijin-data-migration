from copy import deepcopy
from datetime import datetime, timezone

import pytest

from app import console_flight_private_dto as dto
from app import console_flight_idle as idle


NOW = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)


def materials():
    source = {'name': 'source-a', 'migration_project_id': 3}
    project = {'name': 'project-a'}
    wave = {
        'source_id': 2, 'name': 'wave-a', 'status': 'TRANSFER_DRAINING',
        'created_at': NOW.isoformat(), 'pipeline_run_id': 4,
        'planned_restore_at': None, 'planned_transfer_start_at': None,
        'predicted_restore_first_seconds': 60.0,
        'predicted_transfer_seconds': 120.0,
        'restore_observed_at': None, 'first_restore_available_at': None,
        'last_restore_available_at': None,
        'transfer_observed_started_at': None,
        'transfer_observed_completed_at': None,
        'restore_submission_deadline_at': None, 'restore_tier': 'STANDARD',
        'planner_mode': 'DYNAMIC',
    }
    run = {'source_id': 2, 'status': 'RUNNING', 'restore_tier': 'BULK',
           'restore_days': 4, 'scheduled_restores': True}
    objects = {
        'total_objects': 2, 'total_bytes': 30, 'restored_objects': 2,
        'transferred_objects': 1, 'restore_requested_at': NOW,
        'first_available_at': NOW, 'last_available_at': NOW,
        'transfer_started_at': NOW, 'transfer_completed_at': None,
        'nearest_pending_expiry_at': None,
    }
    task = {'latest_task_id': 8, 'latest_task_state': 'RUNNING'}
    attempts = {'restore_attempt_count': 1,
                'latest_restore_attempt': {'id': 9, 'created_at': NOW}}
    value = dto.wave(wave_id=1, source_id=2, project_id=3, run_id=4,
        source=source, project=project, wave=wave, run=run, objects=objects,
        task=task, attempts=attempts)
    return value


def observed():
    return {
        'source_id': 2, 'start_at': NOW,
        'end_at': datetime(2026, 12, 19, 12, 0, 5, tzinfo=timezone.utc),
        'wave_ids': [1], 'bytes_transferred': 10, 'object_count': 1,
        'nearest_expiry_at': None, 'segment_count': 1,
    }


def forecast():
    return {
        'kind': 'TRANSFER', 'start_at': NOW,
        'end_at': datetime(2026, 12, 19, 12, 0, 2, tzinfo=timezone.utc),
        'planned': True, 'time_basis': 'READY_BACKLOG_PROJECTION',
        'expected_seconds': 2, 'elapsed_seconds': 0,
        'bytes_transferred': 20, 'object_count': 1, 'wave_id': 1,
        'wave_name': 'wave-a',
        'entry_reason': 'projeção da fila pronta aguardando Raiju',
        'exit_reason': None, 'nearest_expiry_at': None,
    }


def capacity(generation='a' * 32, version=7, mbps=1000):
    return {'tenant': 'tenant-a', 'generation': generation, 'version': version,
            'rates': [[2, mbps, 'CONFIGURED_LIMIT']],
            'waves': [[1, 2, 'wave-a']]}


def backlog():
    return {'object_count': 1, 'size_bytes': 30,
            'progress_bytes': 10, 'remaining_bytes': 20}


def test_normalizes_only_frozen_wave_and_lane_materials():
    wave = materials()
    observed_page = dto.lane_page('OBSERVED', [observed()], names={1: 'wave-a'},
                                  after=0, next_cursor=None)
    forecast_page = dto.lane_page('FORECAST', [forecast()], names={1: 'wave-a'},
                                  after=0, next_cursor=None)
    empty_idle = dict.fromkeys(idle.CATEGORIES, 0)
    value = dto.envelope(generation='a' * 32, source_version=7,
        sampled_at=NOW, waves=[wave], idle_by_source={2: empty_idle},
        observed_pages=[observed_page], forecast_pages=[forecast_page],
        capacity_basis=capacity(), backlog_by_source={2: backlog()})

    assert value['waves'][0]['objects']['total_bytes'] == 30
    assert value['observed_pages'][0]['items'][0]['time_basis'] == 'WINDOW_UNION'
    assert value['forecast_pages'][0]['items'][0]['planned'] is True
    assert value['coverage_verified'] is value['reader_approved'] is False
    assert len(value['sha256']) == 64


@pytest.mark.parametrize(('field', 'value'), [
    ('source_id', 99), ('pipeline_run_id', 99),
])
def test_rejects_mixed_wave_ownership(field, value):
    wave = materials()
    scalar = deepcopy(wave['wave'])
    scalar[field] = value
    with pytest.raises(ValueError, match='ownership changed'):
        dto.wave(wave_id=1, source_id=2, project_id=3, run_id=4,
            source=wave['source'], project=wave['project'], wave=scalar,
            run=wave['run'], objects=wave['objects'], task=wave['task'],
            attempts=wave['attempts'])


def test_rejects_incomplete_or_incoherent_object_evidence():
    wave = materials()
    objects = deepcopy(wave['objects'])
    objects['transferred_objects'] = 3
    with pytest.raises(ValueError, match='object totals'):
        dto.wave(wave_id=1, source_id=2, project_id=3, run_id=4,
            source=wave['source'], project=wave['project'], wave=wave['wave'],
            run=wave['run'], objects=objects, task=wave['task'],
            attempts=wave['attempts'])

    objects = deepcopy(wave['objects'])
    del objects['total_bytes']
    with pytest.raises(ValueError, match='object aggregate'):
        dto.wave(wave_id=1, source_id=2, project_id=3, run_id=4,
            source=wave['source'], project=wave['project'], wave=wave['wave'],
            run=wave['run'], objects=objects, task=wave['task'],
            attempts=wave['attempts'])


def test_rejects_invalid_or_oversized_lane_page():
    invalid = observed()
    invalid['end_at'] = invalid['start_at']
    with pytest.raises(ValueError, match='interval'):
        dto.lane_page('OBSERVED', [invalid], names={1: 'wave-a'},
                      after=0, next_cursor=None)
    with pytest.raises(ValueError, match='lane page'):
        dto.lane_page('OBSERVED', [observed()] * (dto.MAX_PAGE + 1),
                      names={1: 'wave-a'}, after=0, next_cursor=None)


def test_envelope_requires_exact_idle_and_sorted_wave_coverage():
    wave = materials()
    empty_idle = dict.fromkeys(idle.CATEGORIES, 0)
    with pytest.raises(ValueError, match='idle coverage'):
        dto.envelope(generation='b' * 32, source_version=1, sampled_at=NOW,
            waves=[wave], idle_by_source={}, observed_pages=[], forecast_pages=[],
            capacity_basis=capacity('b' * 32, 1),
            backlog_by_source={2: backlog()})
    duplicate = deepcopy(wave)
    with pytest.raises(ValueError, match='wave cohort'):
        dto.envelope(generation='b' * 32, source_version=1, sampled_at=NOW,
            waves=[wave, duplicate], idle_by_source={2: empty_idle},
            observed_pages=[], forecast_pages=[],
            capacity_basis=capacity('b' * 32, 1),
            backlog_by_source={2: backlog()})


def test_hash_is_canonical_and_input_mutation_changes_it():
    wave = materials()
    empty_idle = dict.fromkeys(idle.CATEGORIES, 0)
    arguments = dict(generation='c' * 32, source_version=2, sampled_at=NOW,
        waves=[wave], idle_by_source={2: empty_idle}, observed_pages=[],
        forecast_pages=[], capacity_basis=capacity('c' * 32, 2),
        backlog_by_source={2: backlog()})
    first = dto.envelope(**deepcopy(arguments))
    second = dto.envelope(**deepcopy(arguments))
    assert first['sha256'] == second['sha256']
    arguments['capacity_basis']['rates'][0][1] = 900
    assert dto.envelope(**arguments)['sha256'] != first['sha256']


def test_envelope_revalidates_pages_and_detaches_nested_inputs():
    wave = materials()
    empty_idle = dict.fromkeys(idle.CATEGORIES, 0)
    page = dto.lane_page('FORECAST', [forecast()], names={1: 'wave-a'},
                         after=0, next_cursor=None)
    value = dto.envelope(generation='d' * 32, source_version=4,
        sampled_at=NOW, waves=[wave], idle_by_source={2: empty_idle},
        observed_pages=[], forecast_pages=[page],
        capacity_basis=capacity('d' * 32, 4),
        backlog_by_source={2: backlog()})
    page['items'][0]['wave_name'] = 'changed-after-build'
    wave['source']['name'] = 'changed-after-build'
    assert value['forecast_pages'][0]['items'][0]['wave_name'] == 'wave-a'
    assert value['waves'][0]['source']['name'] == 'source-a'

    invalid = dto.lane_page('FORECAST', [forecast()], names={1: 'wave-a'},
                            after=0, next_cursor=None)
    invalid['items'][0]['wave_name'] = 'foreign'
    with pytest.raises(ValueError, match='label changed'):
        dto.envelope(generation='d' * 32, source_version=4,
            sampled_at=NOW, waves=[materials()], idle_by_source={2: empty_idle},
            observed_pages=[], forecast_pages=[invalid],
            capacity_basis=capacity('d' * 32, 4),
            backlog_by_source={2: backlog()})


def test_persisted_children_require_exact_canonical_shapes():
    wave = materials()
    assert dto.validate_wave(deepcopy(wave)) == wave
    changed = deepcopy(wave)
    changed['unknown'] = True
    with pytest.raises(ValueError, match='stored wave'):
        dto.validate_wave(changed)

    page = dto.lane_page('FORECAST', [forecast()], names={1: 'wave-a'},
                         after=0, next_cursor=None)
    assert dto.validate_lane_page(deepcopy(page), 'FORECAST',
                                  {1: 'wave-a'}) == page
    changed = deepcopy(page)
    changed['items'][0]['wave_name'] = 'foreign'
    with pytest.raises(ValueError, match='label changed'):
        dto.validate_lane_page(changed, 'FORECAST', {1: 'wave-a'})


def test_paged_manifest_is_bounded_and_requires_complete_cohort():
    empty_idle = dict.fromkeys(idle.CATEGORIES, 0)
    value = dto.paged_manifest(generation='e' * 32,
        lane_generation='f' * 32, source_version=5, sampled_at=NOW,
        wave_descriptions=[[1, 2, 'wave-a']], idle_by_source={2: empty_idle},
        wave_count=1, observed_page_count=2, forecast_page_count=3,
        materials_digest='1' * 64, capacity_basis=capacity('e' * 32, 5),
        backlog_by_source={2: backlog()})
    assert value['wave_count'] == 1
    assert value['reader_approved'] is False
    assert value['backlog_by_source']['2']['remaining_bytes'] == 20
    assert len(value['sha256']) == 64

    with pytest.raises(ValueError, match='Incomplete'):
        dto.paged_manifest(generation='e' * 32,
            lane_generation='f' * 32, source_version=5, sampled_at=NOW,
            wave_descriptions=[[1, 2, 'wave-a']],
            idle_by_source={2: empty_idle}, wave_count=0,
            observed_page_count=0, forecast_page_count=0,
            materials_digest='1' * 64,
            capacity_basis=capacity('e' * 32, 5),
            backlog_by_source={2: backlog()})

    invalid_backlog = dict(backlog(), remaining_bytes=21)
    with pytest.raises(ValueError, match='backlog breakdown'):
        dto.paged_manifest(generation='e' * 32,
            lane_generation='f' * 32, source_version=5, sampled_at=NOW,
            wave_descriptions=[[1, 2, 'wave-a']],
            idle_by_source={2: empty_idle}, wave_count=1,
            observed_page_count=0, forecast_page_count=0,
            materials_digest='1' * 64,
            capacity_basis=capacity('e' * 32, 5),
            backlog_by_source={2: invalid_backlog})
