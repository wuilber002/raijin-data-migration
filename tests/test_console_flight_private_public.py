from copy import deepcopy
from datetime import datetime, timezone

import pytest

from app import console_flight_idle as idle
from app import console_flight_private_dto as private
from app import console_flight_private_public as adapter
from app import console_flight_public_scope as public
from test_console_flight_private_dto import (NOW, backlog, capacity, forecast,
                                             materials, observed)


def values():
    wave = materials()
    observed_page = private.lane_page('OBSERVED', [observed()],
        names={1: 'wave-a'}, after=0, next_cursor=None)
    forecast_page = private.lane_page('FORECAST', [forecast()],
        names={1: 'wave-a'}, after=0, next_cursor=None)
    empty_idle = dict.fromkeys(idle.CATEGORIES, 0)
    envelope = private.envelope(generation='a' * 32, source_version=7,
        sampled_at=NOW, waves=[wave], idle_by_source={2: empty_idle},
        observed_pages=[observed_page], forecast_pages=[forecast_page],
        capacity_basis=capacity(), backlog_by_source={2: backlog()})
    manifest = private.paged_manifest(generation='a' * 32,
        lane_generation='b' * 32, source_version=7, sampled_at=NOW,
        wave_descriptions=[[1, 2, 'wave-a']], idle_by_source={2: empty_idle},
        wave_count=1, observed_page_count=1, forecast_page_count=1,
        materials_digest='1' * 64, capacity_basis=capacity(),
        backlog_by_source={2: backlog()})
    return wave, observed_page, forecast_page, envelope, manifest


def test_verified_private_values_compose_the_same_public_envelope():
    wave, observed_page, forecast_page, _envelope, manifest = values()
    result = adapter.compose(scope_type='SOURCE', scope_id=2,
        membership=[{'wave_id': 1, 'source_id': 2}], truncated=False,
        manifest=manifest, waves=[wave], observed_pages=[observed_page],
        forecast_pages=[forecast_page], now=NOW)
    expected = public.compose(scope={'wave_ids': [1], 'truncated': False},
        materials=[wave], observed_phases=observed_page['items'],
        forecast_phases=forecast_page['items'], now=NOW, source_id=2,
        source_name='source-a',
        idle_breakdown=manifest['idle_by_source']['2'],
        active_pipeline=True, governance_by_run={})
    assert result == expected


@pytest.mark.parametrize('change', ('membership', 'pages', 'manifest'))
def test_refuses_changed_scope_page_chain_or_manifest(change):
    wave, observed_page, forecast_page, _envelope, manifest = values()
    membership = [{'wave_id': 1, 'source_id': 2}]
    observed_pages = [observed_page]
    if change == 'membership':
        membership[0]['source_id'] = 3
    elif change == 'pages':
        observed_pages[0] = dict(deepcopy(observed_page), after=9)
    else:
        manifest = dict(deepcopy(manifest), wave_count=2)
    with pytest.raises(ValueError):
        adapter.compose(scope_type='SOURCE', scope_id=2,
            membership=membership, truncated=False, manifest=manifest,
            waves=[wave], observed_pages=observed_pages,
            forecast_pages=[forecast_page], now=NOW)
