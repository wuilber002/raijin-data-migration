from copy import deepcopy
from datetime import datetime, timezone

import pytest
from sqlalchemy import create_engine, event

from app import console_flight_idle as idle
from app import console_flight_private_dto as private
from app import console_flight_private_public as adapter
from app import console_flight_public_scope as public
from app import console_source_raw_epochs as raw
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
        active_pipeline=True, governance_by_run={},
        forecast_sampled_at=manifest['sampled_at'])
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


def test_loader_rechecks_verified_storage_without_operational_reads(monkeypatch):
    from app import console_flight_private_dto_builds as builds
    from app import console_flight_private_dto_verifications as verifications
    from app import console_flight_scope_builds as scopes
    wave, observed_page, forecast_page, _envelope, _manifest = values()
    encoded_wave = builds._encoded(wave, builds.MAX_MATERIAL, 'bad')
    encoded_observed = builds._encoded(observed_page, builds.MAX_PAGE, 'bad')
    encoded_forecast = builds._encoded(forecast_page, builds.MAX_PAGE, 'bad')
    digest = builds._digest(builds.INITIAL_DIGEST, 'WAVE', 1, encoded_wave)
    digest = builds._digest(digest, 'OBSERVED', 1, encoded_observed)
    digest = builds._digest(digest, 'FORECAST', 1, encoded_forecast)
    empty_idle = dict.fromkeys(idle.CATEGORIES, 0)
    manifest = private.paged_manifest(generation='a' * 32,
        lane_generation='b' * 32, source_version=7, sampled_at=NOW,
        wave_descriptions=[[1, 2, 'wave-a']], idle_by_source={2: empty_idle},
        wave_count=1, observed_page_count=1, forecast_page_count=1,
        materials_digest=digest, capacity_basis=capacity(),
        backlog_by_source={2: backlog()})
    engine = create_engine('sqlite+pysqlite:///:memory:')
    with engine.begin() as connection:
        builds.metadata.create_all(connection)
        connection.execute(builds.wave_rows.insert().values(
            tenant_id='tenant-a', generation='b' * 32, wave_id=1,
            protocol=builds.PROTOCOL, source_id=2,
            payload_json=encoded_wave))
        connection.execute(builds.page_rows.insert(), [dict(
            tenant_id='tenant-a', generation='b' * 32, kind=kind,
            ordinal=1, protocol=builds.PROTOCOL, after_cursor=0,
            next_cursor=None, payload_json=payload)
            for kind, payload in (('OBSERVED', encoded_observed),
                                  ('FORECAST', encoded_forecast))])
    owner = {'state': 'DONE', 'phase': 'DONE', 'lane_state': 'DONE',
        'lane_generation': 'b' * 32, 'wave_count': 1,
        'scope_type': 'SOURCE', 'scope_id': 2,
        'membership': [{'wave_id': 1, 'source_id': 2}],
        'truncated': False}
    job = {'state': 'DONE', 'materials_digest': digest,
           'manifest_json': builds._encoded(manifest, builds.MAX_MANIFEST, 'invalid')}
    verified = {'state': 'DONE', 'materials_digest': digest,
                'manifest_sha256': manifest['sha256']}
    monkeypatch.setattr(scopes, 'current', lambda *_args, **_kwargs: owner)
    monkeypatch.setattr(builds, '_get', lambda *_args, **_kwargs: job)
    monkeypatch.setattr(verifications, '_row',
                        lambda *_args, **_kwargs: verified)
    current = {'tenant_id': 'tenant-a', 'generation': 'a' * 32,
               'version': 7}
    statements = []
    event.listen(engine, 'before_cursor_execute',
        lambda _c, _cursor, statement, _params, _context, _many:
        statements.append(statement.lower()))
    with engine.connect() as connection:
        result = adapter.load(connection, current, now=NOW, source_id=2)
    assert result['source_name'] == 'source-a'
    assert result['waves'][0]['wave_id'] == 1
    assert len(result['transfer_lane']['phases']) == 2
    assert not any((' from waves ' in statement
                    or ' from objects ' in statement
                    or ' from transfer_queue_items ' in statement)
                   for statement in statements)


def test_loader_refuses_a_replaced_scope_owner(monkeypatch):
    from app import console_flight_scope_builds as scopes
    owner = {'generation': 'c' * 32, 'state': 'DONE', 'phase': 'DONE',
             'lane_state': 'DONE', 'lane_generation': 'b' * 32,
             'wave_count': 1}
    monkeypatch.setattr(scopes, 'current',
                        lambda *_args, **_kwargs: owner)
    engine = create_engine('sqlite+pysqlite:///:memory:')
    with engine.connect() as connection:
        with pytest.raises(raw.Unavailable, match='OWNER_CHANGED'):
            adapter.load(connection, {'tenant_id': 'tenant-a'}, now=NOW,
                         source_id=2, expected_generation='d' * 32)


@pytest.mark.parametrize(('scope_type', 'scope_id', 'arguments', 'name'), (
    ('GLOBAL', 0, {}, None),
    ('RUN', 4, {'run_id': 4}, None),
    ('SOURCE', 2, {'source_id': 2}, 'source-a'),
    ('PROJECT', 3, {'project_id': 3}, 'project-a'),
))
def test_loader_reproduces_exact_legacy_empty_envelope(
        monkeypatch, scope_type, scope_id, arguments, name):
    from app import console_flight_scope_builds as scopes
    from app import console_flight_scope_labels as labels
    owner = {'generation': 'c' * 32, 'root_generation': 'a' * 32,
        'source_version': 7, 'state': 'DONE', 'phase': 'DONE',
        'lane_state': 'EMPTY', 'lane_generation': None, 'wave_count': 0,
        'scope_type': scope_type, 'scope_id': scope_id,
        'membership': [], 'truncated': False}
    monkeypatch.setattr(scopes, 'current',
                        lambda *_args, **_kwargs: dict(owner))
    monkeypatch.setattr(labels, 'get', lambda *_args, **_kwargs: {
        'source_name': name})
    engine = create_engine('sqlite+pysqlite:///:memory:')
    with engine.connect() as connection:
        result = adapter.load(connection, {
            'tenant_id': 'tenant-a', 'generation': 'a' * 32, 'version': 7},
            now=NOW, **arguments)
    assert result == {'waves': [], 'generated_at': NOW, 'truncated': False,
        'source_id': scope_id if scope_type == 'SOURCE' else None,
        'project_id': scope_id if scope_type == 'PROJECT' else None,
        'source_name': name}
    assert set(result) == {'waves', 'generated_at', 'truncated', 'source_id',
                           'project_id', 'source_name'}


def test_loader_refuses_an_impossible_truncated_empty_scope(monkeypatch):
    from app import console_flight_scope_builds as scopes
    owner = {'generation': 'c' * 32, 'root_generation': 'a' * 32,
        'source_version': 7, 'state': 'DONE', 'phase': 'DONE',
        'lane_state': 'EMPTY', 'lane_generation': None, 'wave_count': 0,
        'scope_type': 'GLOBAL', 'scope_id': 0, 'membership': [],
        'truncated': True}
    monkeypatch.setattr(scopes, 'current',
                        lambda *_args, **_kwargs: owner)
    engine = create_engine('sqlite+pysqlite:///:memory:')
    with engine.connect() as connection:
        with pytest.raises(raw.Unavailable, match='EMPTY_CHANGED'):
            adapter.load(connection, {
                'tenant_id': 'tenant-a', 'generation': 'a' * 32,
                'version': 7}, now=NOW)
