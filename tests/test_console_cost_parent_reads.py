"""Static parent HTTP reads, cursor stability and absent-data behavior."""

import pytest
from fastapi import HTTPException
from sqlalchemy import delete, event, select, text, update
from sqlalchemy.orm import Session

from app import main, console_read_models as rm
from app import console_cost_parent_reads as reads, console_cost_parent_state as state
from app import console_cost_parent_builds as builds
from test_console_cost_adapter import cost_model, AT
from test_cost_pricing_reads_postgres import pricing_postgres
from test_console_cost_parent_driver import enable, finish
from test_console_read_scope import pilot


def route(db, enabled=True):
    with db.begin() as connection:
        current = rm.state(connection)
        rm._upsert(connection, rm.routes, dict(tenant_id=rm.route_owner(current), route='source-cost', scope_id=1,
            enabled=enabled, verified_version=1, verified_at=AT), ('tenant_id', 'route', 'scope_id'), ('enabled',))


def get(db, **kwargs):
    with Session(db) as session:
        reads.prepare_session(session)
        return main.get_source_cost_estimate(1, session, **kwargs)


def test_source_cost_contract_is_read_only_and_never_reprices_after_route_activation(cost_model, monkeypatch):
    expected = get(cost_model)
    enable(cost_model)
    finish(cost_model, 5)
    route(cost_model)
    def forbid(*_args, **_kwargs):
        raise AssertionError('Reader attempted recalculation')
    monkeypatch.setattr(main, 'wave_cost_estimate', forbid)
    statements = []
    def observe(_c, _cu, sql, *_):
        statements.append(sql.lower())
    event.listen(cost_model, 'before_cursor_execute', observe)
    try:
        actual = get(cost_model)
    finally:
        event.remove(cost_model, 'before_cursor_execute', observe)
    info = actual.pop('read_model')
    assert actual == expected and info['availability'] == 'AVAILABLE'
    assert info['cost_inputs']['document_generation']
    assert not any('from objects' in sql or 'from transfer_queue_items' in sql or 'from cost_pricing' in sql or
        'from global_aws_pricing' in sql or 'count(' in sql or 'sum(' in sql or
        sql.lstrip().startswith(('insert ', 'update ', 'delete ')) for sql in statements)
    assert not any('diagnostic_par' in sql or 'diagnostic_prefix' in sql for sql in statements)


def test_cursor_pages_have_fixed_generation_and_hover_reads_no_parts(cost_model):
    enable(cost_model)
    finish(cost_model, 5)
    route(cost_model)
    first = get(cost_model, after_wave_id=0, limit=1)
    assert [row['wave_id'] for row in first['wave_estimates']] == [1]
    assert first['pagination']['has_more'] and first['pagination']['total'] == 3
    second = get(cost_model, after_wave_id=first['pagination']['next_wave_id'], limit=1,
        expected_document=first['pagination']['document'])
    assert [row['wave_id'] for row in second['wave_estimates']] == [2]
    last = get(cost_model, after_wave_id=2, limit=1, expected_document=first['pagination']['document'])
    assert not last['pagination']['has_more'] and last['pagination']['next_wave_id'] is None
    statements = []
    def observe(_c, _cu, sql, *_):
        statements.append(sql.lower())
    event.listen(cost_model, 'before_cursor_execute', observe)
    try:
        summary = get(cost_model, summary_only=True)
    finally:
        event.remove(cost_model, 'before_cursor_execute', observe)
    assert summary['totals'] == first['totals'] and summary['pagination']['summary_only']
    assert not any('from console_cost_parent_parts' in sql for sql in statements)
    with pytest.raises(HTTPException) as changed:
        get(cost_model, after_wave_id=1, expected_document='f'*32)
    assert changed.value.status_code == 409


def test_missing_and_corrupt_documents_never_fall_back_or_invent_empty_reports(cost_model, monkeypatch):
    route(cost_model)
    def forbid(*_args, **_kwargs):
        raise AssertionError('Reader attempted a fallback')
    monkeypatch.setattr(main, 'wave_cost_estimate', forbid)
    with pytest.raises(HTTPException) as missing:
        get(cost_model)
    assert missing.value.status_code == 503
    enable(cost_model)
    finish(cost_model, 5)
    with cost_model.begin() as connection:
        generation = connection.scalar(select(state.documents.c.document_generation).where(state.documents.c.scope_type == 'source'))
        connection.execute(delete(builds.parts).where(builds.parts.c.generation == generation))
    with pytest.raises(HTTPException) as damaged:
        get(cost_model, after_wave_id=0)
    assert damaged.value.status_code == 503


def test_retained_document_is_marked_stale_during_disabled_execution(cost_model):
    enable(cost_model)
    finish(cost_model, 5)
    route(cost_model)
    before = get(cost_model)
    with cost_model.begin() as connection:
        connection.execute(update(state.control).values(enabled=False))
    after = get(cost_model)
    assert after['totals'] == before['totals']
    assert after['read_model']['availability'] == 'STALE'
    assert 'COST_PRODUCER_DISABLED' in after['read_model']['reason_codes']


@pytest.mark.parametrize('arguments', [{'limit': 0}, {'limit': 501}, {'after_wave_id': -1}, {'expected_document': 'invalid'}])
def test_invalid_cursor_is_not_interpreted_as_initial_page(cost_model, arguments):
    with pytest.raises(HTTPException) as invalid:
        get(cost_model, **arguments)
    assert invalid.value.status_code == 422


def test_ui_disabled_still_returns_409_and_missing_settings_are_not_inserted(cost_model):
    with cost_model.begin() as connection:
        connection.execute(text('DELETE FROM runtime_settings WHERE id=1'))
    with pytest.raises(HTTPException) as disabled:
        get(cost_model)
    assert disabled.value.status_code == 409
    with cost_model.connect() as connection:
        assert connection.execute(text('SELECT id FROM runtime_settings')).first() is None


def test_diagnostics_are_sampled_and_do_not_read_inventory_or_report_bodies(cost_model):
    enable(cost_model)
    finish(cost_model, 5)
    statements = []
    def observe(_c, _cu, sql, *_):
        statements.append(sql.lower())
    event.listen(cost_model, 'before_cursor_execute', observe)
    try:
        with cost_model.connect() as connection:
            value = state.diagnostics(connection, rm.state(connection))
    finally:
        event.remove(cost_model, 'before_cursor_execute', observe)
    assert value['enabled'] and len(value['documents']['items']) == 2
    assert not any('header_json' in sql or 'payload_json' in sql or 'from objects' in sql or
        'from transfer_queue_items' in sql or 'count(' in sql or 'sum(' in sql or
        sql.lstrip().startswith(('insert ', 'update ', 'delete ')) for sql in statements)


def test_explicit_producer_configuration_does_not_promote_readers(cost_model):
    assert state.configure_producer(cost_model, enabled=True)['enabled']
    with cost_model.connect() as connection:
        assert not rm.route_enabled(connection, 'source-cost', 1)
        assert not rm.route_enabled(connection, 'project-cost', 1)
    finish(cost_model, 5)
    assert not state.configure_producer(cost_model, enabled=False)['enabled']


@pytest.mark.parametrize('cost_model', ['postgres'], indirect=True)
def test_source_publication_uses_document_version_and_generation_not_root_version(cost_model):
    import json
    enable(cost_model)
    finish(cost_model, 10)
    route(cost_model)
    emitted = []
    def capture(_c, _cu, sql, parameters, *_):
        if 'pg_notify' in sql:
            emitted.append(json.loads(parameters['payload']))
    event.listen(cost_model, 'before_cursor_execute', capture)
    try:
        with cost_model.connect() as connection:
            transaction = connection.begin()
            current = rm.state(connection)
            manifest = connection.execute(select(state.documents).where(state.documents.c.tenant_id == current['tenant_id'],
                state.documents.c.scope_type == 'source', state.documents.c.scope_id == 1)).mappings().one()
            rm._notify_publication(connection, 'ui/source-cost', 1, 1000000)
            transaction.rollback()  # No committed stream notification escapes this local test.
    finally:
        event.remove(cost_model, 'before_cursor_execute', capture)
    assert emitted == [dict(kind='CONSOLE_PROJECTION_PUBLISHED', family='source-cost', version=manifest['version'],
        generation=current['generation'], source_id=1, wave_id=None, migration_project_id=1, topics=['cost'])]


def test_partial_pilot_does_not_publish_a_known_zero_for_an_uncaptured_project(pilot):
    engine, _factory, projects, sources, _waves = pilot
    rm.start_bootstrap(engine, source_id=sources[0])
    from test_console_read_models import settle
    settle(engine)
    state.configure_producer(engine, enabled=True)
    finish(engine, 5)
    with engine.connect() as connection:
        assert connection.execute(select(state.documents).where(state.documents.c.scope_type == 'project',
            state.documents.c.scope_id == projects[1])).first() is None
