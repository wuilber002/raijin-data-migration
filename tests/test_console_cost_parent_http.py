"""Parent financial reads preserve auth, response metadata and no-fallback."""

from fastapi.testclient import TestClient
from sqlalchemy import event, text
from sqlalchemy.orm import Session

from app import main, console_read_models as rm, console_read_panels as panels
from app import console_cost_parent_state as state
from test_maintenance_http import http_runtime, client_for
from test_console_cost_parent_reads import route
from test_console_cost_parent_driver import finish
from test_console_read_models import settle
from test_console_cost_units import ready


def test_viewer_reads_persisted_source_cost_with_existing_session_dependency(http_runtime, monkeypatch):
    engine, _ = http_runtime
    with engine.begin() as connection:
        rm.install(connection)
        connection.execute(text('UPDATE runtime_settings SET cost_estimation_enabled=true WHERE id=1'))
    with Session(engine) as session:
        session.add(main.Source(id=1, name='HTTP source', s3_bucket='local-only', destination_bucket='local-only',
            aws_region='sa-east-1'))
        session.commit()
    rm.start_bootstrap(engine)
    settle(engine)
    ready(engine, 40)
    state.configure_producer(engine, enabled=True)
    finish(engine, 5)
    route(engine)
    def forbid(*_args, **_kwargs):
        raise AssertionError('HTTP endpoint attempted a live estimator')
    monkeypatch.setattr(main, 'wave_cost_estimate', forbid)
    path = '/api/sources/1/cost-estimate?after_wave_id=0&limit=1'
    assert TestClient(main.app).get(path).status_code == 401
    queries = []
    def observe(_c, _cu, sql, *_):
        queries.append(sql.lower())
    event.listen(engine, 'before_cursor_execute', observe)
    try:
        response = client_for('VIEWER').get(path)
    finally:
        event.remove(engine, 'before_cursor_execute', observe)
    assert response.status_code == 200, response.text
    value = response.json()
    assert value['source_id'] == 1 and value['waves'] == 0
    assert value['totals']['one_time'] is None
    assert value['read_model']['availability'] in {'AVAILABLE', 'STALE'}
    assert response.headers.get('X-Raijin-Read-State')
    assert int(response.headers['X-Raijin-Read-Version']) == value['read_model']['cost_inputs']['applied_root_version']
    assert not any('from objects' in sql or 'from transfer_queue_items' in sql or 'count(' in sql or 'sum(' in sql for sql in queries)


def test_viewer_project_cost_is_composed_from_two_persisted_components(http_runtime, monkeypatch):
    from app import console_cost_parent_reference as reference
    engine, _ = http_runtime
    with engine.begin() as connection:
        rm.install(connection)
        connection.execute(text('UPDATE runtime_settings SET cost_estimation_enabled=true WHERE id=1'))
    with Session(engine) as session:
        session.add(main.MigrationProject(id=1, name='HTTP project'))
        session.flush()
        session.add(main.Source(id=1, name='HTTP project source', s3_bucket='local-only', destination_bucket='local-only',
            aws_region='sa-east-1', migration_project_id=1))
        session.commit()
    rm.start_bootstrap(engine)
    settle(engine)
    ready(engine, 40)
    state.configure_producer(engine, enabled=True)
    finish(engine, 5)
    panels.configure_reader(engine, 'project-summary', 1, promote=True)
    assert panels.configure_reader(engine, 'project-cost', 1, promote=True)['state'] == 'SCANNING'
    for _ in range(100):
        rm.consume(engine, batch_size=10)
        with engine.connect() as connection:
            row = reference.get(connection, rm.state(connection)['tenant_id'], 'project', 1)
            if row['status'] != 'SCANNING':
                assert row['status'] == 'MATCH', row['error_code']
                break
    else:
        raise AssertionError('Project HTTP reference did not finish')
    def forbid(*_args, **_kwargs):
        raise AssertionError('HTTP project summary attempted live aggregation')
    monkeypatch.setattr(main, 'wave_cost_estimate', forbid)
    monkeypatch.setattr(main, 'migration_project_metrics', forbid)
    path = '/api/migration-projects/1/summary?include_costs=true&operational=true'
    assert TestClient(main.app).get(path).status_code == 401
    queries = []
    def observe(_c, _cu, sql, *_):
        queries.append(sql.lower())
    event.listen(engine, 'before_cursor_execute', observe)
    try:
        response = client_for('VIEWER').get(path)
    finally:
        event.remove(engine, 'before_cursor_execute', observe)
    assert response.status_code == 200, response.text
    body = response.json()
    assert body['cost']['waves'] == 0 and body['cost']['currency'] == 'USD'
    assert body['cost_read_model']['generation'] == body['read_model']['generation']
    assert response.headers.get('X-Raijin-Read-State')
    assert int(response.headers['X-Raijin-Read-Version']) == min(body['read_model']['version'],
        body['cost_read_model']['cost_inputs']['applied_root_version'])
    assert not any('from objects' in sql or 'from transfer_queue_items' in sql or 'count(' in sql or 'sum(' in sql for sql in queries)
