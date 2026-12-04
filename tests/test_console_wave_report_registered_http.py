"""Actual HTTP read of a registered report: auth, metadata and no heavy fallback."""

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import delete, event
from sqlalchemy.orm import Session

from app import main, maintenance, console_read_models as rm, console_read_panels as panels
from app import console_wave_report_frames as frames
from test_maintenance_http import http_runtime, client_for
from test_console_read_models import settle
from test_console_wave_report_frames import isolated_root_lock, finish, finish_vectors, finish_groups
from test_console_wave_report_gate import isolated_reference_lock


def test_registered_report_http_preserves_viewer_auth_headers_and_missing_parent_fence(http_runtime, monkeypatch):
    engine, _ = http_runtime
    with engine.begin() as connection:
        rm.install(connection)
    with Session(engine) as session:
        session.add(main.Source(id=1, name='HTTP local report', s3_bucket='local-only',
            destination_bucket='local-only', aws_region='sa-east-1'))
        session.flush()
        session.add(main.Wave(id=1, source_id=1, name='report-wave', max_bytes=10, restore_days=4, restore_tier='BULK'))
        session.flush()
        session.add(main.ObjectRecord(id=1, source_id=1, wave_id=1, object_key='local', size_bytes=1, state='RESTORED'))
        session.commit()
    rm.start_bootstrap(engine, source_id=1)
    settle(engine)
    rm.report_vectors.configure_producer(engine, enabled=True)
    finish_vectors(engine)
    finish_groups(engine)
    frames.configure(engine, enable=True)
    finish(engine)
    assert panels.configure_reader(engine, 'wave-report', 1, promote=True)['promoted']
    monkeypatch.setattr(main, '_calculate_wave_report', lambda *_a, **_k: pytest.fail('HTTP report serializer'))
    monkeypatch.setattr(rm, 'consume', lambda *_a, **_k: pytest.fail('HTTP report consolidator'))
    path = '/api/waves/1/report'
    assert TestClient(main.app).get(path).status_code == 401
    for identity in (0, -1, 2**63):
        assert client_for('VIEWER').get(f'/api/waves/{identity}/report').status_code == 404
    sql = []
    def record(_c, _cu, statement, *_a):
        sql.append(' '.join(statement.lower().split()))
    event.listen(engine, 'before_cursor_execute', record)
    try:
        response = client_for('VIEWER').get(path)
    finally:
        event.remove(engine, 'before_cursor_execute', record)
    assert response.status_code == 200, response.text
    body = response.json()
    assert body['wave_id'] == 1 and body['objects'] == 1
    assert response.headers['X-Raijin-Read-State'] == body['read_model']['availability']
    assert int(response.headers['X-Raijin-Read-Version']) == body['read_model']['version']
    assert response.headers['X-Raijin-Read-Computed-At']
    assert not any(term in statement for statement in sql for term in (
        ' from objects ', ' join objects ', ' from transfer_queue_items ', 'count(', 'sum('))
    maintenance.enter(engine, actor='local-test', reason='GET remains read only')
    assert client_for('VIEWER').get(path).status_code == 200
    with engine.begin() as connection:
        connection.execute(delete(rm.snapshots).where(rm.snapshots.c.scope_type == 'ui/wave-report', rm.snapshots.c.scope_id == 1))
    missing = client_for('VIEWER').get(path)
    assert missing.status_code == 503 and missing.headers['Retry-After'] == '5'
