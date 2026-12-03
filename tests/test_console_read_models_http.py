"""Read-model diagnostics are ADMIN-only and never initiate consolidation."""

from fastapi.testclient import TestClient
from sqlalchemy import event

from app import main, console_read_models as rm
from test_maintenance_http import client_for, http_runtime


def test_read_model_diagnostics_use_existing_admin_policy_and_only_bounded_reads(http_runtime):
    engine, _ = http_runtime
    with engine.begin() as connection:
        rm.install(connection)
    path = "/api/admin/console-read-models"
    assert TestClient(main.app).get(path).status_code == 401
    assert client_for("VIEWER").get(path).status_code == 403
    assert client_for("OPERATOR").get(path).status_code == 403
    queries = []
    def capture(_c, _cur, sql, *_args):
        queries.append(sql.lower())
    event.listen(engine, "before_cursor_execute", capture)
    try:
        response = client_for("ADMIN").get(path)
    finally:
        event.remove(engine, "before_cursor_execute", capture)
    assert response.status_code == 200
    assert response.headers["cache-control"] == "no-store"
    assert response.json()["state"] == "OFF"
    assert response.json()["availability"] == "PREPARING"
    assert "CAPTURE_DISABLED" in response.json()["reason_codes"]
    assert not any("count(" in sql or "from objects" in sql or "from transfer_queue_items" in sql for sql in queries)
    # Session authentication may renew its own timestamps. Projection/domain
    # tables must remain untouched by this diagnostics GET.
    assert not any(sql.lstrip().startswith(("insert into console_read", "update console_read", "delete from console_read"))
                   for sql in queries)
    with engine.connect() as connection:
        assert rm.state(connection)["capture_enabled"] is False
        assert connection.execute(rm.bootstrap.select()).first() is None
