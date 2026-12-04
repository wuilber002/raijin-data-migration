"""Real HTTP middleware: operator permission, CSRF, maintenance and revalidation."""
from fastapi.testclient import TestClient
from app import main, maintenance
from test_maintenance_http import client_for, http_runtime
from test_copy_retry import failed


def test_http_copy_retry_permission_confirmation_and_duplicate(http_runtime):
    with main.SessionLocal() as session:
        _, wave, _, item = failed(session)
        wave_id, item_id = wave.id, item.id
    path = f"/api/waves/{wave_id}/retry-copy"
    viewer = client_for("VIEWER")
    preview = viewer.get(f"/api/waves/{wave_id}/copy-retry-preview")
    assert preview.status_code == 200
    payload = dict(confirmed=True, items=preview.json()["items"])
    assert TestClient(main.app).post(path, json=payload).status_code == 401
    assert viewer.post(path, json=payload).status_code == 403
    operator = client_for("OPERATOR")
    operator.headers.pop("x-raijin-csrf-token")
    assert operator.post(path, json=payload).status_code == 403
    operator.headers["x-raijin-csrf-token"] = "csrf"
    assert operator.post(path, json={**payload, "confirmed":False}).status_code == 409
    result = operator.post(path, json=payload)
    assert result.status_code == 200, result.text
    assert result.json()["restore_submitted"] is False
    assert operator.post(path, json=payload).status_code == 409
    with main.SessionLocal() as session:
        assert session.get(main.TransferQueueItem, item_id).state == "READY"
        assert main.runtime_settings(session).continuous_transfer_drain_requested


def test_http_copy_retry_maintenance_and_invalid_batch(http_runtime):
    with main.SessionLocal() as session:
        _, wave, _, _ = failed(session)
        wave_id = wave.id
    operator = client_for("OPERATOR")
    path = f"/api/waves/{wave_id}/retry-copy"
    payload = dict(confirmed=True, items=operator.get(f"/api/waves/{wave_id}/copy-retry-preview").json()["items"])
    for items in ([], payload["items"]*101, payload["items"]*2):
        assert operator.post(path, json={**payload, "items":items}).status_code == 422
    with main.SessionLocal.begin() as session:
        session.execute(maintenance.control.update().values(active=True, state="QUIESCENT"))
    assert operator.post(path, json=payload).status_code == 423
