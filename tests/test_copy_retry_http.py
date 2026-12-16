"""Real HTTP middleware: operator permission, CSRF, maintenance and revalidation."""
import json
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
    assert preview.json()['upper_bound_id'] == item_id
    assert viewer.get(f'/api/waves/{wave_id}/copy-retry-preview?until_id=0').json()['items'] == []
    assert viewer.get(f'/api/waves/{wave_id}/copy-retry-preview?until_id=-1').status_code == 422
    assert viewer.get(f'/api/waves/{wave_id}/copy-retry-preview?after_id={2**63}').status_code == 422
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


def test_http_copy_retry_requires_json_content_type(http_runtime):
    with main.SessionLocal() as session:
        _, wave, obj, item = failed(session)
        wave_id, item_id, object_id = wave.id, item.id, obj.id
    operator = client_for("OPERATOR")
    path = f"/api/waves/{wave_id}/retry-copy"
    preview = operator.get(f"/api/waves/{wave_id}/copy-retry-preview").json()
    body = json.dumps({"confirmed":True, "items":[
        {"queue_item_id":row["queue_item_id"], "fingerprint":row["fingerprint"]}
        for row in preview["items"]]})
    rejected = operator.post(path, content=body, headers={"content-type":"text/plain;charset=UTF-8"})
    assert rejected.status_code == 422
    with main.SessionLocal() as session:
        assert session.get(main.TransferQueueItem, item_id).state == "FAILED"
        assert session.get(main.ObjectRecord, object_id).state == "FAILED"
    accepted = operator.post(path, content=body, headers={"content-type":"application/json"})
    assert accepted.status_code == 200, accepted.text
    assert accepted.json()["requeued"] == 1
    assert accepted.json()["restore_submitted"] is False
    with main.SessionLocal() as session:
        assert session.get(main.TransferQueueItem, item_id).state == "READY"
