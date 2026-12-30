"""HTTP admission, actual RBAC/CSRF middleware and update cancellation tests."""

from datetime import timedelta
import json
import os
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import BigInteger, create_engine, select
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker
from starlette.responses import StreamingResponse

os.environ.setdefault("DATABASE_URL", "sqlite+pysqlite:///:memory:")
_password = Path("/tmp/raijin-maintenance-http-test-password")
_password.write_text("maintenance-test-only", encoding="utf-8")
os.environ.setdefault("POSTGRES_PASSWORD_FILE", str(_password))
from app import main, maintenance as m
from app.maintenance_routes import MaintenanceRoute
from app.web_auth import load_web_auth_settings


@compiles(BigInteger, "sqlite")
def _big_integer(_type, _compiler, **_kwargs):
    return "INTEGER"


def attach_import_route(source):
    """Use a discovered regional route without external AWS calls."""
    source.aws_connection = main.AwsConnection(label='test-connection', secret_ocid='test-secret',
        aws_account_id='123456789012', default_region=source.aws_region, control_bucket='test-control')
    source.aws_connection_region = main.AwsConnectionRegion(aws_connection=source.aws_connection,
        aws_region=source.aws_region, control_bucket='test-control', s3_addressing_style='auto', active=True)
    source.aws_bucket_region = source.aws_region
    source.aws_endpoint_snapshot_json = json.dumps(dict(sts_endpoint_url=None, s3_endpoint_url=None,
        s3control_endpoint_url=None, s3_addressing_style='auto', tls_ca_bundle_path=None))


@pytest.fixture
def http_runtime(tmp_path, monkeypatch, runtime_database):
    engine = create_engine(f"sqlite+pysqlite:///{runtime_database}", connect_args={"check_same_thread": False})
    factory = sessionmaker(bind=engine, expire_on_commit=False)
    main.Base.metadata.create_all(engine)
    monkeypatch.setattr(main, "SessionLocal", factory)
    monkeypatch.setattr(main, "web_auth_settings", load_web_auth_settings({"RAIJIN_WEB_AUTH_MODE":"local", "RAIJIN_WEB_BIND_HOST":"127.0.0.1", "RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED":"false"}))
    monkeypatch.setenv("RAIJIN_UPDATE_REQUEST_FILE", str(tmp_path / "request.json"))
    monkeypatch.setenv("RAIJIN_UPDATE_RESULT_FILE", str(tmp_path / "result.json"))
    with factory() as session:
        session.add(main.RuntimeSettings(id=1, continuous_transfer_drain_requested=True))
        for role in ("ADMIN", "OPERATOR", "VIEWER"):
            user = main.ConsoleUser(username=role.lower(), role=role, password_hash="unused-in-token-fixture", must_change_password=False)
            session.add(user); session.flush()
            session.add(main.ConsoleSession(user_id=user.id, token_hash=main.hash_opaque_token(role),
                csrf_hash=main.hash_opaque_token("csrf"), idle_expires_at=main.utcnow()+timedelta(hours=1), expires_at=main.utcnow()+timedelta(hours=1)))
        session.commit()
    yield engine, tmp_path
    engine.dispose()


def client_for(role):
    client = TestClient(main.app)
    client.cookies.set(main.CONSOLE_SESSION_COOKIE, role)
    client.headers["x-raijin-csrf-token"] = "csrf"
    return client


def test_operator_shared_settings_do_not_grant_platform_administration(http_runtime):
    operator = client_for("OPERATOR")
    for method, path in [
        ("GET", "/api/admin/users"), ("PUT", "/api/settings"),
        ("PUT", "/api/admin/auth-settings"), ("GET", "/api/admin/updates"),
        ("GET", "/api/admin/postgres-backup/configuration"), ("POST", "/api/admin/maintenance/enter"),
    ]:
        assert operator.request(method, path).status_code == 403
    for path in ["/api/admin/auth-audit", "/api/admin/application-logs",
                 "/api/admin/executive-automation", "/api/admin/executive-report-configurations",
                 "/api/aws-connections", "/api/oci/buckets"]:
        assert client_for("VIEWER").get(path).status_code == 403
        assert main.auth_route_requirement(path, "GET") == main.ConsoleRole.OPERATOR
    path = "/api/global-aws-pricing/settings"
    data = dict(cost_estimation_enabled=True, cost_pricing_auto_refresh_enabled=True, cost_pricing_refresh_days=3)
    assert operator.put(path, json={**data, "max_throughput_mbps": 12}).status_code == 422
    assert operator.put(path, json=data, headers={"x-raijin-csrf-token":"invalid"}).status_code == 403
    assert operator.put(path, json=data).status_code == 200
    assert operator.get("/api/settings").json()["cost_pricing_refresh_days"] == 3


def test_admin_role_and_csrf_are_enforced_before_maintenance(http_runtime):
    engine, _ = http_runtime
    assert TestClient(main.app).post("/api/admin/maintenance/enter", json={}).status_code == 401
    for role in ("VIEWER", "OPERATOR"):
        assert client_for(role).post("/api/admin/maintenance/enter", json={}).status_code == 403
    admin = client_for("ADMIN")
    assert admin.post("/api/admin/maintenance/enter", json={}, headers={"x-raijin-csrf-token":"wrong"}).status_code == 403
    assert not m.status(engine)["active"]
    assert admin.post("/api/admin/maintenance/enter", json={"reason":"HTTP test"}).status_code == 200
    assert client_for("VIEWER").get("/api/maintenance").json()["active"]
    assert client_for("VIEWER").get("/api/admin/maintenance/preview").status_code == 403
    assert admin.post("/api/sources", json={}).status_code == 423


def test_streaming_export_stays_registered_until_the_body_finishes(http_runtime):
    engine, _ = http_runtime
    app = FastAPI()
    app.router.route_class = MaintenanceRoute
    observed = []

    @app.get("/api/export.csv")
    def export():
        def body():
            observed.append(len(m.status(engine)["operations"]))
            m.enter(engine, actor="test", reason="during export")
            for component in m.COMPONENTS:
                m.admit(engine, component, worker=True)
            observed.append(m.status(engine)["quiescent"])
            yield "a,b\n"
        return StreamingResponse(body(), media_type="text/csv")

    assert TestClient(app).get("/api/export.csv").text == "a,b\n"
    assert observed == [1, False]
    assert m.status(engine)["quiescent"]
    assert TestClient(app).get("/api/export.csv").status_code == 423


def test_update_cancel_is_correlated_and_rejected_during_migration(http_runtime):
    engine, root = http_runtime
    entry = m.enter(engine, actor="admin", reason="update", revision="a"*40)
    state = {"request_id":"b"*32,"maintenance_id":entry["execution_id"],"state":"DRAINING"}
    (root / "request.json.processing").write_text("{}")
    (root / "result.json").write_text(json.dumps(state))
    client = client_for("ADMIN")
    assert client.post("/api/admin/updates/cancel", json={"request_id":"c"*32}).status_code == 409
    assert client.post("/api/admin/updates/cancel", json={"request_id":"b"*32}).status_code == 202
    assert client.post("/api/admin/updates/cancel", json={"request_id":"b"*32}).status_code == 202
    assert main.console_update_control_state()["cancel_requested"]
    assert m.status(engine)["active"]
    state["state"] = "DEPLOYING"
    (root / "result.json").write_text(json.dumps(state))
    assert client.post("/api/admin/updates/cancel", json={"request_id":"b"*32}).status_code == 409
    assert client.post("/api/admin/maintenance/resume", json={"execution_id":entry["execution_id"], "confirmed":True}).status_code == 409


def test_host_failure_reconciliation_keeps_barrier_after_api_restart(http_runtime):
    engine, root = http_runtime
    entry = m.enter(engine, actor="admin", reason="update", revision="a"*40)
    for component in m.COMPONENTS:
        m.admit(engine, component, worker=True)
    m.mark(engine, "UPDATING", execution_id=entry["execution_id"])
    (root / "result.json").write_text(json.dumps({"maintenance_id":entry["execution_id"],"state":"FAILED"}))
    snapshot = client_for("VIEWER").get("/api/maintenance").json()
    assert snapshot["active"] and snapshot["state"] == "ERROR_PAUSED"
    (root / "result.json").write_text(json.dumps({"state":"CURRENT"}))
    assert client_for("VIEWER").get("/api/maintenance").json()["update_result"]["state"] == "FAILED"
    assert client_for("ADMIN").post("/api/admin/maintenance/resume",json={"execution_id":entry["execution_id"],"confirmed":True}).status_code == 200
    with engine.connect() as connection:
        assert connection.execute(select(main.RuntimeSettings.continuous_transfer_drain_requested)).scalar()


def test_check_preserves_cancelled_result_before_host_replaces_it(http_runtime):
    engine, root = http_runtime
    entry = m.enter(engine, actor='admin', reason='update', revision='a'*40)
    m.mark(engine, 'UPDATING', execution_id=entry['execution_id'])
    (root/'result.json').write_text(json.dumps(dict(state='CANCELLED',
        maintenance_id=entry['execution_id'], backup_outcome='VERIFIED')))
    assert client_for('ADMIN').post('/api/admin/updates/check').status_code == 202
    snapshot = m.status(engine)
    assert snapshot['active'] and snapshot['state'] == 'PAUSED_AFTER_UPDATE'
    assert snapshot['update_result']['backup_outcome'] == 'VERIFIED'


def test_two_admin_requests_publish_only_one_complete_host_document(http_runtime):
    from concurrent.futures import ThreadPoolExecutor
    from threading import Barrier
    from fastapi import HTTPException
    _, root = http_runtime
    start=Barrier(2)
    def request():
        start.wait(timeout=5)
        try:
            return main.request_console_update("check")["request_id"]
        except HTTPException as error:
            return error.status_code
    with ThreadPoolExecutor(max_workers=2) as pool:
        results=list(pool.map(lambda _:request(),range(2)))
    assert results.count(409) == 1
    document=json.loads((root / "request.json").read_text())
    assert document["request_id"] in results and document["action"] == "check"
    assert not list(root.glob("request-*.tmp"))


def test_running_host_lock_prevents_a_second_request(http_runtime):
    import fcntl
    from fastapi import HTTPException
    _, root = http_runtime
    with (root / "lock").open("a") as lock:
        fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
        with pytest.raises(HTTPException) as error:
            main.request_console_update("check")
        assert error.value.status_code == 409
    assert not (root / "request.json").exists()


@pytest.mark.parametrize('held_state', [None, 'QUIESCENT', 'PAUSED_AFTER_UPDATE', 'ERROR_PAUSED', 'UPDATING'])
def test_apply_requires_explicit_confirmation_and_protocol_acknowledgements(http_runtime, held_state):
    engine, root = http_runtime
    from app import backup_config
    values = backup_config.validate(dict(region='sa-saopaulo-1', bucket='backups',
        automatic_prefix='daily', update_prefix='update', restore_prefix='restore',
        automatic_enabled=False, cron='0 2 * * *', timezone='UTC'),
        discovered_namespace='namespace', discovered_tenancy='tenancy')
    with engine.begin() as connection:
        backup_config.save(connection, values, expected_revision=0, actor_id=1)
    (root / "result.json").write_text(json.dumps({"state":"AVAILABLE","available_revision":"a"*40}))
    admin=client_for("ADMIN")
    assert admin.post("/api/admin/updates/apply",json={"revision":"a"*40}).status_code == 409
    assert not m.status(engine)["active"]
    assert admin.post("/api/admin/updates/apply",json={"revision":"a"*40,"enter_maintenance":True}).status_code == 409
    for component in m.COMPONENTS:
        token=m.admit(engine,component,worker=True)
        m.finish(engine,token,component,worker=True)
    entry = None
    if held_state:
        entry = m.enter(engine, actor='admin', reason='existing window',
                        revision=None if held_state=='QUIESCENT' else 'b'*40)
        for component in m.COMPONENTS:
            m.admit(engine, component, worker=True)
        if held_state != 'QUIESCENT':
            m.mark(engine, held_state, execution_id=entry['execution_id'])
    response=admin.post("/api/admin/updates/apply",json={"revision":"a"*40,"enter_maintenance":True})
    if held_state == 'UPDATING':
        assert response.status_code == 409
        assert not (root / "request.json").exists()
        assert m.status(engine)['target_revision'] == 'b'*40
        return
    assert response.status_code == 202
    snapshot=m.status(engine)
    assert snapshot["active"] and snapshot["target_revision"] == "a"*40
    if entry:
        assert (snapshot['execution_id'],snapshot['generation']) == (entry['execution_id'],entry['generation'])
    assert json.loads((root / "request.json").read_text())["maintenance_id"] == snapshot["execution_id"]
    assert admin.post("/api/admin/updates/apply",json={"revision":"a"*40,"enter_maintenance":True}).status_code == 409
