import os
import json
from datetime import timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
import base64
import hmac
import hashlib
import struct
from sqlalchemy import BigInteger, create_engine, select
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import sessionmaker


@compiles(BigInteger, "sqlite")
def _compile_big_integer_as_sqlite_integer(_type, _compiler, **_kwargs):
    return "INTEGER"


password_file = Path("/tmp/raijin-web-auth-import-password")
password_file.write_text("test-password", encoding="utf-8")
os.environ.setdefault("DATABASE_URL", "sqlite+pysqlite:///:memory:")
os.environ.setdefault("POSTGRES_PASSWORD_FILE", str(password_file))
os.environ.setdefault("OCI_RUNTIME_CONFIG_FILE", "/tmp/raijin-test-oci-runtime.json")

import app.main as main
from app.web_auth import ConsoleRole, PasswordHasher, load_web_auth_settings, validate_password


def test_bootstrap_creates_exactly_one_argon_admin(tmp_path, monkeypatch):
    bootstrap = tmp_path / "bootstrap-password"
    bootstrap.write_text("a locally protected bootstrap password", encoding="utf-8")
    database = create_engine(f"sqlite+pysqlite:///{tmp_path / 'auth.db'}")
    monkeypatch.setattr(main, "engine", database)
    monkeypatch.setattr(main, "SessionLocal", sessionmaker(bind=database, expire_on_commit=False))
    monkeypatch.setattr(main, "web_auth_settings", load_web_auth_settings({
        "RAIJIN_WEB_AUTH_MODE": "local", "RAIJIN_WEB_BIND_HOST": "127.0.0.1",
        "RAIJIN_WEB_AUTH_BOOTSTRAP_USERNAME": "admin",
        "RAIJIN_WEB_AUTH_BOOTSTRAP_PASSWORD_FILE": str(bootstrap),
    }))
    main.Base.metadata.create_all(database)
    main.ensure_console_auth_bootstrap()
    main.ensure_console_auth_bootstrap()
    with main.SessionLocal() as session:
        users = list(session.scalars(select(main.ConsoleUser)))
        assert len(users) == 1
        assert users[0].role == ConsoleRole.ADMIN
        assert users[0].password_hash.startswith("$argon2id$")
        assert PasswordHasher().verify(users[0].password_hash, "a locally protected bootstrap password")
        events = list(session.scalars(select(main.ConsoleAuthAuditEvent)))
        assert [event.event_type for event in events] == ["BOOTSTRAP_ADMIN_CREATED"]


def test_admin_user_creation_records_identity_and_returns_one_time_password(tmp_path, monkeypatch):
    database = create_engine(f"sqlite+pysqlite:///{tmp_path / 'user-create.db'}")
    monkeypatch.setattr(main, "SessionLocal", sessionmaker(bind=database, expire_on_commit=False))
    main.Base.metadata.create_all(database)
    with main.SessionLocal() as session:
        admin = main.ConsoleUser(username="admin", password_hash=PasswordHasher().hash("a secure test password"),
                                 role=ConsoleRole.ADMIN)
        session.add(admin); session.flush()
        request = SimpleNamespace(state=SimpleNamespace(console_principal={"id": admin.id}), client=None, headers={})
        created = main.console_create_user(main.ConsoleUserCreate(
            first_name="Ana", last_name="Silva", username="ana.silva@example.com", role=ConsoleRole.OPERATOR,
        ), request, session)
        user = session.scalar(select(main.ConsoleUser).where(main.ConsoleUser.username == "ana.silva@example.com"))
        assert user.display_name == "Ana Silva"
        assert user.email == "ana.silva@example.com"
        assert user.must_change_password is True
        assert PasswordHasher().verify(user.password_hash, created["temporary_password"])


def test_admin_can_edit_user_name_without_changing_login(tmp_path, monkeypatch):
    database = create_engine(f"sqlite+pysqlite:///{tmp_path / 'user-edit.db'}")
    monkeypatch.setattr(main, "SessionLocal", sessionmaker(bind=database, expire_on_commit=False))
    main.Base.metadata.create_all(database)
    with main.SessionLocal() as session:
        admin = main.ConsoleUser(username="admin", password_hash=PasswordHasher().hash("a secure test password"),
                                 role=ConsoleRole.ADMIN)
        user = main.ConsoleUser(username="ana.silva@example.com", email="ana.silva@example.com",
                                display_name="Ana Silva", password_hash=PasswordHasher().hash("another secure password"),
                                role=ConsoleRole.VIEWER)
        session.add_all((admin, user)); session.flush()
        request = SimpleNamespace(state=SimpleNamespace(console_principal={"id": admin.id}), client=None, headers={})
        changed = main.console_update_user(user.id, main.ConsoleUserUpdate(first_name="Ana", last_name="Souza"), request, session)
        assert changed["username"] == "ana.silva@example.com"
        assert changed["email"] == "ana.silva@example.com"
        assert changed["display_name"] == "Ana Souza"


def test_roles_and_route_policy_are_server_side_and_deny_unknown_paths():
    assert main.auth_route_requirement("/api/sources", "GET") is ConsoleRole.VIEWER
    assert main.auth_route_requirement("/api/sources", "POST") is ConsoleRole.OPERATOR
    assert main.auth_route_requirement("/api/settings", "GET") is ConsoleRole.VIEWER
    assert main.auth_route_requirement("/api/tasks/claim", "POST") == "INTERNAL"
    assert main.auth_route_requirement("/unclassified", "GET") == "DENY"
    assert main.auth_role_permits(ConsoleRole.ADMIN, ConsoleRole.OPERATOR)
    assert not main.auth_role_permits(ConsoleRole.VIEWER, ConsoleRole.OPERATOR)
    assert main.login_throttled(0, 5)
    assert main.login_throttled(10, 0)
    assert not main.login_throttled(9, 4)


def test_safe_dashboard_configuration_reads_are_available_to_viewers():
    assert main.auth_route_requirement("/api/runtime", "GET") is ConsoleRole.VIEWER
    assert main.auth_route_requirement("/api/settings", "GET") is ConsoleRole.VIEWER
    assert main.auth_route_requirement("/api/settings", "PUT") is ConsoleRole.ADMIN
    assert main.auth_route_requirement("/api/activity-refresh-settings", "GET") is ConsoleRole.VIEWER
    assert main.auth_route_requirement("/api/activity-refresh-settings", "PUT") is ConsoleRole.ADMIN
    assert main.auth_route_requirement("/api/auth/profile", "GET") is ConsoleRole.VIEWER
    assert main.auth_route_requirement("/api/auth/profile", "PATCH") is ConsoleRole.VIEWER
    assert main.auth_route_requirement("/api/console-presence/heartbeat", "POST") is ConsoleRole.VIEWER
    assert main.auth_route_requirement("/api/stream/operations", "GET") is ConsoleRole.VIEWER
    assert main.auth_route_requirement("/api/admin/auth-security-summary", "GET") is ConsoleRole.ADMIN
    assert main.auth_route_requirement("/api/admin/active-sessions", "GET") is ConsoleRole.ADMIN


def test_admin_web_bind_request_is_constrained_and_written_atomically(tmp_path, monkeypatch):
    control = tmp_path / "web-bind" / "request.json"
    monkeypatch.setenv("RAIJIN_WEB_BIND_REQUEST_FILE", str(control))
    monkeypatch.setenv("RAIJIN_WEB_BIND_RESULT_FILE", str(tmp_path / "web-bind" / "result.json"))
    monkeypatch.setattr(main, "web_auth_settings", load_web_auth_settings({
        "RAIJIN_WEB_AUTH_MODE": "local", "RAIJIN_WEB_BIND_HOST": "127.0.0.1",
        "RAIJIN_WEB_AUTH_BOOTSTRAP_REQUIRED": "false", "RAIJIN_WEB_AUTH_BOOTSTRAP_USERNAME": "admin",
    }))
    database = create_engine(f"sqlite+pysqlite:///{tmp_path / 'web-bind.db'}")
    monkeypatch.setattr(main, "SessionLocal", sessionmaker(bind=database, expire_on_commit=False))
    main.Base.metadata.create_all(database)
    with main.SessionLocal() as session:
        admin = main.ConsoleUser(username="admin", password_hash=PasswordHasher().hash("a secure test password"),
                                 role=ConsoleRole.ADMIN)
        session.add(admin); session.commit()
        request = SimpleNamespace(state=SimpleNamespace(console_principal={"id": admin.id}), client=None, headers={})
        with pytest.raises(main.HTTPException, match="Confirm network recreation"):
            main.console_update_web_bind(
                main.ConsoleWebBindUpdate(host="192.0.2.12", port=9443, transport="https"), request, session
            )
        payload = main.ConsoleWebBindUpdate(
            host="192.0.2.12", port=9443, transport="https", confirm_network_recreation=True
        )
        response = main.console_update_web_bind(payload, request, session)
    assert response["accepted"] is True
    assert control.exists()
    assert control.read_text(encoding="utf-8").find('"transport": "https"') >= 0
    assert control.read_text(encoding="utf-8").find('"confirm_network_recreation": true') >= 0
    with pytest.raises(main.HTTPException, match="IPv4 /32"):
        main.console_update_web_bind(main.ConsoleWebBindUpdate(host="192.0.2.12", port=8080, transport="http",
                                                               trusted_upstream_ips=["192.0.2.0/24"],
                                                               confirm_network_recreation=True), request, session)


def test_admin_web_bind_addresses_come_from_host_inventory(tmp_path, monkeypatch):
    control = tmp_path / "web-bind" / "request.json"
    control.parent.mkdir()
    control.parent.joinpath("interfaces.json").write_text(
        '[{"value":"127.0.0.1","label":"127.0.0.1 — Loopback only"},'
        '{"value":"10.0.0.12","label":"10.0.0.12 — ens3"}]', encoding="utf-8"
    )
    monkeypatch.setenv("RAIJIN_WEB_BIND_REQUEST_FILE", str(control))
    assert main.console_get_web_bind_addresses()["addresses"][1]["value"] == "10.0.0.12"


def test_console_update_requests_are_single_flight_and_status_is_sanitized(tmp_path, monkeypatch):
    request = tmp_path / "update" / "request.json"
    result = tmp_path / "update" / "result.json"
    revision = "a" * 40
    result.parent.mkdir()
    result.write_text(
        '{"state":"AVAILABLE","message":"Ready","current_revision":"' + "b" * 40 +
        '","available_revision":"' + revision + '","previous_revision":null,"progress":65,"impact":{"classification":"WEB_UI_ONLY","components":["WEB_UI"],"transfer_impact":"NONE","installation_strategy":"WEB_ONLY_ROLLING","rollout_eligible":true,"changed_files":["app/static/index.html"]},"updated_at":"now"}',
        encoding="utf-8",
    )
    monkeypatch.setenv("RAIJIN_UPDATE_REQUEST_FILE", str(request))
    monkeypatch.setenv("RAIJIN_UPDATE_RESULT_FILE", str(result))
    state = main.console_update_control_state()
    assert state["state"] == "AVAILABLE"
    assert state["available_revision"] == revision
    assert state["progress"] == 65
    assert state["impact"]["classification"] == "WEB_UI_ONLY"
    assert state["impact"]["installation_strategy"] == "WEB_ONLY_ROLLING"
    assert state["impact"]["rollout_eligible"] is True
    assert state["impact"]["changed_files"] == ["app/static/index.html"]
    accepted = main.request_console_update("apply", revision=revision)
    assert accepted["accepted"] is True and accepted["pending"] is True
    assert len(accepted["request_id"]) == 32
    assert json.loads(request.read_text(encoding="utf-8"))["request_id"] == accepted["request_id"]
    with pytest.raises(main.HTTPException, match="already being processed"):
        main.request_console_update("check")
    request.rename(request.with_name("request.json.processing"))
    with pytest.raises(main.HTTPException, match="already being processed"):
        main.request_console_update("check")


def test_update_stream_starts_with_persisted_state(tmp_path, monkeypatch):
    import asyncio
    from types import SimpleNamespace

    result = tmp_path / "result.json"
    result.write_text(json.dumps({"state": "BACKING_UP", "progress": 35,
                                  "request_id": "a" * 32, "updated_at": "now"}), encoding="utf-8")
    monkeypatch.setenv("RAIJIN_UPDATE_RESULT_FILE", str(result))
    monkeypatch.setenv("RAIJIN_UPDATE_REQUEST_FILE", str(tmp_path / "request.json"))

    async def first_event():
        class Request:
            state = SimpleNamespace(console_principal={"id": 1})
            checks = 0

            async def is_disconnected(self):
                self.checks += 1
                return self.checks > 1

        response = await main.console_stream_update_state(Request())
        frames = [frame async for frame in response.body_iterator]
        return frames[0]

    frame = asyncio.run(first_event())
    assert "event: update" in frame
    assert '"state":"BACKING_UP"' in frame
    assert '"request_id":"' + "a" * 32 + '"' in frame


def test_update_stream_emits_host_transition_after_snapshot(tmp_path, monkeypatch):
    import asyncio

    result = tmp_path / "result.json"
    monkeypatch.setenv("RAIJIN_UPDATE_RESULT_FILE", str(result))
    monkeypatch.setenv("RAIJIN_UPDATE_REQUEST_FILE", str(tmp_path / "request.json"))
    result.write_text(json.dumps({"state": "BACKING_UP", "request_id": "b" * 32}), encoding="utf-8")

    async def transitions():
        class Request:
            state = SimpleNamespace(console_principal={"id": 1})

            async def is_disconnected(self):
                return False

        response = await main.console_stream_update_state(Request())
        iterator = response.body_iterator
        try:
            first = await asyncio.wait_for(anext(iterator), timeout=3)
            result.write_text(json.dumps({"state": "DEPLOYING", "request_id": "b" * 32}), encoding="utf-8")
            second = await asyncio.wait_for(anext(iterator), timeout=3)
            return first, second
        finally:
            await iterator.aclose()

    first, second = asyncio.run(transitions())
    assert '"state":"BACKING_UP"' in first
    assert '"state":"DEPLOYING"' in second


def test_totp_accepts_current_window_and_rejects_wrong_pin():
    secret = main.generate_totp_secret()
    timestamp = 1_700_000_000
    key = base64.b32decode(secret + "=" * (-len(secret) % 8))
    digest = hmac.new(key, struct.pack(">Q", timestamp // 30), hashlib.sha1).digest()
    start = digest[-1] & 0x0F
    pin = str((struct.unpack(">I", digest[start:start + 4])[0] & 0x7fffffff) % 1_000_000).zfill(6)
    assert main.verify_totp(secret, pin, now=timestamp)
    assert not main.verify_totp(secret, "000000", now=timestamp)


def test_pending_mfa_qr_is_session_protected_and_contains_an_otpauth_payload(tmp_path, monkeypatch):
    database = create_engine(f"sqlite+pysqlite:///{tmp_path / 'mfa-qr.db'}")
    monkeypatch.setattr(main, "engine", database)
    monkeypatch.setattr(main, "SessionLocal", sessionmaker(bind=database, expire_on_commit=False))
    main.Base.metadata.create_all(database)
    with main.SessionLocal() as session:
        user = main.ConsoleUser(username="mfa-user", password_hash=PasswordHasher().hash("a secure test password"),
                                role=ConsoleRole.VIEWER, mfa_pending_secret_encrypted=main.mfa_encrypt("JBSWY3DPEHPK3PXP"))
        session.add(user); session.commit()
        request = SimpleNamespace(state=SimpleNamespace(console_principal={"id": user.id}))
        response = main.console_mfa_enrollment_qr(request, session)
    assert response.media_type == "image/svg+xml"
    assert b"<svg" in response.body
    assert main.auth_route_requirement("/api/auth/mfa/enrollment/qr", "GET") is ConsoleRole.VIEWER


def test_auth_security_summary_is_aggregate_and_detects_lockouts_and_denial_spikes(tmp_path, monkeypatch):
    database = create_engine(f"sqlite+pysqlite:///{tmp_path / 'auth-security.db'}")
    monkeypatch.setattr(main, "SessionLocal", sessionmaker(bind=database, expire_on_commit=False))
    main.Base.metadata.create_all(database)
    now = main.utcnow()
    with main.SessionLocal() as session:
        admin = main.ConsoleUser(username="admin", password_hash=PasswordHasher().hash("a secure test password"),
                                 role=ConsoleRole.ADMIN)
        session.add(admin)
        for index in range(main.CONSOLE_LOGIN_MAX_FAILURES):
            session.add(main.ConsoleLoginAttempt(identity_hash=f"origin-{index // main.CONSOLE_LOGIN_MAX_FAILURES}",
                                                  succeeded=False, created_at=now - timedelta(seconds=10)))
        for _ in range(main.CONSOLE_AUTH_DENIED_ALERT_THRESHOLD):
            session.add(main.ConsoleAuthAuditEvent(event_type="AUTHORIZATION_DENIED", result="DENIED",
                                                   target="/api/admin/users", created_at=now - timedelta(seconds=10)))
        session.add(main.ConsoleAuthAuditEvent(event_type="LOGIN_RATE_LIMITED", result="DENIED",
                                               target="redacted", created_at=now - timedelta(seconds=10)))
        session.commit()
        summary = main.console_auth_security_summary(session, now=now)
    assert summary["ready_admins"] == 1
    assert summary["bootstrap_required"] is False
    assert summary["active_lockouts"] == 1
    assert summary["rate_limited"] == 1
    assert summary["authorization_denied"] == main.CONSOLE_AUTH_DENIED_ALERT_THRESHOLD
    assert "origin" not in repr(summary)


def test_password_policy_rejects_obvious_common_bootstrap_passwords():
    with pytest.raises(ValueError, match="too common"):
        validate_password("passwordpassword")


def test_sessions_are_opaque_and_csrf_is_independently_hashed(tmp_path, monkeypatch):
    database = create_engine(f"sqlite+pysqlite:///{tmp_path / 'sessions.db'}")
    monkeypatch.setattr(main, "SessionLocal", sessionmaker(bind=database, expire_on_commit=False))
    main.Base.metadata.create_all(database)
    with main.SessionLocal() as session:
        user = main.ConsoleUser(username="admin", password_hash=PasswordHasher().hash("a secure test password"),
                                role=ConsoleRole.ADMIN)
        session.add(user); session.flush()
        token, csrf = main.create_console_session(session, user)
        session.commit()
        stored = session.scalar(select(main.ConsoleSession))
        assert stored.token_hash == main.hash_opaque_token(token)
        assert stored.csrf_hash == main.hash_opaque_token(csrf)
        assert token not in stored.token_hash and csrf not in stored.csrf_hash


def test_administrator_can_revoke_other_sessions_but_not_the_current_one(tmp_path, monkeypatch):
    database = create_engine(f"sqlite+pysqlite:///{tmp_path / 'session-revoke-policy.db'}")
    monkeypatch.setattr(main, "SessionLocal", sessionmaker(bind=database, expire_on_commit=False))
    main.Base.metadata.create_all(database)
    with main.SessionLocal() as session:
        admin = main.ConsoleUser(username="admin", password_hash=PasswordHasher().hash("a secure test password"),
                                 role=ConsoleRole.ADMIN)
        operator = main.ConsoleUser(username="operator-hml", password_hash=PasswordHasher().hash("another secure test password"),
                                    role=ConsoleRole.OPERATOR)
        session.add_all([admin, operator]); session.flush()
        main.create_console_session(session, admin)
        main.create_console_session(session, admin)
        main.create_console_session(session, operator)
        session.flush()
        own_sessions = list(session.scalars(select(main.ConsoleSession).where(main.ConsoleSession.user_id == admin.id)))
        own_session, other_own_session = own_sessions
        other_session = session.scalar(select(main.ConsoleSession).where(main.ConsoleSession.user_id == operator.id))
        request = SimpleNamespace(
            state=SimpleNamespace(console_principal={"id": admin.id}, console_session_id=own_session.id),
            client=None, headers={},
        )
        listed = main.console_list_sessions(request, session)
        assert next(row for row in listed if row["id"] == own_session.id)["is_current_user"] is True
        assert next(row for row in listed if row["id"] == own_session.id)["is_current"] is True
        assert next(row for row in listed if row["id"] == other_own_session.id)["is_current"] is False
        assert next(row for row in listed if row["id"] == other_session.id)["is_current_user"] is False
        with pytest.raises(main.HTTPException, match="cannot revoke their current"):
            main.console_revoke_session(own_session.id, request, session)
        assert own_session.revoked_at is None
        assert main.console_revoke_session(other_own_session.id, request, session)["id"] == other_own_session.id
        assert other_own_session.revoked_at is not None
        assert main.console_revoke_session(other_session.id, request, session)["id"] == other_session.id
        assert other_session.revoked_at is not None


def test_administrator_can_delete_another_user_and_preserve_auth_evidence(tmp_path, monkeypatch):
    database = create_engine(f"sqlite+pysqlite:///{tmp_path / 'user-delete.db'}")
    monkeypatch.setattr(main, "SessionLocal", sessionmaker(bind=database, expire_on_commit=False))
    main.Base.metadata.create_all(database)
    with main.SessionLocal() as session:
        admin = main.ConsoleUser(username="admin", password_hash=PasswordHasher().hash("a secure test password"),
                                 role=ConsoleRole.ADMIN)
        user = main.ConsoleUser(username="operator-hml", password_hash=PasswordHasher().hash("another secure test password"),
                                role=ConsoleRole.OPERATOR, mfa_enabled=True)
        session.add_all([admin, user]); session.flush()
        token, csrf = main.create_console_session(session, user)
        session.add(main.ConsoleMfaChallenge(user_id=user.id, token_hash=main.hash_opaque_token(token),
                                             origin_hash="origin", expires_at=main.utcnow()))
        session.add(main.ConsoleMfaRecoveryCode(user_id=user.id, code_hash=main.hash_opaque_token(csrf)))
        session.add(main.ConsolePasswordHistory(user_id=user.id, password_hash=user.password_hash))
        main.auth_audit(session, "LOGIN_SUCCEEDED", actor_user_id=user.id, target=user.username)
        session.commit()
        request = SimpleNamespace(
            state=SimpleNamespace(console_principal={"id": admin.id}), client=None, headers={},
        )
        response = main.console_delete_user(user.id, request, session)
        assert response.status_code == 204
        assert session.get(main.ConsoleUser, user.id) is None
        assert session.scalar(select(main.ConsoleSession.id).where(main.ConsoleSession.user_id == user.id)) is None
        assert session.scalar(select(main.ConsoleMfaChallenge.id).where(main.ConsoleMfaChallenge.user_id == user.id)) is None
        assert session.scalar(select(main.ConsoleMfaRecoveryCode.id).where(main.ConsoleMfaRecoveryCode.user_id == user.id)) is None
        assert session.scalar(select(main.ConsolePasswordHistory.id).where(main.ConsolePasswordHistory.user_id == user.id)) is None
        audit = main.console_auth_audit(limit=100, actor=None, event_type=None, result=None, session=session)
        prior = next(row for row in audit if row["event_type"] == "LOGIN_SUCCEEDED")
        deleted = next(row for row in audit if row["event_type"] == "USER_DELETED")
        assert prior["actor"] == "operator-hml"
        assert deleted["target"] == "operator-hml"
        with pytest.raises(main.HTTPException, match="cannot delete their own"):
            main.console_delete_user(admin.id, request, session)


@pytest.mark.parametrize("username", ["admin", "installed-admin"])
def test_internal_admin_cannot_be_deleted_by_another_admin(tmp_path, monkeypatch, username):
    database = create_engine(f"sqlite+pysqlite:///{tmp_path / 'protected-user.db'}")
    main.Base.metadata.create_all(database)
    monkeypatch.setattr(main, "web_auth_settings", SimpleNamespace(bootstrap_username="installed-admin"))
    with sessionmaker(bind=database)() as session:
        actor = main.ConsoleUser(username="other-admin", password_hash="unused", role=ConsoleRole.ADMIN)
        user = main.ConsoleUser(username=username, password_hash="unused", role=ConsoleRole.ADMIN)
        session.add_all([actor, user])
        session.commit()
        request = SimpleNamespace(state=SimpleNamespace(console_principal={"id": actor.id}))
        assert main.console_user_view(user)["is_internal_admin"]
        assert not main.console_user_view(actor)["is_internal_admin"]
        with pytest.raises(main.HTTPException, match="internal administrator account") as error:
            main.console_delete_user(user.id, request, session)
        assert error.value.status_code == 422
        assert session.get(main.ConsoleUser, user.id) is user


def test_password_history_rejects_current_and_last_configured_passwords(tmp_path, monkeypatch):
    database = create_engine(f"sqlite+pysqlite:///{tmp_path / 'password-history.db'}")
    monkeypatch.setattr(main, "SessionLocal", sessionmaker(bind=database, expire_on_commit=False))
    main.Base.metadata.create_all(database)
    with main.SessionLocal() as session:
        user = main.ConsoleUser(username="operator-hml", password_hash=PasswordHasher().hash("first secure test password"),
                                role=ConsoleRole.OPERATOR)
        session.add(user); session.flush()
        with pytest.raises(ValueError, match="current password"):
            main.replace_console_password(session, user, "first secure test password", history_count=3)
        main.replace_console_password(session, user, "second secure test password", history_count=3)
        session.commit()
        with pytest.raises(ValueError, match="last 3"):
            main.replace_console_password(session, user, "first secure test password", history_count=3)
        main.replace_console_password(session, user, "third secure test password", history_count=0)
        session.commit()
        assert main.console_password_reused(session, user, "second secure test password", 3)


def test_console_profile_normalization_is_safe_and_does_not_change_username():
    assert main.normalize_console_profile(" Ana Maria ", " ANA@example.COM ") == ("Ana Maria", "ana@example.com")
    assert main.normalize_console_profile("", "") == (None, None)
    with pytest.raises(ValueError, match="Email"):
        main.normalize_console_profile("Ana", "not-an-email")


def test_profile_view_exposes_editable_name_parts_but_preserves_identity_fields():
    user = main.ConsoleUser(username="ana@example.com", email="ana@example.com", display_name="Ana Silva")
    profile = main.console_profile_view(user)
    assert profile["first_name"] == "Ana"
    assert profile["last_name"] == "Silva"
    assert profile["username"] == "ana@example.com"
    assert profile["email"] == "ana@example.com"


def test_console_username_accepts_existing_aliases_and_corporate_email_logins():
    assert main.normalize_username("operator-hml") == "operator-hml"
    assert main.normalize_username("Igor.Nicoli@Oracle.Com") == "igor.nicoli@oracle.com"
    with pytest.raises(ValueError, match="email address"):
        main.normalize_username("igor.nicoli@oracle")


def test_only_administrators_without_mfa_receive_enrollment_recommendation():
    password_hash = PasswordHasher().hash("a secure test password")
    admin_without_mfa = main.ConsoleUser(username="admin", password_hash=password_hash, role=ConsoleRole.ADMIN)
    admin_with_mfa = main.ConsoleUser(username="admin-mfa", password_hash=password_hash,
                                      role=ConsoleRole.ADMIN, mfa_enabled=True)
    operator_without_mfa = main.ConsoleUser(username="operator", password_hash=password_hash,
                                            role=ConsoleRole.OPERATOR)
    assert main.admin_mfa_enrollment_recommended(admin_without_mfa)
    assert not main.admin_mfa_enrollment_recommended(admin_with_mfa)
    assert not main.admin_mfa_enrollment_recommended(operator_without_mfa)


def test_legacy_mfa_is_migrated_and_a_user_can_remove_one_of_two_authenticators(tmp_path, monkeypatch):
    database = create_engine(f"sqlite+pysqlite:///{tmp_path / 'multiple-mfa.db'}")
    monkeypatch.setattr(main, "SessionLocal", sessionmaker(bind=database, expire_on_commit=False))
    main.Base.metadata.create_all(database)
    with main.SessionLocal() as session:
        user = main.ConsoleUser(username="admin", password_hash=PasswordHasher().hash("a secure test password"),
                                role=ConsoleRole.ADMIN, mfa_enabled=True,
                                mfa_secret_encrypted=main.mfa_encrypt("JBSWY3DPEHPK3PXP"))
        session.add(user); session.commit()
        main.migrate_legacy_mfa_authenticators()
        authenticators = main.console_mfa_authenticators(session, user.id)
        assert [item.label for item in authenticators] == ["Authenticator 1"]
        second = main.ConsoleMfaAuthenticator(user_id=user.id, label="Authenticator 2",
                                              secret_encrypted=main.mfa_encrypt("KRSXG5A="))
        session.add(second); session.flush()
        _, _csrf = main.create_console_session(session, user); session.flush()
        current = session.scalar(select(main.ConsoleSession).where(main.ConsoleSession.user_id == user.id))
        request = SimpleNamespace(state=SimpleNamespace(console_principal={"id": user.id},
                                                        console_session_id=current.id), client=None, headers={})
        result = main.console_remove_mfa_authenticator(second.id, request, session)
        assert result["mfa_enabled"] is True
        assert len(result["mfa_authenticators"]) == 1
        remaining_id = result["mfa_authenticators"][0]["id"]
        result = main.console_remove_mfa_authenticator(remaining_id, request, session)
        assert result["mfa_enabled"] is False
        assert result["mfa_authenticators"] == []


def test_bootstrap_revokes_existing_sessions_after_service_restart(tmp_path, monkeypatch):
    bootstrap = tmp_path / "bootstrap-password"
    bootstrap.write_text("a locally protected bootstrap password", encoding="utf-8")
    database = create_engine(f"sqlite+pysqlite:///{tmp_path / 'restart.db'}")
    monkeypatch.setattr(main, "engine", database)
    monkeypatch.setattr(main, "SessionLocal", sessionmaker(bind=database, expire_on_commit=False))
    monkeypatch.setattr(main, "web_auth_settings", load_web_auth_settings({
        "RAIJIN_WEB_AUTH_MODE": "local", "RAIJIN_WEB_BIND_HOST": "127.0.0.1",
        "RAIJIN_WEB_AUTH_BOOTSTRAP_USERNAME": "admin",
        "RAIJIN_WEB_AUTH_BOOTSTRAP_PASSWORD_FILE": str(bootstrap),
    }))
    main.Base.metadata.create_all(database)
    main.ensure_console_auth_bootstrap()
    with main.SessionLocal() as session:
        admin = session.scalar(select(main.ConsoleUser).where(main.ConsoleUser.username == "admin"))
        main.create_console_session(session, admin)
        session.commit()
    main.ensure_console_auth_bootstrap()
    with main.SessionLocal() as session:
        restored = session.scalar(select(main.ConsoleSession))
        assert restored.revoked_at is not None
        assert restored.revoke_reason == "service_restart"
