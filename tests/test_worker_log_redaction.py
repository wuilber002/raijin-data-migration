"""Worker loop diagnostics must not expose arbitrary exception text in host logs."""

import os
from pathlib import Path


_password = Path("/tmp/raijin-test-password-worker-log-redaction")
_password.write_text("test-password", encoding="utf-8")
os.environ.setdefault("DATABASE_URL", "sqlite+pysqlite:///:memory:")
os.environ.setdefault("POSTGRES_PASSWORD_FILE", str(_password))
os.environ.setdefault("OCI_RUNTIME_CONFIG_FILE", "/tmp/raijin-test-oci-runtime.json")

import app.component_worker as component_worker
import app.controller_worker as controller_worker


def test_component_worker_loop_redacts_untrusted_exception(monkeypatch, capsys):
    states = iter([False, True])
    monkeypatch.setattr(component_worker, "ROLE", "raikou-ko")
    monkeypatch.setattr(component_worker, "worker_shutdown_requested", lambda: next(states))
    monkeypatch.setattr(component_worker, "write_heartbeat", lambda **_kwargs: None)
    monkeypatch.setattr(component_worker.signal, "signal", lambda *_args: None)
    monkeypatch.setattr(component_worker.time, "sleep", lambda *_args: None)

    def fail(_role):
        raise RuntimeError("secret_access_key=private-value")

    component_worker.main(fail)
    output = capsys.readouterr().out
    assert "worker loop error: RuntimeError" in output
    assert "private-value" not in output


def test_controller_worker_loop_redacts_untrusted_exception(monkeypatch, capsys):
    states = iter([False, True])
    monkeypatch.setattr(controller_worker, "worker_shutdown_requested", lambda: next(states))
    monkeypatch.setattr(controller_worker, "write_heartbeat", lambda **_kwargs: None)
    monkeypatch.setattr(controller_worker.signal, "signal", lambda *_args: None)

    def fail(_role):
        raise RuntimeError("secret_access_key=private-value")

    monkeypatch.setattr(controller_worker, "run_once", fail)
    controller_worker.main()
    output = capsys.readouterr().out
    assert "controller worker loop error: RuntimeError" in output
    assert "private-value" not in output
