import json
import runpy
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace

import pytest
from sqlalchemy import create_engine, select
from sqlalchemy.orm import sessionmaker

from app import main, platform_uptime as uptime


@pytest.fixture
def factory(monkeypatch,tmp_path):
    engine = create_engine("sqlite://")
    main.ConsoleAuthAuditEvent.__table__.create(engine)
    monkeypatch.delenv("RAIJIN_MANUAL_RESTART", raising=False)
    for name in ("WEB_BIND", "UPDATE"):
        monkeypatch.setenv(f"RAIJIN_{name}_REQUEST_FILE",str(tmp_path/name))
        monkeypatch.setenv(f"RAIJIN_{name}_RESULT_FILE",str(tmp_path/(name+".result")))
    return sessionmaker(engine)


@pytest.mark.parametrize("kind", ["WEB_BIND","UPDATE"])
def test_console_start_requires_matching_request_and_does_not_reuse_actor(factory,monkeypatch,tmp_path,kind):
    token="a"*32
    now=datetime.now(timezone.utc)
    request=dict(request_id=token,maintenance_id="b"*32,revision=uptime.RAIJIN_BUILD_REVISION,action="apply")
    (tmp_path/(kind+".processing")).write_text(json.dumps(request))
    result=tmp_path/(kind+".result")
    result.write_text(json.dumps(dict(request,state="CANCELLED",status="FAILED")))
    monkeypatch.setenv("RAIJIN_HOST_BOOT_ID","first")
    with factory.begin() as session:
        session.add(main.ConsoleAuthAuditEvent(event_type="UPDATE_REQUESTED" if kind=="UPDATE" else "WEB_BIND_CHANGE_REQUESTED",
            actor_username="ana",target=request["revision"],created_at=now,
            detail_json=json.dumps(dict(request,display_name="Ana Silva"))))
        assert uptime.record_start(session,now)["cause"]=="UNKNOWN"
        result.write_text(json.dumps(dict(request,state="VERIFYING",status="RUNNING")))
        start=uptime.record_start(session,now)
        assert start["requested_by"]=="Ana Silva" and start["requested_at"]==now.isoformat()
        assert start["cause"]==kind and start["host_rebooted"] is False
        monkeypatch.setenv("RAIJIN_HOST_BOOT_ID","second")
        again=uptime.record_start(session,now+timedelta(minutes=1))
        assert again["cause"]=="UNKNOWN" and again["host_rebooted"]
        assert "requested_by" not in again


def test_manual_restart_is_attributed_once_and_uptime_uses_monotonic_time(factory,monkeypatch):
    app=SimpleNamespace(state=SimpleNamespace())
    assert uptime.snapshot(app) is None
    now=datetime.now(timezone.utc)
    receipt=dict(id="c"*32,actor="opc",requested_at=now.isoformat())
    monkeypatch.setenv("RAIJIN_MANUAL_RESTART",json.dumps(receipt))
    uptime.begin(app,factory)
    monkeypatch.setattr(uptime.time,"monotonic",lambda:app.state.raijin_started+300.5)
    assert uptime.snapshot(app)["seconds"]==300
    assert uptime.snapshot(app)["requested_by"]=="opc"
    with factory.begin() as session:
        saved=session.scalar(select(main.ConsoleAuthAuditEvent))
        assert saved.actor_username=="opc" and saved.event_type=="RAIJIN_STARTED"
        assert uptime.record_start(session,now)["cause"]=="UNKNOWN"


def test_startup_without_audit_storage_does_not_guess_an_operator():
    app=SimpleNamespace(state=SimpleNamespace())
    uptime.begin(app,sessionmaker(create_engine("sqlite://")))
    assert uptime.snapshot(app)["cause"]=="UNKNOWN"


def test_operator_restart_checks_maintenance_and_cleans_marker(tmp_path,monkeypatch):
    restart=runpy.run_path("scripts/restart-raijin.py")["restart"]
    env=restart.__globals__
    marker=tmp_path/"marker"
    env.update(CONTROL=tmp_path,WEB=tmp_path,MARKER=marker)
    state=dict(active=True,quiescent=False,state="DRAINING")
    calls=[]
    monkeypatch.setattr(env["subprocess"],"check_output",lambda *a,**k:json.dumps(state))
    def simulate(cmd,check):
        calls.append(cmd)
        assert check and json.loads(marker.read_text())["actor"]
    monkeypatch.setattr(env["subprocess"],"run",simulate)
    with pytest.raises(SystemExit):
        restart()
    assert not calls and not marker.exists()
    state.update(quiescent=True,state="QUIESCENT")
    restart()
    assert calls==[["systemctl","restart","raijin-data-migration.service"]]
    assert not marker.exists()


def test_update_attribution_is_limited_to_verified_worker_starts(monkeypatch):
    from types import SimpleNamespace
    from app import update_runtime_progress
    app = SimpleNamespace(state=SimpleNamespace(raijin_start=dict(
        cause='UPDATE', update_id='a'*32, requested_by='Ana', requested_at='2026-12-30T12:00:00Z')))
    progress = dict(component='full', steps=[dict(id='workers-startup', state='SUCCEEDED',
        started_at='2026-12-30T12:01:00Z', finished_at='2026-12-30T12:01:15Z')])
    monkeypatch.setattr(update_runtime_progress, 'read_progress', lambda *_: progress)
    clocks = dict(items=[dict(id=key, basis='container', state='running', started_at=stamp)
                         for key, stamp in [('transfer_worker', '2026-12-30T12:01:10Z'),
                                            ('raikou_sei_worker', '2026-12-30T13:01:10Z'),
                                            ('postgres_container', '2026-12-30T12:01:10Z')]])
    uptime.attribute_workers(app, clocks)
    assert [row.get('requested_by') for row in clocks['items']] == ['Ana', None, None]
