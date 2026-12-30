"""Identify one API startup. Never infer an operator from the last login."""
from datetime import datetime, timedelta, timezone
import json
import logging
import os
from pathlib import Path
import re
import time

from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError

from app.runtime_context import RAIJIN_BUILD_REVISION


def _json(value):
    try:
        data = json.loads(value)
        return data if isinstance(data, dict) else {}
    except (ValueError, TypeError):
        return {}


def _file(path):
    try:
        with path.open(encoding="utf-8") as stream:
            return _json(stream.read(32769))
    except (OSError, UnicodeError):
        return {}


def _cause(now):
    manual = _json(os.getenv("RAIJIN_MANUAL_RESTART"))
    if manual:
        try:
            requested = datetime.fromisoformat(manual["requested_at"])
            if (timedelta(0) <= now - requested <= timedelta(minutes=30)
                    and isinstance(manual.get("actor"), str)
                    and re.fullmatch(r"[a-zA-Z0-9_.@-]{1,128}", manual["actor"])):
                return "MANUAL", manual.get("id"), manual
        except (KeyError, TypeError, ValueError):
            pass
    for kind, root in (("UPDATE", "update-control"), ("WEB_BIND", "web-bind-control")):
        path = Path(os.environ.get(f"RAIJIN_{kind}_REQUEST_FILE", f"/run/{root}/request.json"))
        request = _file(path.with_name(path.name + ".processing"))
        if not request:
            continue
        result = _file(Path(os.environ.get(f"RAIJIN_{kind}_RESULT_FILE", path.with_name("result.json"))))
        if kind == "UPDATE":
            if (request.get("action") != "apply" or request.get("revision") != RAIJIN_BUILD_REVISION
                    or result.get("state") != "VERIFYING" or result.get("request_id") != request.get("request_id")
                    or result.get("maintenance_id") != request.get("maintenance_id")):
                continue
        elif result.get("status") != "RUNNING":
            continue
        return kind, request.get("request_id"), request
    return "UNKNOWN", None, {}


def record_start(session, now):
    from app.main import ConsoleAuthAuditEvent as Audit, utc_timestamp

    kind, token, request = _cause(now)
    info = {"started_at": now, "cause": "UNKNOWN"}
    boot = os.getenv("RAIJIN_HOST_BOOT_ID")
    previous = session.scalar(select(Audit.detail_json).where(
        Audit.event_type == "RAIJIN_STARTED").order_by(Audit.id.desc()).limit(1))
    previous_boot = _json(previous).get("host_boot_id")
    if boot and previous_boot:
        info["host_rebooted"] = boot != previous_boot
    actor = None
    if isinstance(token, str) and re.fullmatch(r"[a-f0-9]{32}", token) and not session.scalar(
            select(Audit.id).where(Audit.correlation_id == token, Audit.event_type == "RAIJIN_STARTED").limit(1)):
        if kind == "MANUAL":
            actor = request["actor"]
            info.update(cause=kind, requested_by=actor, requested_at=request["requested_at"])
        else:
            event = "UPDATE_REQUESTED" if kind == "UPDATE" else "WEB_BIND_CHANGE_REQUESTED"
            audit = session.scalar(select(Audit).where(Audit.event_type == event, Audit.result == "SUCCEEDED",
                Audit.created_at.between(now - timedelta(hours=24), now)).order_by(Audit.id.desc()).limit(1))
            if audit and audit.actor_username:
                detail = _json(audit.detail_json)
                matched = detail.get("request_id") == token
                if kind == "UPDATE":
                    matched = matched and audit.target == RAIJIN_BUILD_REVISION and (
                        detail.get("maintenance_id") == request.get("maintenance_id"))
                if matched:
                    actor = audit.actor_username
                    if kind == "UPDATE":
                        info["update_id"] = token
                    info.update(cause=kind, requested_by=detail.get("display_name") or actor,
                                requested_at=utc_timestamp(audit.created_at).isoformat())
    session.add(Audit(event_type="RAIJIN_STARTED", created_at=now, actor_username=actor,
        correlation_id=token if actor else None, target=RAIJIN_BUILD_REVISION,
        detail_json=json.dumps({**info, "host_boot_id": boot}, default=str)))
    return info


def begin(app, session_factory):
    started = datetime.now(timezone.utc)
    app.state.raijin_started = time.monotonic()
    try:
        with session_factory() as session:
            info = record_start(session, started)
            session.commit()
    except SQLAlchemyError as error:
        # Startup telemetry must not prevent the console from coming up.
        logging.getLogger(__name__).warning("Startup audit unavailable (%s)", type(error).__name__)
        info = {"started_at": started, "cause": "UNKNOWN"}
    app.state.raijin_start = info


def snapshot(app):
    info = getattr(app.state, "raijin_start", None)
    if info is None:
        return None
    return {**{k: v for k, v in info.items() if k != "update_id"},
            "seconds": max(0, int(time.monotonic() - app.state.raijin_started)),
            "observed_at": datetime.now(timezone.utc).isoformat()}


def attribute_workers(app, clocks):
    """Join only confirmed worker starts to the audited full update, never by API age."""
    from app.process_uptime import CONTAINERS, timestamp
    from app.update_runtime_progress import read_progress
    info = getattr(app.state, "raijin_start", None) or {}
    if not info.get("update_id") or info.get("cause") != "UPDATE":
        return
    path = Path(os.getenv("RAIJIN_UPDATE_RESULT_FILE", "/run/update-control/result.json"))
    progress = read_progress(path.with_name("runtime-progress.json"), info["update_id"], RAIJIN_BUILD_REVISION)
    if not progress or progress["component"] != "full":
        return
    step = next((s for s in progress["steps"] if s["id"] == "workers-startup"), None)
    if not step or step["state"] != "SUCCEEDED":
        return
    start, end = timestamp(step["started_at"]), timestamp(step["finished_at"])
    if not start or not end:
        return
    workers = {key for key, _ in CONTAINERS if key.endswith("_worker")}
    for row in clocks["items"]:
        if row["id"] not in workers or row["state"] != "running" or row["basis"] != "container":
            continue
        started = timestamp(row["started_at"])
        if started and start <= started <= end:
            row.update({key: info[key] for key in ("cause", "requested_by", "requested_at")})
