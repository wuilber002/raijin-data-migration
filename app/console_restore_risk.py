"""Read-model inputs for the existing physical-lane restore-expiry forecast.

This is observational arithmetic, not a restore/admission policy. Raw expiry
and progress follow the legacy forecast's predicates, including its distinction
between TRANSFERRED/VERIFIED and other states. No cloud calls happen here.
"""

from datetime import datetime, timedelta, timezone
import json

from sqlalchemy import and_, select

from app.console_read_facts import timestamp
from app.throughput import planning_mbps

VERSION = 1
WAVE_LIMIT = 512
RISK_CLOCK = "restore_risk_clocks"
DEADLINE_CLOCK = "restore_deadline_clocks"


def encode(row):
    result = {"forecast_version": VERSION}
    expiry = timestamp(row.get("restore_expires_at"))
    if (row.get("wave_id") is not None and expiry is not None and row.get("state") is not None
            and row.get("state") not in {"TRANSFERRED", "VERIFIED"}):
        result.update(forecast_expires_at=expiry.isoformat(), forecast_bytes=int(row.get("size_bytes") or 0),
            forecast_progress_bytes=int(row.get("transfer_progress_bytes") or 0))
    return result


def contributions(payload):
    if not payload or payload.get("forecast_version") != VERSION or not payload.get("forecast_expires_at") or payload.get("w") is None:
        return {}
    return {("wave", payload["w"], "restore-risk"): {"objects": 1, "bytes": payload["forecast_bytes"],
        "checkpoint_bytes": payload["forecast_progress_bytes"]}}


def fact(payload):
    if not contributions(payload):
        return None
    return {"s": payload.get("s"), "w": payload["w"], "t": payload.get("t"),
            "fact_expires_at": payload["forecast_expires_at"], "expiry_accounted": True}


def calculate(rows, *, now, limit_mbps, live_mbps):
    """Rows contain wave ID/name, source name, minimum expiry, size/checkpoint."""
    now = timestamp(now)
    rate = planning_mbps(limit_mbps, live_mbps)
    basis = ("ACTIVE_AGGREGATE_SNAPSHOT" if live_mbps > 0 else
             "CONFIGURED_LINK_LIMIT" if limit_mbps > 0 else "UNCAPPED_COLD_START_ESTIMATE")
    ordered = sorted(rows, key=lambda row: (row[3] is None,
        timestamp(row[3]) if row[3] else datetime.max.replace(tzinfo=timezone.utc), row[0]))
    cumulative, waves = 0, []
    for identity, name, source_name, expiry, total, checkpoint in ordered:
        remaining = max(0, int(total or 0)-int(checkpoint or 0))
        if not remaining:
            continue
        cumulative += remaining
        seconds = max(0, int(cumulative*8/max(1.0, rate*1_000_000)))
        waves.append({"wave_id": identity, "wave_name": name, "source_name": source_name,
            "expires_at": timestamp(expiry), "remaining_bytes": remaining,
            "predicted_remaining_seconds": seconds, "projected_complete_at": now+timedelta(seconds=seconds)})
    return {"rate_mbps": rate, "basis": basis, "waves": waves, "total_remaining_bytes": cumulative}


def next_boundary(wave, now):
    expiry, now = timestamp(wave.get("expires_at")), timestamp(now)
    if expiry is None:
        return None
    handoff = expiry-timedelta(seconds=wave["predicted_remaining_seconds"], hours=1)
    return min((stamp for stamp in (handoff, expiry) if stamp > now), default=None)


def forecast(view, now):
    from app import main, console_read_models as models, console_read_facts as facts
    settings = view.session.get(main.RuntimeSettings, 1)
    if settings is None:
        raise models.ProjectionUnavailable("Configuração da lane ainda não persistida.")
    sources = list(view.session.scalars(select(main.Source.id).where(main.Source.archived_at.is_(None))))
    view.preload_groups("source", sources)
    live = sum(view.groups("source", identity).get("activity", {}).get("activity_live_mbps_120", 0) for identity in sources)
    # One correlated indexed seek per candidate, in one database round trip;
    # never GROUP BY millions of facts or issue a separate request per wave.
    expires = select(facts.facts.c.expires_at).where(facts.facts.c.tenant_id == view.tenant,
        facts.facts.c.entity_type == "restore_risk_objects", facts.facts.c.wave_id == main.Wave.id,
        facts.facts.c.expires_at.is_not(None)).order_by(facts.facts.c.expires_at).limit(1).correlate(main.Wave).scalar_subquery()
    candidates = list(view.connection.execute(select(main.Wave.id, main.Wave.name, main.Source.name, models.cells.c.metrics_json, expires)
        .select_from(models.cells.join(main.Wave, and_(models.cells.c.scope_id == main.Wave.id,
            models.cells.c.scope_type == "wave")).join(main.Source, main.Source.id == main.Wave.source_id))
        .where(models.cells.c.tenant_id == view.tenant, models.RESTORE_CELL_FILTER,
            models.cells.c.dimension == "restore-risk",
            main.Source.archived_at.is_(None)).order_by(main.Wave.id).limit(WAVE_LIMIT+1)))
    if len(candidates) > WAVE_LIMIT:
        raise models.ProjectionUnavailable("Muitas waves de risco simultâneas; preserve o último forecast completo.")
    rows = []
    for identity, name, source_name, raw, expiry in candidates:
        values = json.loads(raw)
        if expiry is None:
            raise models.ProjectionUnavailable("Expiração da wave ainda sem evidência derivada completa.")
        rows.append((identity, name, source_name, expiry, values.get("bytes", 0), values.get("checkpoint_bytes", 0)))
    return calculate(rows, now=now, limit_mbps=settings.max_throughput_mbps, live_mbps=live)


def deadline_clock(payload, identity, now):
    if not payload or payload.get("t") != "RESTORE_SCHEDULED" or not payload.get("restore_submission_deadline"):
        return None
    due = timestamp(payload["restore_submission_deadline"])+timedelta(microseconds=1)
    return {"s": payload.get("s"), "w": identity, "t": payload["t"],
            "fact_expires_at": due.isoformat(), "expiry_accounted": due <= timestamp(now)}


def missed_deadlines(view, now):
    from app import main, console_read_models as models, console_read_facts as facts
    candidates = list(view.session.execute(select(main.Wave, main.Source.name).select_from(facts.facts)
        .join(main.Wave, main.Wave.id == facts.facts.c.entity_id).join(main.Source, main.Source.id == main.Wave.source_id)
        .where(facts.facts.c.tenant_id == view.tenant, facts.facts.c.entity_type == DEADLINE_CLOCK,
            facts.facts.c.expires_at <= now, main.Source.archived_at.is_(None), main.Wave.status == "RESTORE_SCHEDULED",
            main.Wave.restore_submission_deadline_at < now)
        .order_by(facts.facts.c.expires_at, main.Wave.id).limit(WAVE_LIMIT+1)))
    if len(candidates) > WAVE_LIMIT:
        raise models.ProjectionUnavailable("Muitas waves com deadline pendente; preserve o último painel completo.")
    view.preload_groups("wave", (wave.id for wave, _name in candidates))
    missed = []
    for wave, name in candidates:
        groups = view.groups("wave", wave.id)
        if any(groups.get("meta:tasks:"+state+":SUBMIT_BATCH_RESTORE", {}).get("objects", 0) for state in ("READY", "RUNNING")):
            continue
        missed.append({"wave_id": wave.id, "wave_name": wave.name, "source_name": name,
            "deadline_at": wave.restore_submission_deadline_at,
            "delay_seconds": max(0, int((timestamp(now)-timestamp(wave.restore_submission_deadline_at)).total_seconds()))})
    return len(missed), missed[:20]


def sync_boundaries(view, data, now):
    """Builder-only one-shot wakeups; no polling clock on every object."""
    from app import main, console_read_facts as facts
    owners = dict(view.session.execute(select(main.Wave.id, main.Wave.source_id).where(
        main.Wave.id.in_([wave["wave_id"] for wave in data["waves"]]))).all()) if data["waves"] else {}
    changes = {}
    for wave in data["waves"]:
        identity = wave["wave_id"]
        key = (RISK_CLOCK, identity)
        due = next_boundary(wave, now)
        if due and (key not in changes or due < timestamp(changes[key]["fact_expires_at"])):
            changes[key] = {"s": owners[identity], "w": identity,
                            "fact_expires_at": due.isoformat(), "expiry_accounted": False}
    for identity in view.connection.scalars(select(facts.facts.c.entity_id).where(
            facts.facts.c.tenant_id == view.tenant, facts.facts.c.entity_type == RISK_CLOCK)):
        if (RISK_CLOCK, identity) not in changes:
            changes[(RISK_CLOCK, identity)] = None
    facts.sync(view.connection, view.tenant, changes)
