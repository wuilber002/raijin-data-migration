"""Complete observability DTO from shared persisted evidence, never a GET scan."""

from datetime import timedelta
import shutil

from sqlalchemy import func, select

from app import console_event_statistics as events, console_read_facts as facts, console_restore_risk as risk


def live_envelope(payload):
    volume = shutil.disk_usage("/")
    return {**payload, "disk": {"free_bytes": volume.free, "used_percent": round(volume.used*100/volume.total, 2)}}


def build(view):
    from app import main
    recent = events.values(view)  # Keep last complete data before doing other work during a recovery replay.
    now = main.utcnow()
    identities = list(view.session.scalars(select(main.Source.id).where(main.Source.archived_at.is_(None))))
    view.preload_groups("source", identities)
    failed = retrying = repeated = stale = multipart = 0
    for identity in identities:
        groups = view.groups("source", identity)
        head = groups.get("latest-task", {})
        failed += head.get("latest_failed_tasks", 0)
        retrying += head.get("retrying_tasks", 0)
        repeated += head.get("repeated_failure_tasks", 0)
        stale += head.get("stale_leases", 0)
        multipart += groups.get("activity", {}).get("activity_multipart_objects", 0)
    stalled = int(view.connection.scalar(select(func.count()).select_from(facts.facts).where(
        facts.facts.c.tenant_id == view.tenant, facts.facts.c.entity_type == "transfer_stall_clocks",
        facts.facts.c.source_id.in_(identities), facts.facts.c.expires_at < now)) or 0) if identities else 0
    forecast = main.global_continuous_lane_forecast(view.session, now=now)
    risks = []
    for wave in forecast["waves"]:
        expiry = wave["expires_at"]
        if expiry is not None and expiry <= wave["projected_complete_at"]+timedelta(hours=1):
            risks.append({**{key: wave[key] for key in ("wave_id", "wave_name", "source_name", "expires_at",
                "predicted_remaining_seconds", "projected_complete_at")}, "severity": "EXPIRED" if expiry <= now else "AT_RISK"})
    missed_count, missed = risk.missed_deadlines(view, now)
    risk.sync_boundaries(view, forecast, now)
    return {"generated_at": now,
        "tasks": {"failed": int(failed), "retrying": int(retrying), "repeated_failures": int(repeated), "stale_leases": int(stale)},
        "transfers": {"active_multipart_checkpoints": int(multipart), "stalled": stalled}, "events": recent,
        "planning": {"global_lane_forecast": {"rate_mbps": round(float(forecast["rate_mbps"]), 2),
            "basis": forecast["basis"], "total_remaining_bytes": forecast["total_remaining_bytes"]},
            "restore_submission_deadline_missed": missed_count, "waves": missed},
        "restore_expiry": {"at_risk": len(risks), "waves": risks[:20]}}
