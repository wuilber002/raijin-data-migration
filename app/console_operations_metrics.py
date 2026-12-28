"""Operational dashboard DTO from shared counters and sparse live identities.

This module does not contact either cloud, enumerate object history, grant
leases or mutate runtime settings. Host capacity and anonymous console presence
remain a separate, cheap live envelope, not part of inventory consolidation.
"""

from collections import defaultdict
from datetime import timedelta
import shutil

from sqlalchemy import func, select

from app import console_read_facts as facts, console_queue_index as queue
from app.throughput import capped_mbps

LIVE_WAVE_LIMIT = 512
REQUIRED_TASK_COUNTS = {'ACTIONABLE_FAILED', 'HISTORICAL_FAILED'}


def task_counts_contract(counts):
    """GROUP BY omits empty states; the two derived counters are mandatory."""
    return {state: count for state, count in counts.items()
            if count != 0 or state in REQUIRED_TASK_COUNTS}


def live_envelope(session, payload, *, global_scope=False):
    from app import main
    volume = shutil.disk_usage("/")
    cutoff = main.utcnow() - timedelta(seconds=main.CONSOLE_PRESENCE_WINDOW_SECONDS)
    query = select(func.count(main.ConsolePresence.session_id)).where(main.ConsolePresence.last_seen_at >= cutoff)
    if global_scope:
        # Independent scalar aggregate: no join and no project read for scoped requests.
        query = query.add_columns(select(func.count(main.MigrationProject.id)).scalar_subquery())
    counts = session.execute(query).one()
    return {**payload, **({"projects": int(counts[1])} if global_scope else {}),
        "console_presence": {"active_consoles": int(counts[0]),
        "window_seconds": main.CONSOLE_PRESENCE_WINDOW_SECONDS},
        "disk": {"total": volume.total, "used": volume.used, "free": volume.free}}


def build(view, project_id=None):
    from app import main
    from app.console_read_models import ProjectionUnavailable
    settings = view.session.get(main.RuntimeSettings, 1)
    if settings is None:
        raise ProjectionUnavailable("Configuração operacional ainda não persistida.")
    query = select(main.Source.id, main.Source.archived_at)
    if project_id is not None:
        query = query.where(main.Source.migration_project_id == project_id)
    sources = dict(view.session.execute(query).all())
    view.preload_groups("source", sources)
    totals, activity, task_counts = defaultdict(int), defaultdict(int), defaultdict(int)
    failed = restore_busy = audit_busy = discovery_busy = 0
    for identity, archived in sources.items():
        groups = view.groups("source", identity)
        for name, value in view.totals("source", identity, all_revisions=True).items():
            totals[name] += value
        for name, value in groups.get("activity", {}).items():
            activity[name] += value
        head = groups.get("latest-task", {})
        for name, value in head.items():
            if name.startswith("task_"):
                task_counts[name[5:]] += value
        if archived is None:
            failed += head.get("latest_failed_tasks", 0)
        restore_busy += head.get("restore_busy", 0)
        audit_busy += head.get("audit_busy", 0)
        discovery_busy += sum(values.get("objects", 0) for state, _kind, values in
            view.metadata(identity, "discovery_jobs") if state == "RUNNING")
    task_counts["ACTIONABLE_FAILED"] = int(failed)
    task_counts["HISTORICAL_FAILED"] = max(0, int(task_counts.get("FAILED", 0))-int(failed))

    leases = queue.live_leases(view)
    leased = sorted({wave for wave, _ in leases})
    if len(leased) > LIVE_WAVE_LIMIT:
        raise ProjectionUnavailable("Muitas waves com leases simultâneos; preservado o último painel completo.")
    # Only live leases select wave identities. Completed historical waves do
    # not add a growing scan to every activity refresh.
    wave_rows = list(view.session.execute(select(main.Wave.id, main.Wave.name, main.Wave.source_id, main.Source.name)
        .join(main.Source, main.Source.id == main.Wave.source_id).where(main.Wave.id.in_(leased))
        .order_by(main.Wave.id))) if leased else []
    view.preload_groups("wave", (row[0] for row in wave_rows))
    visible_waves, active_transfers, live_mbps = set(), [], 0.0
    for identity, name, source_id, source_name in wave_rows:
        groups = view.groups("wave", identity)
        for dimension, values in groups.items():
            if dimension.startswith("activity-source:") and int(dimension.split(":", 1)[1]) in sources:
                live_mbps += values.get("activity_live_mbps_120", 0)
        if source_id not in sources:
            continue
        visible_waves.add(identity)
        values = view.totals("wave", identity, all_revisions=True)
        if not values.get("objects"):
            continue  # Public legacy INNER JOIN does not emit an empty wave.
        active_transfers.append({"wave_id": identity, "wave_name": name, "source_name": source_name,
            "total_files": int(values["objects"]), "total_bytes": int(values["bytes"]),
            "transferred_files": int(values["transferred_objects"]), "transferred_bytes": int(values["transferred_bytes"]),
            "in_flight_files": int(values["in_flight_objects"]), "in_flight_bytes": int(values["in_flight_bytes"]),
            "live_mbps": round(float(values["rate_mbps"]), 2)})
    transferring = facts.live_transfer_ids(view, "transferring_objects") if visible_waves else set()
    raiju = sum(wave in visible_waves and obj in transferring for wave, obj in leases)
    window, live_window = 300, 15
    transfer_bytes, transfer_files, restored_files = (int(activity[field]) for field in (
        "activity_transfer_bytes_300", "activity_transfer_files_300", "activity_restored_files_300"))
    live_mbps += activity["activity_small_bytes_15"]*8/live_window/1_000_000
    return {
        "status": "ok", "time": main.utcnow(), "sources": len(sources),
        "objects": int(totals["objects"]), "bytes": int(totals["bytes"]), "tasks": task_counts_contract(task_counts),
        "activity": {
            "window_seconds": window, "transfer_bytes": transfer_bytes, "transfer_files": transfer_files,
            "transferred_per_minute": round(transfer_files/(window/60), 2),
            "transferred_per_hour": round(transfer_files/(window/3600), 2),
            "transfer_mbps": round(capped_mbps(transfer_bytes*8/window/1_000_000, settings.max_throughput_mbps), 2),
            "transfer_live_mbps": round(capped_mbps(live_mbps, settings.max_throughput_mbps), 2),
            "transfer_limit_mbps": int(settings.max_throughput_mbps), "test execution_logical_metrics": False,
            "transfer_live_window_seconds": live_window, "restored_files": restored_files,
            "restore_requested_total": int(totals["restore_requested_objects"]),
            "restore_available_total": int(totals["restore_available_objects"]),
            "restored_per_minute": round(restored_files/(window/60), 2),
            "restored_per_hour": round(restored_files/(window/3600), 2), "active_transfers": active_transfers,
        },
        "workers": {"raiju": {"active": raiju, "busy": raiju, "idle": 0},
            "raikou": {"busy": int(restore_busy+audit_busy+discovery_busy), "roles": {
                "restore": {"busy": int(restore_busy)}, "discovery": {"busy": int(discovery_busy)},
                "audit": {"busy": int(audit_busy)}}}},
    }
