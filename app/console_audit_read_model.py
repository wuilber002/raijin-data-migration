"""Deep-audit panel inputs from counters and indexed identities, not objects."""

from sqlalchemy import select

from app import console_read_facts as facts


def tasks(view, project_id):
    from app import main
    query = select(main.Wave).join(main.Source)
    if project_id is not None:
        query = query.where(main.Source.migration_project_id == project_id)
    result = []
    for wave in view.session.scalars(query):
        ids = facts.recent(view.connection, view.tenant, "verify_tasks", "wave", wave.id)
        if ids:
            task = view.session.get(main.Task, ids[0])
            if task is not None:
                result.append(task)
    ranks = {"RUNNING": 0, "READY": 1, "PAUSED": 2}
    result.sort(key=lambda task: (ranks.get(task.state, 3),
        task.id if task.state in {"READY", "PAUSED"} else 0, -task.id))
    return result[:25]


def evidence(view, wave, task):
    from app import main
    values = view.totals("wave", wave.id, all_revisions=True)
    started = facts.edge(view.connection, view.tenant, "audit_objects", "wave", wave.id, "started_at")
    event_id = facts.latest_timed_id(view.connection, view.tenant, "audit_completion_events", "wave", wave.id,
        "observed_at", since=task.created_at)
    event = view.session.get(main.Event, event_id) if event_id is not None else None
    completed = event.created_at if event is not None else None
    if completed is None and task.state == "SUCCEEDED":
        completed = facts.edge(view.connection, view.tenant, "audit_objects", "wave", wave.id, "completed_at", last=True)
    return dict(objects_total=values["objects"], bytes_total=values["bytes"],
        objects_checked=values["audit_checked_objects"], bytes_checked=values["audit_progress_bytes"],
        failed=values["audit_failed_objects"], rate_mbps=round(values["audit_live_mbps"], 2),
        started_at=started, completed_at=completed)
