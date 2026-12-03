"""Bounded metadata identities for the operational activity panel."""

from sqlalchemy import select

from app import console_read_facts as facts


def _running_ids(view, kind, project_id):
    from app import main
    # This entity range contains only RUNNING identities, not growing task or
    # discovery history. Its primary-key suffix supplies the requested order.
    query = select(facts.facts.c.entity_id).select_from(facts.facts.join(
        main.Source, main.Source.id == facts.facts.c.source_id)).where(
            facts.facts.c.tenant_id == view.tenant, facts.facts.c.entity_type == kind,
            main.Source.archived_at.is_(None))
    if project_id is not None:
        query = query.where(main.Source.migration_project_id == project_id)
    return list(view.connection.execute(query.order_by(facts.facts.c.entity_id.desc()).limit(20)).scalars())


def active_inputs(view, project_id):
    from app import main
    discoveries = list(view.session.execute(select(main.DiscoveryJob, main.Source).join(main.Source)
        .where(main.DiscoveryJob.id.in_(_running_ids(view, "running_discovery_jobs", project_id)))
        .order_by(main.DiscoveryJob.id.desc())))
    tasks = list(view.session.execute(select(main.Task, main.Wave, main.Source)
        .join(main.Wave, main.Wave.id == main.Task.wave_id).join(main.Source, main.Source.id == main.Wave.source_id)
        .where(main.Task.id.in_(_running_ids(view, "running_tasks", project_id))).order_by(main.Task.id.desc())))
    return discoveries, tasks


def latest_event_ids(view, wave_ids, source_ids):
    result = []
    for scope, identities, kind in (("wave", wave_ids, "events"), ("source", source_ids, "source_events")):
        for identity in identities:
            result.extend(facts.recent(view.connection, view.tenant, kind, scope, identity))
    return result
