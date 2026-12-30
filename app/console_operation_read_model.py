"""Bounded metadata identities for the operational activity panel."""

from sqlalchemy import and_, case, select, union_all

from app import console_read_facts as facts


def _discovery_ids(tenant, source_id, limit):
    index = facts.facts.c
    return select(index.entity_id, index.source_id).where(
        index.tenant_id == tenant, index.entity_type == 'discovery_jobs',
        index.source_id == source_id).order_by(index.entity_id.desc()).limit(limit)


def discovery_heads(view, project_id, limit):
    """Rank one indexed head per source, returning only the visible jobs."""
    from app.main import DiscoveryJob, Source, TaskState
    latest = (_discovery_ids(view.tenant, Source.id, 1)
              .with_only_columns(facts.facts.c.entity_id).correlate(Source).scalar_subquery())
    rank = case((DiscoveryJob.state == TaskState.RUNNING, 0), (DiscoveryJob.state == TaskState.READY, 1), else_=2)
    query = select(DiscoveryJob, Source).select_from(Source).join(DiscoveryJob, and_(
        DiscoveryJob.id == latest, DiscoveryJob.source_id == Source.id))
    if project_id is not None:
        query = query.where(Source.migration_project_id == project_id)
    return list(view.session.execute(query.order_by(rank, DiscoveryJob.available_at, DiscoveryJob.id).limit(limit)))


def discovery_histories(session, tenant, source_ids):
    """Keep each source's independent 20-row budget and recheck ownership."""
    from app.main import DiscoveryJob
    if not source_ids:
        return {}
    if len(source_ids) > 6:
        raise ValueError('Discovery queue exceeds its visible source budget')
    heads = [select(_discovery_ids(tenant, source_id, 20).subquery()) for source_id in sorted(source_ids)]
    selected = union_all(*heads).subquery()
    query = select(DiscoveryJob).join(selected, and_(
        DiscoveryJob.id == selected.c.entity_id, DiscoveryJob.source_id == selected.c.source_id))
    histories = {}
    for job in session.scalars(query.order_by(DiscoveryJob.id.desc())):
        histories.setdefault(job.source_id, []).append(job)
    return histories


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
    return query.order_by(facts.facts.c.entity_id.desc()).limit(20).correlate(None)


def active_inputs(view, project_id):
    from app import main
    # The sparse index can still reference a moved wave or a finished job.
    # Recheck live ownership and state in the same statement as selection.
    scope = main.Source.migration_project_id == project_id if project_id is not None else True
    discoveries = list(view.session.execute(select(main.DiscoveryJob, main.Source).join(main.Source)
        .where(main.DiscoveryJob.id.in_(_running_ids(view, "running_discovery_jobs", project_id)),
               scope, main.Source.archived_at.is_(None), main.DiscoveryJob.state == main.TaskState.RUNNING)
        .order_by(main.DiscoveryJob.id.desc())))
    tasks = list(view.session.execute(select(main.Task, main.Wave, main.Source)
        .join(main.Wave, main.Wave.id == main.Task.wave_id).join(main.Source, main.Source.id == main.Wave.source_id)
        .where(main.Task.id.in_(_running_ids(view, "running_tasks", project_id)),
               scope, main.Source.archived_at.is_(None), main.Task.state == main.TaskState.RUNNING)
        .order_by(main.Task.id.desc())))
    return discoveries, tasks


def latest_event_ids(view, wave_ids, source_ids):
    """One indexed last-event probe per visible owner, batched by scope."""
    from app.main import Source, Wave
    index = facts.facts.c
    probes = []
    for owner, field, identities, kind in ((Wave, index.wave_id, wave_ids, "events"),
                                          (Source, index.source_id, source_ids, "source_events")):
        if not identities:
            continue
        latest = select(index.entity_id).where(
            index.tenant_id == view.tenant, index.entity_type == kind, field == owner.id
        ).order_by(index.entity_id.desc()).limit(1).correlate(owner).scalar_subquery()
        probes.append(select(latest).select_from(owner).where(owner.id.in_(identities)))
    if not probes:
        return []
    return [identity for identity in view.connection.scalars(union_all(*probes)) if identity is not None]
