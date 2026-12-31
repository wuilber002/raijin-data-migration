"""Durable copy deadlines are distinct from approval of a paid restore."""
from datetime import datetime, timedelta, timezone

from sqlalchemy import select

from app import express_import as p

# Only an explicitly migrated, non-expiring singleton has this boundary.
HANDOVER_END = datetime(9999, 1, 1, tzinfo=timezone.utc)

# A sibling may still be restoring. Only the individually verified member is eligible.
COPY_STATES = ('TRANSFER_DRAINING', 'RESTORED', 'TRANSFERRING', 'RESTORE_DRAINING',
               'RESTORE_REQUESTED', 'RESTORE_REQUEST_ACCEPTED', 'RESTORING')


def scheduled(queue, now):
    """A cheap dispatcher filter, not permission to lease or issue a write."""
    slot, a, b = p.active.c, p.approvals.c, p.members.c
    return queue.wave_id.in_(select(slot.wave_id).join(p.approvals, a.run_id == slot.run_id)
        .where(slot.slot == 1, a.revoked_at.is_(None))) & select(b.object_id).join(
            p.active, slot.run_id == b.run_id).where(slot.wave_id == queue.wave_id,
                b.object_id == queue.object_id, b.available_at <= now, b.expires_at > now).exists()


def candidate(session, source_ids, now, *, claim, holds):
    """Only the active import can borrow a single slot; never promote its source."""
    from app import main as m, express_priority as priority, express_decisions
    from app.express_window_reservation import reservation
    q, w, o, s, project = m.TransferQueueItem, m.Wave, m.ObjectRecord, m.Source, m.MigrationProject
    slot = p.active.c
    current = session.scalar(select(slot.wave_id).where(slot.slot == 1))
    if not current:
        return None
    query = (select(q, w, o, s).select_from(q).join(w, w.id == q.wave_id)
        .join(o, o.id == q.object_id).join(s, s.id == w.source_id)
        .join(project, project.id == s.migration_project_id)
        .where(q.wave_id == current, q.source_id.in_(source_ids), q.source_id == s.id,
               q.project_id == project.id, w.status.in_(COPY_STATES), w.planner_mode == 'P0_IMPORT',
               q.state.in_(('READY', 'RETRY_WAIT', 'MULTIPART_RESUME')),
               priority.release_time(q) <= now, scheduled(q, now), o.state == 'RESTORED',
               q.restore_expires_at.is_not_distinct_from(o.restore_expires_at),
               q.size_bytes == o.size_bytes, q.size_bytes > 0, priority.no_delivery_evidence(o, q),
               priority.multipart_ready(o), priority.active_owner(s, project),
               s.continuous_transfer_drain_requested.is_(False),
               project.continuous_transfer_drain_requested.is_(False),
               m.source_region_aligned_condition(), ~select(reservation.c.id).exists())
        .order_by(q.restore_expires_at.asc().nulls_last(), q.available_at, q.id).limit(1))
    if claim:
        query = query.with_for_update(of=(q, w, o, s, project), skip_locked=True)
    row = session.execute(query.execution_options(populate_existing=True)).first()
    if not row:
        return None
    item, wave, obj, source = row

    def hold(reason):
        decision = (wave.id, item.id, reason, m.utcnow())
        if claim:
            express_decisions.record(session, *decision)
        elif holds is not None:
            holds.append(decision)

    deadline = authority(session, wave, obj, now, lock=claim)
    if not deadline:
        return hold('SCOPE_CHANGED')
    if m.aws_auth_blocker.is_blocked(session, source):
        return hold('AUTH_BLOCKED')
    settings = priority.live_risk_settings(session)
    if not settings or settings.continuous_transfer_drain_requested:
        return hold('DRAINING' if settings else 'NO_SETTINGS')
    if not claim and priority.risk_pending(session, settings, now):
        return hold('RESTORE_RISK')
    point = priority.published(session, claim=claim)
    if not point:
        return hold('UNAVAILABLE')
    size = priority._part_charge(obj, settings)
    if not size:
        return hold('UNKNOWN_SIZE')
    reason = priority.shared_capacity(session, point, item, now, claim=claim, part_bytes=size,
        checked_buffer=settings.continuous_transfer_min_buffer_seconds, import_deadline=deadline)
    if reason != 'WOULD_FIT':
        return hold(reason)
    if authority(session, wave, obj, m.utcnow()) != deadline:
        return hold('SCOPE_CHANGED')
    if claim:
        item.decision_reason = f"Express P0: protected restore capacity, snapshot {point['version']}"
    return item


def dispatch(session, item_id, token, run_id, now, *, lock=False):
    """The lease, wave, frozen member and copy deadline must agree at issuance."""
    from app import main as m
    q, w, o, s = m.TransferQueueItem, m.Wave, m.ObjectRecord, m.Source
    row = session.execute(select(w, o).select_from(q).join(w, w.id == q.wave_id)
        .join(o, o.id == q.object_id).join(s, s.id == w.source_id)
        .where(q.id == item_id, q.state == 'LEASED', q.lease_token == token,
               q.lease_expires_at > now, q.size_bytes == o.size_bytes,
               q.source_id == w.source_id, q.project_id == s.migration_project_id,
               q.restore_expires_at.is_not_distinct_from(o.restore_expires_at),
               q.transferred_at.is_(None), w.pipeline_run_id == run_id,
               w.status.in_(COPY_STATES), w.planner_mode == 'P0_IMPORT')
        .execution_options(populate_existing=True)).first()
    if not row or not token or not run_id:
        return None
    return authority(session, *row, now, lock=lock)


def _deadline(obj, now):
    from app import main as m
    available = m.utc_timestamp(obj.restored_at) if obj.restored_at else None
    if not available or available > now:
        return None
    temporary = obj.storage_class in ('GLACIER', 'DEEP_ARCHIVE')
    if temporary != bool(obj.restore_expires_at):
        return None
    until = m.utc_timestamp(obj.restore_expires_at) if temporary else available + timedelta(hours=1)
    return until if until > now else None


def _members(wave):
    """Shared grant boundary for admission pages and single-object issuance."""
    from app import main as m
    a, b, slot = p.approvals.c, p.members.c, p.active.c
    run, config, item = m.DynamicPipelineRun, m.WaveCreationConfiguration, m.ImportPipelineItem
    return select(p.members).select_from(p.members).join(p.approvals, a.run_id == b.run_id).join(
        p.active, slot.run_id == a.run_id).join(run, run.id == a.run_id).join(
        config, config.id == a.configuration_id).join(item, item.pipeline_run_id == run.id).where(
            slot.slot == 1, slot.wave_id == wave.id, run.id == wave.pipeline_run_id,
            run.planner_version == p.PLANNER, run.source_id == wave.source_id, m.express_priority.active_run(run),
            config.pipeline_run_id == run.id, config.id == wave.creation_configuration_id,
            config.revision == a.revision, a.revoked_at.is_(None), a.source_id == wave.source_id,
            item.wave_id == wave.id, item.object_id == b.object_id)


def _active(session, wave):
    from app.express_preparation import destination_route_conflict
    return (wave.planner_mode == 'P0_IMPORT' and not wave.restore_reapproval_required
            and wave.status not in ('PAUSED', 'SUPERSEDED', 'FAILED', 'RESTORE_REAPPROVAL_REQUIRED')
            and not destination_route_conflict(session, wave.source))


def _eligible(wave, obj):
    from app import main as m
    return (obj.wave_id == wave.id and obj.source_id == wave.source_id and obj.is_current_revision
            and obj.restored_at and obj.state in ('RESTORED', 'TRANSFERRING')
            and not m.express_priority.has_delivery_evidence(obj))


def bind_page(session, wave, objects, now):
    """Freeze once per restored member; never renew a grant on replay."""
    from app import main as m
    from sqlalchemy import bindparam
    if not _active(session, wave):
        return set()
    targets = {}
    for obj in objects:
        if _eligible(wave, obj) and (end := _deadline(obj, now)):
            targets[obj.id] = (p.identity(wave.source, obj), m.utc_timestamp(obj.restored_at), end)
    if not targets:
        return set()
    b = p.members.c
    query = _members(wave).where(b.object_id.in_(targets))
    pending = []
    for row in session.execute(query):
        identity, available, end = targets[row.object_id]
        if row.identity == identity and row.available_at is None and row.expires_at is None:
            pending.append(dict(oid=row.object_id, fingerprint=identity, start_at=available, until=end))
    if pending:
        session.execute(p.members.update().where(b.run_id == wave.pipeline_run_id,
            b.object_id == bindparam('oid'), b.identity == bindparam('fingerprint'),
            b.available_at.is_(None), b.expires_at.is_(None)).values(
                available_at=bindparam('start_at'), expires_at=bindparam('until')), pending)
    # Read the winning grant after competing updates. Issuance still checks
    # live route, owner, revocation, lease and identity for each object.
    return {row.object_id for row in session.execute(query)
            if row.available_at and row.expires_at and
            (row.identity, m.utc_timestamp(row.available_at), m.utc_timestamp(row.expires_at))
            == targets[row.object_id]}


def bind(session, wave, obj, now):
    return obj.id in bind_page(session, wave, [obj], now)


def authority(session, wave, obj, now, *, lock=False):
    """Validate the exact version, route and current global owner on every use."""
    from app import main as m
    if not _eligible(wave, obj) or not _active(session, wave):
        return None
    b = p.members.c
    statement = _members(wave).with_only_columns(b.expires_at, p.approvals.c.scope, b.identity).where(b.object_id == obj.id,
            b.identity == p.identity(wave.source,obj), b.available_at == obj.restored_at,
            b.available_at <= now, b.expires_at > now)
    if lock:
        statement = statement.with_for_update(of=p.approvals, read=True, skip_locked=True)
    bound = session.execute(statement).first()
    if not bound:
        return None
    end = m.utc_timestamp(bound.expires_at)
    if (end == HANDOVER_END and bound.scope == 'legacy:' + bound.identity[:57]
            and obj.storage_class == 'STANDARD' and not obj.archive_status
            and not obj.restore_expires_at and not obj.restore_requested_at and not obj.restore_attempt_id):
        return end
    if obj.storage_class in ('GLACIER', 'DEEP_ARCHIVE'):
        return end if obj.restore_expires_at and end == m.utc_timestamp(obj.restore_expires_at) else None
    if not obj.restore_expires_at and end == m.utc_timestamp(obj.restored_at) + timedelta(hours=1):
        return end
    return None
