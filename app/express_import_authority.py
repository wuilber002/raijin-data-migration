"""Durable copy deadlines are distinct from approval of a paid restore."""
import json
from datetime import datetime, timedelta, timezone

from sqlalchemy import select

from app import express_import as p

# Stable revision for multipart barriers. Never written to the DB or used as
# the lifetime of a lease, a measurement or a restore.
PERSISTENT = datetime.max.replace(tzinfo=timezone.utc)


def persistent_standard(session, source, run_id):
    """Only an explicit recurring consent for this exact active scope."""
    from app import express_discovery as discovery, main as m
    s, a = discovery.schedules.c, p.approvals.c
    cfg = m.WaveCreationConfiguration
    row = session.execute(select(s.policy, s.scope).select_from(discovery.schedules)
        .join(p.approvals, a.run_id == s.run_id)
        .join(cfg, cfg.id == a.configuration_id)
        .where(s.run_id == run_id, s.enabled, s.source_id == source.id,
               a.source_id == source.id, a.revoked_at.is_(None), a.scope == s.scope,
               cfg.pipeline_run_id == run_id, cfg.source_id == source.id,
               cfg.mode == 'dynamic', cfg.revision == a.revision)).first()
    if not row:
        return False
    run = session.get(m.DynamicPipelineRun, run_id)
    if (not run or run.source_id != source.id or run.planner_version != p.PLANNER
            or not run.scheduled_restores or run.status not in ('SCHEDULED', 'IN_PROGRESS')
            or run.completed_at or row.scope != p.dynamic_scope(source, run)):
        return False
    try:
        policy = json.loads(row.policy)
    except (ValueError, TypeError):
        return False
    return isinstance(policy, dict) and policy.get('authorize_future_restores') is True

# A sibling may still be restoring. Only the individually verified member is eligible.
COPY_STATES = ('TRANSFER_DRAINING', 'RESTORED', 'TRANSFERRING', 'RESTORE_DRAINING',
               'RESTORE_REQUESTED', 'RESTORE_REQUEST_ACCEPTED', 'RESTORING')


def scheduled(queue, now):
    """A cheap dispatcher filter, not permission to lease or issue a write."""
    slot, a, b = p.active.c, p.approvals.c, p.members.c
    return queue.wave_id.in_(select(slot.wave_id).join(p.approvals, a.run_id == slot.run_id)
        .where(slot.slot == 1, a.revoked_at.is_(None))) & select(b.object_id).join(
            p.active, slot.run_id == b.run_id).where(slot.wave_id == queue.wave_id,
                b.object_id == queue.object_id, b.available_at <= now,
                (b.expires_at > now) | (b.expires_at.is_(None) & queue.restore_expires_at.is_(None))).exists()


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
               q.size_bytes == o.size_bytes, q.size_bytes >= 0, priority.no_delivery_evidence(o, q),
               priority.multipart_ready(o), priority.active_owner(s, project),
               s.continuous_transfer_drain_requested.is_(False),
               project.continuous_transfer_drain_requested.is_(False),
               m.source_region_aligned_condition(), ~select(reservation.c.id).exists())
        # Only a scheduling hint. The executor must match every OCI receipt
        # before committing; a progress counter is not delivery evidence.
        .order_by(q.restore_expires_at.asc().nulls_last(),
                  ((q.state == 'MULTIPART_RESUME') & (o.size_bytes > 0)
                   & (o.transfer_progress_bytes == o.size_bytes)
                   & o.multipart_upload_id.is_not(None)
                   & o.multipart_upload_marker.is_not(None)).desc(),
                  q.available_at, q.id).limit(1))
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
    point = priority.published(session, claim=claim, import_claim=claim)
    if not point:
        return hold('UNAVAILABLE')
    size = priority._part_charge(obj, settings)
    if size is None or (not size and (obj.multipart_upload_id or obj.multipart_upload_marker)):
        return hold('UNKNOWN_SIZE')
    reason = priority.shared_capacity(session, point, item, now, claim=claim, part_bytes=size,
        checked_buffer=settings.continuous_transfer_min_buffer_seconds, import_deadline=deadline)
    if reason != 'WOULD_FIT':
        if claim:
            from app.express_admission_trace import note
            note(cause=reason)
        return hold(reason)
    if authority(session, wave, obj, m.utcnow()) != deadline:
        return hold('SCOPE_CHANGED')
    if claim:
        # The lane and exact capacity row are pinned, not Kei's UI control.
        # Reject cutovers, invalidations and failed refreshes during admission.
        if session.scalar(priority.publication_query(
                point['generation'], point['version'], point['computed_at'])) is None:
            priority.publication_miss(session, point, locked=False)
            return hold('UNAVAILABLE')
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


def _deadline(obj, now, persistent=False):
    from app import main as m
    available = m.utc_timestamp(obj.restored_at) if obj.restored_at else None
    if not available or available > now:
        return None
    temporary = obj.storage_class in ('GLACIER', 'DEEP_ARCHIVE')
    if temporary != bool(obj.restore_expires_at):
        return None
    if persistent and obj.storage_class == 'STANDARD':
        return PERSISTENT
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


def reconcile(session, wave, now):
    """Upgrade exact pilot bindings under the controller's source/approval fence.

    Only queued objects, never an issued lease. The dispatcher still performs
    live capacity, scope, checkpoint, deadline and risk checks before any I/O.
    """
    from app import main as m, express_priority as priority
    if (not wave or wave.status not in COPY_STATES or not _active(session, wave)
            or not persistent_standard(session, wave.source, wave.pipeline_run_id)):
        return
    b, q, o = p.members.c, m.TransferQueueItem, m.ObjectRecord
    rows = session.execute(_members(wave).with_only_columns(b.object_id, b.identity,
        b.available_at, b.expires_at, o, q)
        .join(o, o.id == b.object_id)
        .join(q, (q.object_id == o.id) & (q.wave_id == wave.id))
        .where(o.storage_class == 'STANDARD', o.restore_expires_at.is_(None),
               o.state == 'RESTORED', o.restored_at == b.available_at, b.available_at <= now,
               q.source_id == wave.source_id, q.size_bytes == o.size_bytes,
               q.restore_expires_at.is_(None), q.lease_token.is_(None),
               q.state.in_(('MULTIPART_RESUME', 'READY', 'RETRY_WAIT')),
               priority.no_delivery_evidence(o, q), priority.multipart_ready(o),
               b.expires_at.is_not(None))
        .order_by(b.object_id).limit(32).with_for_update(of=(p.members, q, o), skip_locked=True)
        .execution_options(populate_existing=True)).all()
    upgraded = []
    for oid, identity, start, end, obj, item in rows:
        if (end != start + timedelta(hours=1) or not _eligible(wave, obj)
                or identity != p.identity(wave.source, obj)):
            continue
        upgraded.append(oid)
        if (item.state == 'MULTIPART_RESUME' and item.retry_at is None
                and (item.decision_reason or '').startswith('Express multipart window closed;')):
            item.retry_at = now
    if upgraded:
        session.execute(p.members.update().where(b.run_id == wave.pipeline_run_id,
            b.object_id.in_(upgraded)).values(expires_at=None))
        m.record_event(session, 'P0_STANDARD_REVALIDATED',
                       f'Revalidated {len(upgraded)} recurring STANDARD copy authorizations.',
                       source_id=wave.source_id, wave_id=wave.id)


def bind_page(session, wave, objects, now):
    """Freeze once per restored member; never renew a grant on replay."""
    from app import main as m
    from sqlalchemy import bindparam
    if not _active(session, wave):
        return set()
    persistent = persistent_standard(session, wave.source, wave.pipeline_run_id)
    targets = {}
    for obj in objects:
        if _eligible(wave, obj) and (end := _deadline(obj, now, persistent)):
            targets[obj.id] = (p.identity(wave.source, obj), m.utc_timestamp(obj.restored_at), end)
    if not targets:
        return set()
    b = p.members.c
    query = _members(wave).where(b.object_id.in_(targets))
    pending = []
    for row in session.execute(query):
        identity, available, end = targets[row.object_id]
        if row.identity == identity and row.available_at is None and row.expires_at is None:
            pending.append(dict(oid=row.object_id, fingerprint=identity, start_at=available,
                                until=None if end == PERSISTENT else end))
    if pending:
        session.execute(p.members.update().where(b.run_id == wave.pipeline_run_id,
            b.object_id == bindparam('oid'), b.identity == bindparam('fingerprint'),
            b.available_at.is_(None), b.expires_at.is_(None)).values(
                available_at=bindparam('start_at'), expires_at=bindparam('until')), pending)
    # Read the winning grant after competing updates. Issuance still checks
    # live route, owner, revocation, lease and identity for each object.
    return {row.object_id for row in session.execute(query)
            if row.available_at and
            (row.identity, m.utc_timestamp(row.available_at),
             m.utc_timestamp(row.expires_at) if row.expires_at else PERSISTENT)
            == targets[row.object_id]}


def bind(session, wave, obj, now):
    return obj.id in bind_page(session, wave, [obj], now)


def authority(session, wave, obj, now, *, lock=False):
    """Validate the exact version, route and current global owner on every use."""
    from app import main as m
    if not _eligible(wave, obj) or not _active(session, wave):
        return None
    b = p.members.c
    statement = _members(wave).with_only_columns(b.expires_at).where(b.object_id == obj.id,
            b.identity == p.identity(wave.source,obj), b.available_at == obj.restored_at,
            b.available_at <= now, (b.expires_at > now) | b.expires_at.is_(None))
    if lock:
        statement = statement.with_for_update(of=p.approvals, read=True, skip_locked=True)
    bound = session.execute(statement).first()
    if not bound:
        return None
    if bound.expires_at is None:
        if (obj.storage_class == 'STANDARD' and not obj.restore_expires_at
                and persistent_standard(session, wave.source, wave.pipeline_run_id)):
            return PERSISTENT
        return None
    end = m.utc_timestamp(bound.expires_at)
    if obj.storage_class in ('GLACIER', 'DEEP_ARCHIVE'):
        return end if obj.restore_expires_at and end == m.utc_timestamp(obj.restore_expires_at) else None
    if not obj.restore_expires_at and end == m.utc_timestamp(obj.restored_at) + timedelta(hours=1):
        return end
    return None
