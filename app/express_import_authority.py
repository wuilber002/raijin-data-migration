"""Durable copy deadlines are distinct from approval of a paid restore."""
from datetime import timedelta

from sqlalchemy import select

from app import express_import as p

COPY_STATES = ('TRANSFER_DRAINING', 'RESTORED', 'TRANSFERRING', 'RESTORE_DRAINING')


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


def bind(session, wave, obj, now):
    """Freeze on first availability. A refresh or a retry cannot extend a grant."""
    from app import main as m
    available = m.utc_timestamp(obj.restored_at) if obj.restored_at else None
    if not available or available > now:
        return False
    temporary = obj.storage_class in ('GLACIER', 'DEEP_ARCHIVE')
    if temporary != bool(obj.restore_expires_at):
        return False
    until = m.utc_timestamp(obj.restore_expires_at) if temporary else available + timedelta(hours=1)
    if until <= now:
        return False
    member = p.members.c
    session.execute(p.members.update().where(member.run_id == wave.pipeline_run_id,
        member.object_id == obj.id, member.available_at.is_(None), member.expires_at.is_(None),
        member.identity == p.identity(wave.source, obj)).values(available_at=available, expires_at=until))
    return authority(session, wave, obj, now) is not None


def authority(session, wave, obj, now, *, lock=False):
    """Validate the exact version, route and current global owner on every use."""
    from app import main as m
    a, b, slot = p.approvals.c, p.members.c, p.active.c
    run, config, item = m.DynamicPipelineRun, m.WaveCreationConfiguration, m.ImportPipelineItem
    if (wave.planner_mode != 'P0_IMPORT' or wave.restore_reapproval_required
            or wave.status in ('PAUSED', 'SUPERSEDED', 'FAILED', 'RESTORE_REAPPROVAL_REQUIRED')
            or obj.wave_id != wave.id or obj.source_id != wave.source_id or not obj.is_current_revision
            or not obj.restored_at or obj.state not in ('RESTORED','TRANSFERRING')
            or m.express_priority.has_delivery_evidence(obj)):
        return None
    statement = select(b.expires_at).select_from(p.members).join(p.approvals, a.run_id == b.run_id).join(
        p.active, slot.run_id == a.run_id).join(run, run.id == a.run_id).join(
        config, config.id == a.configuration_id).join(item, item.pipeline_run_id == run.id).where(
            slot.slot == 1, slot.wave_id == wave.id, run.id == wave.pipeline_run_id,
            run.planner_version == p.PLANNER, run.source_id == wave.source_id, m.express_priority.active_run(run),
            config.pipeline_run_id == run.id, config.id == wave.creation_configuration_id,
            config.revision == a.revision, a.revoked_at.is_(None), a.source_id == wave.source_id,
            item.wave_id == wave.id, item.object_id == obj.id, b.object_id == obj.id,
            b.identity == p.identity(wave.source,obj), b.available_at == obj.restored_at,
            b.available_at <= now, b.expires_at > now)
    if lock:
        statement = statement.with_for_update(of=p.approvals, read=True, skip_locked=True)
    bound = session.scalar(statement)
    if not bound:
        return None
    end = m.utc_timestamp(bound)
    if obj.storage_class in ('GLACIER', 'DEEP_ARCHIVE'):
        return end if obj.restore_expires_at and end == m.utc_timestamp(obj.restore_expires_at) else None
    if not obj.restore_expires_at and end == m.utc_timestamp(obj.restored_at) + timedelta(hours=1):
        return end
    return None
