"""One global P0 slot. Never advance on a wave status or byte counter alone."""
import re

from sqlalchemy import select

from app import express_import as p, express_import_plan as sizing


def delivered(session, source, run, wave):
    from app import main as m
    item, obj, queue = m.ImportPipelineItem, m.ObjectRecord, m.TransferQueueItem
    if (not wave or wave.pipeline_run_id != run.id or wave.planner_mode != 'P0_IMPORT'
            or wave.status not in ('TRANSFERRED', 'COMPLETED', 'VERIFIED')):
        return False
    expected = list(session.scalars(select(item.object_id).where(
        item.pipeline_run_id == run.id, item.wave_id == wave.id).limit(sizing.PAGE + 1)))
    if not expected or len(expected) > sizing.PAGE:
        return False
    records = session.execute(select(obj, queue, p.members.c.identity)
        .outerjoin(queue, (queue.object_id == obj.id) & (queue.wave_id == obj.wave_id))
        .outerjoin(p.members, (p.members.c.object_id == obj.id) & (p.members.c.run_id == run.id))
        .where(obj.wave_id == wave.id).limit(sizing.PAGE + 1)
        .execution_options(populate_existing=True)).all()
    if sorted(expected) != sorted(o.id for o, _, _ in records):
        return False
    return all(
        o.source_id == source.id and o.is_current_revision and p.identity(source, o) == frozen
        and q and q.source_id == source.id and q.state == 'TRANSFERRED' and q.transferred_at
        and q.size_bytes == o.size_bytes and o.state in ('TRANSFERRED', 'VERIFIED')
        and o.transferred_at and o.transfer_progress_bytes == o.size_bytes
        and o.delivery_integrity_status == 'OCI_ACCEPTED' and o.delivery_integrity_verified_at
        and o.delivery_integrity_algorithm in ('SHA256', 'SHA256_MULTIPART')
        and re.fullmatch(m.express_priority.SHA256_BASE64, o.delivery_integrity_checksum or '')
        for o, q, frozen in records)


def scheduled_wave(session, run):
    """The global owner alone can enter the shared restore scheduler."""
    from app import main as m, wave_configurations as config
    from app.express_import_restore import guard
    from app.restore_submission import ExpressScopeHeld
    source = config.lock_source(session, run.source_id)
    session.refresh(run)
    if (source.archived_at or source.status == 'PAUSED' or not source.migration_project
            or source.migration_project.archived_at or source.migration_project.status == 'PAUSED'
            or m.continuous_transfer_drain_requested(session, source.id)):
        return None
    wave = session.scalar(select(m.Wave).join(p.active, p.active.c.wave_id == m.Wave.id)
        .where(p.active.c.slot == 1, p.active.c.run_id == run.id,
               m.Wave.status == 'RESTORE_SCHEDULED', m.Wave.restore_reapproval_required.is_(False),
               m.Wave.batch_job_id.is_(None)).execution_options(populate_existing=True))
    if not wave:
        return None
    try:
        guard(session, wave.id)
    except ExpressScopeHeld:
        return None
    return wave


def advance(session, run, settings):
    """Controller transaction. A locked settings row serializes the empty-slot race."""
    from app import main as m, wave_configurations as config
    if run.planner_version != p.PLANNER:
        return None
    source = config.lock_source(session, run.source_id)
    session.refresh(run)
    if not session.scalar(select(m.RuntimeSettings.id).where(
            m.RuntimeSettings.id == 1).with_for_update(skip_locked=True)):
        return None
    owner = session.execute(select(p.active).where(p.active.c.slot == 1)).mappings().first()
    if owner and owner.run_id != run.id:
        return None
    approval = session.execute(select(p.approvals).where(
        p.approvals.c.run_id == run.id).with_for_update()).mappings().first()
    cfg = config.configuration_for_run(session, run)
    if (not approval or not cfg or approval.configuration_id != cfg.id or cfg.revision != approval.revision
            or approval.source_id != source.id or source.archived_at or source.status == 'PAUSED'
            or source.migration_project and (source.migration_project.archived_at or source.migration_project.status == 'PAUSED')
            or run.status not in ('SCHEDULED', 'IN_PROGRESS') or not run.scheduled_restores):
        return None
    def hold(reason):
        if approval.hold_reason != reason:
            session.execute(p.approvals.update().where(p.approvals.c.run_id == run.id).values(hold_reason=reason))
        return None

    if owner:
        wave = session.get(m.Wave, owner.wave_id, populate_existing=True)
        if not delivered(session, source, run, wave):
            return hold('AWAITING_OCI_RECEIPTS')
        session.execute(p.active.delete().where(p.active.c.slot == 1, p.active.c.wave_id == wave.id))
        m.record_event(session, 'P0_WAVE_DELIVERED', 'All P0 deliveries confirmed by OCI.',
                       source_id=source.id, wave_id=wave.id)
        if not config.remaining(session, run):
            run.status, run.completed_at = 'COMPLETED', m.utcnow()
            config.seal_generation(session, run)
            return hold(None)
        return hold('AWAITING_CAPACITY')
    if (approval.revoked_at or m.continuous_transfer_drain_requested(session, source.id)
            or session.scalar(select(m.Wave.id).where(m.Wave.pipeline_run_id == run.id,
                m.Wave.status.not_in(('TRANSFERRED','COMPLETED','VERIFIED'))).limit(1))):
        return hold('P0_IMPORT_HELD')
    point = m.express_priority.published(session, claim=True)
    if not point:
        return hold('UNKNOWN_BUDGET')
    item, obj = m.ImportPipelineItem, m.ObjectRecord
    pending = session.execute(select(item, obj).join(obj, obj.id == item.object_id)
        .where(item.pipeline_run_id == run.id, item.wave_id.is_(None))
        .order_by(item.sequence).limit(sizing.PAGE).with_for_update()
        .execution_options(populate_existing=True)).all()
    identities = dict(session.execute(select(p.members.c.object_id, p.members.c.identity).where(
        p.members.c.run_id == run.id, p.members.c.object_id.in_([o.id for _,o in pending]))).all())
    if not pending or any(o.source_id != source.id or not o.is_current_revision or o.wave_id is not None
            or o.state != 'DISCOVERED' or p.identity(source,o) != identities.get(o.id)
            or m.express_priority.has_delivery_evidence(o) for _,o in pending):
        return hold('P0_SELECTION_CHANGED')
    now = m.utcnow()
    plan = sizing.plan([o for _,o in pending], settings, run, point['payload'], now,
                       scope=approval.scope, accepted=approval.risk_scope if approval.risk_at and approval.risk_actor else None)
    if not plan.seconds:
        return hold(plan.reason)
    name = m.automatic_wave_name(session, source, 'P0', run.next_sequence,
                                 wave_name=config.custom_wave_name(cfg))
    wave = m.Wave(source_id=source.id, pipeline_run_id=run.id, creation_configuration_id=cfg.id,
        name=name, max_bytes=run.target_max_bytes, restore_days=run.restore_days,
        restore_tier=run.restore_tier, transfer_release_policy=run.transfer_strategy,
        status='RESTORE_SCHEDULED', planner_mode='P0_IMPORT', planned_restore_at=now,
        planned_transfer_start_at=now, predicted_transfer_seconds=sum(plan.seconds))
    session.add(wave)
    session.flush()
    session.execute(p.active.insert().values(slot=1, run_id=run.id, wave_id=wave.id))
    for (entry, record), seconds in zip(pending, plan.seconds):
        entry.wave_id = record.wave_id = wave.id
        record.state, record.planned_transfer_seconds = m.ObjectState.WAVE_ASSIGNED, seconds
    run.next_sequence = int(name.rsplit('-',1)[1]) + 1
    run.status = 'IN_PROGRESS'
    cfg.activated_at = cfg.activated_at or now
    hold(None)
    m.record_event(session, 'P0_WAVE_MATERIALIZED', f'P0: {len(plan.seconds)} files, {plan.size} bytes.',
                   source_id=source.id, wave_id=wave.id)
    return wave
