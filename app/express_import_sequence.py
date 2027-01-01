"""One global P0 slot. Never advance on a wave status or byte counter alone."""
import json
import re

from sqlalchemy import column, func, select, tuple_, update, values

from app import express_import as p, express_import_plan as sizing


def delivered(session, source, run, wave):
    from app import main as m
    item, obj, queue = m.ImportPipelineItem, m.ObjectRecord, m.TransferQueueItem
    if (not wave or wave.pipeline_run_id != run.id or wave.planner_mode != 'P0_IMPORT'
            or wave.status not in ('TRANSFERRED', 'COMPLETED', 'VERIFIED')):
        return False
    expected = list(session.scalars(select(item.object_id).where(
        item.pipeline_run_id == run.id, item.wave_id == wave.id)
        .order_by(item.object_id).limit(p.MAX_FILES + 1)))
    if not expected or len(expected) > p.MAX_FILES:
        return False
    query = (select(obj, queue, p.members.c.identity)
        .outerjoin(queue, (queue.object_id == obj.id) & (queue.wave_id == obj.wave_id))
        .outerjoin(p.members, (p.members.c.object_id == obj.id) & (p.members.c.run_id == run.id))
        .where(obj.wave_id == wave.id).order_by(obj.id).limit(p.MAX_FILES + 1)
        .execution_options(populate_existing=True, yield_per=sizing.RECEIPT_PAGE))
    seen = []
    for o, q, frozen in session.execute(query):
        if not valid_receipt(source, o, q, frozen):
            return False
        seen.append(o.id)
    return seen == expected


def valid_receipt(source, o, q, frozen):
    from app import main as m
    return (
        o.source_id == source.id and o.is_current_revision and p.identity(source, o) == frozen
        and q and q.source_id == source.id and q.state == 'TRANSFERRED' and q.transferred_at
        and q.size_bytes == o.size_bytes and o.state in ('TRANSFERRED', 'VERIFIED')
        and o.transferred_at and o.transfer_progress_bytes == o.size_bytes
        and o.delivery_integrity_status == 'OCI_ACCEPTED' and o.delivery_integrity_verified_at
        and o.delivery_integrity_algorithm in ('SHA256', 'SHA256_MULTIPART')
        and re.fullmatch(m.express_priority.SHA256_BASE64, o.delivery_integrity_checksum or ''))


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


def reserve_page(session, source, run, selection, remaining):
    """Reserve at most one planning page under the source fence."""
    from app import main as m
    from app.express_preparation import source_etag
    item, obj = m.ImportPipelineItem, m.ObjectRecord
    tail = session.execute(select(item.sequence, obj.object_key, obj.id)
        .join(obj, obj.id == item.object_id).where(item.pipeline_run_id == run.id)
        .order_by(item.sequence.desc()).limit(1)).first()
    last = tail.sequence if tail else 0
    candidates = (select(obj, m.express_priority.empty_multipart_checkpoint(obj),
                                  m.express_priority.no_delivery_evidence(obj))
        .where(*m.discovered_object_filters(source.id, selection, run.selection_storage_class),
               obj.wave_id.is_(None)).order_by(obj.object_key, obj.id)
        .limit(min(remaining, p.RESERVE_PAGE)).with_for_update(of=obj).execution_options(populate_existing=True))
    # Seek past durable reservations using the source/key/id index. A hold
    # before the cursor may have expired: wrap before declaring exhaustion.
    rows = []
    if tail:
        rows = session.execute(candidates.where(
            tuple_(obj.object_key, obj.id) > (tail.object_key, tail.id))).all()
    if not rows:
        rows = session.execute(candidates).all()
    if not rows:
        return 'EMPTY'
    prefixes = tuple(m.source_prefix_values(source))
    for record, empty, clean in rows:
        if (not source_etag(record.etag) or type(record.size_bytes) is not int or record.size_bytes < 0 or not empty or not clean
                or record.multipart_upload_marker or record.multipart_upload_id
                or not record.object_key.startswith(prefixes) or record.object_key.startswith('/')
                or m.object_destination_key(record) != m.resolve_destination_object_key(source, record.object_key)):
            return 'P0_UNSAFE_OBJECT'
    session.execute(item.__table__.insert(), [
        dict(pipeline_run_id=run.id, object_id=row.id, sequence=i)
        for i, (row, _, _) in enumerate(rows, last + 1)])
    session.execute(p.members.insert(), [dict(run_id=run.id, object_id=row.id,
        identity=p.identity(source, row)) for row, _, _ in rows])
    if len(rows) == p.RESERVE_PAGE and remaining > len(rows):
        return 'P0_RESERVING'
    return None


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
    trace = dict(run_id=run.id, configuration_id=cfg.id, revision=cfg.revision)

    def log_plan(result, wave_id=None):
        m.record_event(session, 'P0_PLAN_DECISION', json.dumps(dict(trace, result=result),
            separators=(',', ':')), source_id=source.id, wave_id=wave_id,
            migration_project_id=source.migration_project_id)

    def hold(reason):
        if approval.hold_reason != reason:
            if reason:
                log_plan(reason, owner.wave_id if owner else None)
            session.execute(p.approvals.update().where(p.approvals.c.run_id == run.id).values(hold_reason=reason))
        return None

    if owner:
        wave = session.get(m.Wave, owner.wave_id, populate_existing=True)
        if not delivered(session, source, run, wave):
            from app.express_import_authority import reconcile
            if not approval.revoked_at:
                reconcile(session, wave, m.utcnow())
            return hold('AWAITING_OCI_RECEIPTS')
        session.execute(p.active.delete().where(p.active.c.slot == 1, p.active.c.wave_id == wave.id))
        m.record_event(session, 'P0_WAVE_DELIVERED', 'All P0 deliveries confirmed by OCI.',
                       source_id=source.id, wave_id=wave.id)
        if cfg.mode != 'dynamic' and not config.remaining(session, run):
            run.status, run.completed_at = 'COMPLETED', m.utcnow()
            config.seal_generation(session, run)
            return hold(None)
        return hold('AWAITING_CAPACITY')
    if approval.revoked_at:
        return hold('P0_REVOKED')
    if m.continuous_transfer_drain_requested(session, source.id):
        return hold('P0_DRAINING')
    if session.scalar(select(m.Wave.id).where(m.Wave.pipeline_run_id == run.id,
            m.Wave.status.not_in(('TRANSFERRED','COMPLETED','VERIFIED'))).limit(1)):
        return hold('P0_WAVE_PENDING')
    if cfg.mode == 'dynamic':
        from app import express_discovery
        discovery = express_discovery.planning_cycle(session, run, source, trace)
        if discovery in ('P0_DISCOVERY_LEGACY', 'P0_DISCOVERY_MISMATCH'):
            return hold(discovery)
        from app.express_preparation import destination_route_conflict
        if (source.status in ('DISCOVERING', 'DISCOVERY_QUEUED')
                or p.dynamic_scope(source, run) != approval.scope
                or destination_route_conflict(session, source)):
            return hold('P0_SELECTION_CHANGED')
        try:
            selection = m.pipeline_prefixes.selection(session, run)
        except ValueError:
            return hold('P0_SELECTION_CHANGED')
        item = m.ImportPipelineItem
        count, volume = session.execute(select(func.count(), func.sum(m.ObjectRecord.size_bytes))
            .select_from(item).join(m.ObjectRecord, m.ObjectRecord.id == item.object_id)
            .where(item.pipeline_run_id == run.id, item.wave_id.is_(None))).one()
        room = min(p.MAX_FILES, run.max_objects) - count
        from app import express_revisions
        revision = express_revisions.pending(session, run.id)
        if revision:
            if not count:
                if discovery:
                    return hold(discovery if discovery != 'P0_DISCOVERY_PENDING' else 'P0_REVISION_PENDING')
                express_revisions.apply(session, source, run, cfg, approval, revision)
                return None
            room = 0  # Drain already frozen reservations, never refill from the old selection.
        if room > 0 and (volume or 0) < min(p.TB, run.target_max_bytes):
            if isinstance(selection, m.pipeline_prefixes.Extensions):
                selection = selection.first_group(session, run, pending=bool(count))
            reason = reserve_page(session, source, run, selection, room)
            if reason == 'EMPTY' and not count:
                if discovery:
                    return hold(discovery)
                run.status, run.completed_at = 'COMPLETED', m.utcnow()
                config.seal_generation(session, run)
                return hold(None)
            if reason and reason != 'EMPTY':
                return hold(reason)
    item, obj = m.ImportPipelineItem, m.ObjectRecord
    # Avoid fetching metadata, tags and multipart payloads for 10,000 rows.
    candidates = (select(item.id.label('entry_id'), obj.id, obj.source_id, obj.object_key,
        obj.destination_object_key, obj.version_id, obj.etag, obj.size_bytes, obj.storage_class,
        obj.is_current_revision, obj.wave_id, obj.state, p.members.c.identity,
        m.express_priority.no_delivery_evidence(obj).label('clean'))
        .select_from(item).join(obj, obj.id == item.object_id)
        .outerjoin(p.members, (p.members.c.run_id == run.id) & (p.members.c.object_id == obj.id))
        .where(item.pipeline_run_id == run.id, item.wave_id.is_(None))
        .order_by(item.sequence).limit(min(run.max_objects, p.MAX_FILES)).with_for_update(of=[item, obj])
        .execution_options(populate_existing=True, yield_per=sizing.PLAN_PAGE))
    pending = []
    sizes = []
    for record in session.execute(candidates):
        if (record.source_id != source.id or not record.is_current_revision or record.wave_id is not None
                or record.state != 'DISCOVERED' or p.identity(source, record) != record.identity
                or not record.clean):
            return hold('P0_SELECTION_CHANGED')
        pending.append((record.entry_id, record.id))
        sizes.append(sizing.Candidate(record.id, record.size_bytes, record.storage_class))
    if not pending:
        return hold('P0_SELECTION_CHANGED')
    profiles = sizing.recent_profiles(session, source.id, settings)
    point = m.express_priority.published(session, claim=True)
    if not point:
        return hold('UNKNOWN_BUDGET')
    now = m.utcnow()
    trace['snapshot_version'] = point.get('version')
    from app.express_import_authority import persistent_standard
    plan = sizing.plan(sizes, settings, run, point['payload'], now, trace=trace,
                       persistent=persistent_standard(session, source, run.id),
                       scope=approval.scope, profiles=profiles,
                       accepted=approval.risk_scope if approval.risk_at and approval.risk_actor else None)
    if not plan.seconds:
        return hold(plan.reason)
    run.historical_samples = sum(profile['samples'] for profile in profiles.values())
    name = m.automatic_wave_name(session, source, 'P0', run.next_sequence,
                                 wave_name=config.custom_wave_name(cfg))
    wave = m.Wave(source_id=source.id, pipeline_run_id=run.id, creation_configuration_id=cfg.id,
        name=name, max_bytes=min(run.target_max_bytes, p.TB), restore_days=run.restore_days,
        restore_tier=run.restore_tier, transfer_release_policy=run.transfer_strategy,
        status='RESTORE_SCHEDULED', planner_mode='P0_IMPORT', planned_restore_at=now,
        planned_transfer_start_at=now, predicted_transfer_seconds=sum(plan.seconds))
    session.add(wave)
    session.flush()
    session.execute(p.active.insert().values(slot=1, run_id=run.id, wave_id=wave.id))
    for start in range(0, len(plan.seconds), p.RESERVE_PAGE):
        page = pending[start:start + min(p.RESERVE_PAGE, len(plan.seconds) - start)]
        session.execute(update(item).where(item.id.in_([i for i, _ in page])).values(wave_id=wave.id))
        if session.get_bind().dialect.name == 'postgresql':
            # One UPDATE per page, preserving each object's individual estimate.
            batch = values(column('oid', obj.id.type), column('seconds', obj.planned_transfer_seconds.type),
                           name='p0_batch').data([(oid, plan.seconds[n]) for n, (_, oid) in enumerate(page, start)])
            session.execute(update(obj).where(obj.id == batch.c.oid).values(
                wave_id=wave.id, state=m.ObjectState.WAVE_ASSIGNED, planned_transfer_seconds=batch.c.seconds)
                .execution_options(synchronize_session='fetch'))
            continue
        session.execute(update(obj), [
            dict(id=oid, wave_id=wave.id, state=m.ObjectState.WAVE_ASSIGNED,
                 planned_transfer_seconds=plan.seconds[n])
            for n, (_, oid) in enumerate(page, start)])
    run.next_sequence = int(name.rsplit('-',1)[1]) + 1
    run.status = 'IN_PROGRESS'
    cfg.activated_at = cfg.activated_at or now
    hold(None)
    log_plan(plan.reason, wave.id)
    m.record_event(session, 'P0_WAVE_MATERIALIZED', f'P0: {len(plan.seconds)} files, {plan.size} bytes.',
                   source_id=source.id, wave_id=wave.id)
    return wave
