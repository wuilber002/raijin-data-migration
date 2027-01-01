"""Additional veto for new temporary restores, never an AWS authorization."""
from dataclasses import dataclass
from datetime import timedelta
from math import ceil, isfinite

from sqlalchemy import BigInteger, case, func, literal, or_, select
from sqlalchemy.exc import SQLAlchemyError

from app import restore_slack
from app.console_read_facts import timestamp

CAPACITY_HOLD_PREFIX = 'EXPRESS_RESTORE_CAPACITY_HELD:'


@dataclass(frozen=True)
class Decision:
    reason: str
    allow: bool = False
    remaining_seconds: float | None = None


def evaluate(budget, now, *, size_bytes, retention_days, queued_express_bytes,
             unobserved_bytes, continuity_due, deferred=(), express_seconds=None):
    """Test the new restore at immediate availability and every later deadline.

    Work already leased is included in occupancy or unobserved_bytes, never
    queued_express_bytes. At continuity deadline only future, unclaimed P0
    work can give way. Deferred groups are additional bytes, charged from
    their first eligible instant onward, not against an earlier expiry.
    """
    try:
        if (any(type(n) is not int or n < 0 for n in
                (size_bytes, queued_express_bytes, unobserved_bytes, retention_days))
                or not 1 <= retention_days <= 30 or type(continuity_due) is not bool):
            return Decision('UNKNOWN_DEMAND')
        now = timestamp(now)
        rate = budget['conservative_mbps']
        if type(rate) not in (int, float) or not isfinite(rate) or rate <= 0:
            return Decision('UNKNOWN_RATE')
        status = restore_slack.simulate(budget, unobserved_bytes, now)
        if status != 'WOULD_FIT':
            return Decision(status)
        if express_seconds is not None:
            # P0 can run ahead of any existing deadline. Charge the larger
            # of measured link time and the per-file forecast, not both.
            if (type(express_seconds) not in (float, int) or not isfinite(express_seconds)
                    or express_seconds < 0):
                return Decision('UNKNOWN_DEMAND')
            margin = restore_slack.remaining_file_slack(budget, unobserved_bytes, now)
            cost = max(ceil(express_seconds), ceil(size_bytes * 8 / 1_000_000 / rate))
            if margin is not None and margin <= cost:
                return Decision('INSUFFICIENT_SLACK', False, margin - cost)
        expiry = now + timedelta(days=retention_days)
        due = {}
        for window in budget['windows']:
            deadline = timestamp(window['expires_at'])
            volume = window['remaining_bytes']
            if deadline is None or type(volume) is not int or volume < 0:
                return Decision('UNKNOWN_WINDOW')
            due[deadline] = due.get(deadline, 0) + volume
        due[expiry] = due.get(expiry, 0) + size_bytes
        occupied = budget['occupancy']['additional_bytes']
        if type(occupied) is not int or occupied < 0:
            return Decision('UNKNOWN_OCCUPANCY')
        total = occupied + unobserved_bytes
        releases = sorted((timestamp(at), amount) for at, amount in deferred)
        if any(at is None or type(amount) is not int or amount < 0 for at, amount in releases):
            return Decision('UNKNOWN_DEMAND')
        next_release = 0
        minimum = residual = float('inf')
        for deadline, volume in sorted(due.items()):
            total += volume
            slack = ((deadline - now).total_seconds() - restore_slack.MARGIN
                     - ceil(total * 8 / 1_000_000 / rate))
            minimum = min(minimum, slack)
            while next_release < len(releases) and releases[next_release][0] <= deadline:
                queued_express_bytes += releases[next_release][1]
                next_release += 1
            residual = min(residual, slack - ceil(queued_express_bytes * 8 / 1_000_000 / rate))
        if minimum <= 0:
            return Decision('RESTORE_RISK', False, minimum)
        if residual <= 0:
            if continuity_due:
                return Decision('PROTECT_CONTINUITY', True, minimum)
            return Decision('EXPRESS_PRESSURE', False, residual)
        return Decision('WITHIN_CAPACITY', True, residual)
    except (KeyError, ArithmeticError, ValueError, TypeError, AttributeError):
        return Decision('UNKNOWN_BUDGET')


def demand_deadline(budget, now, retention_days):
    """Only defer restores for P0 work that may run before a protected deadline."""
    if type(retention_days) is not int or not 1 <= retention_days <= 30:
        return None
    windows = budget.get('windows')
    if not isinstance(windows, list) or len(windows) > 2 * restore_slack.MAX_GROUPS:
        return None
    try:
        deadlines = [timestamp(window['expires_at']) for window in windows]
        if any(value is None for value in deadlines):
            return None
        return max([now + timedelta(days=retention_days), *deadlines])
    except (KeyError, TypeError, ValueError, OverflowError, AttributeError, OSError):
        return None


def _scoped_future_bytes(queue):
    """Price a parked upload's local receipt prefix, never progress by itself."""
    from app.express_priority import valid_part_receipt_sql
    from app.main import MultipartCheckpointPart as part, ObjectRecord as obj
    from app.raiju_multipart import MAX_MULTIPART_PARTS

    # The scope has at most 100 files. Read at most one upload's part limit
    # plus an overflow sentinel per resume, not checkpoint JSON or inventory.
    rows = select(part.part_number, part.size_bytes, part.etag, part.checksum_sha256).where(
        part.object_id == obj.id).correlate(obj).limit(MAX_MULTIPART_PARTS + 1).subquery().c
    width = obj.multipart_part_size.cast(BigInteger)
    remaining = obj.size_bytes - (rows.part_number.cast(BigInteger) - 1) * width
    valid = ((rows.size_bytes == case((remaining < width, remaining), else_=width))
             & (rows.size_bytes > 0) & valid_part_receipt_sql(rows))
    # Part numbers are unique within the object. No gaps or extra receipts.
    count = func.count(rows.part_number)
    complete = select((func.min(rows.part_number) == 1) & (func.max(rows.part_number) == count)
        & (count <= MAX_MULTIPART_PARTS) & (count == count.filter(valid))
        & (func.sum(rows.size_bytes) == obj.transfer_progress_bytes)).correlate(obj).scalar_subquery()
    progress = select(case((complete, obj.transfer_progress_bytes), else_=0)).where(
        obj.id == queue.object_id, obj.multipart_upload_id.is_not(None),
        obj.transfer_progress_bytes > 0, obj.transfer_progress_bytes <= queue.size_bytes
    ).correlate(queue).scalar_subquery()
    return queue.size_bytes - func.coalesce(progress, 0)


def _queued_demand(session, queue, queued, future_bytes, started, deadline):
    """Coalesce ready items; keep bounded release groups for future retries."""
    from app.express_priority import release_time
    if deadline is not None:
        # The final clock check may move the candidate expiry forward. Read
        # through the budget lifetime, then use the actual expiry in evaluate.
        horizon = deadline + restore_slack.TTL
        queued = queued & (queue.available_at <= horizon) & or_(
            queue.retry_at.is_(None), queue.retry_at <= horizon)
    eligible_at = release_time(queue)
    release = case((eligible_at > started, eligible_at)).label('release_at')
    volume = func.sum(future_bytes)
    groups = session.execute(select(release, volume).where(queued)
                             .group_by('release_at').limit(restore_slack.MAX_GROUPS + 1)).all()
    if len(groups) > restore_slack.MAX_GROUPS:
        # Never truncate demand. Fall back to charging the whole horizon
        # immediately if a fragmented retry schedule exceeds the bound.
        return int(session.scalar(select(volume).where(queued)) or 0), []
    ready = 0
    deferred = []
    for at, amount in groups:
        if at is None:
            ready = int(amount)
        else:
            deferred.append((at, int(amount)))
    return ready, deferred


def awaiting_capture(session, budget, *, issuing_task_id=None, evidence=None):
    """The durable task fences both dispatch and the next restore across restarts."""
    from app import main
    tasks, waves = main.Task, main.Wave
    observed = budget.get('observed_submissions', [])
    if (not isinstance(observed, list) or len(observed) > restore_slack.MAX_GROUPS
            or any(type(identity) is not int for identity in observed)):
        if evidence is not None:
            evidence.update(reason='INVALID_SUBMISSION_EVIDENCE')
        return True
    # A proven unissued capacity hold cannot block the P0 progress needed
    # to clear it. Other retries may have sent an AWS request already.
    ready = (tasks.state == 'READY') & or_(waves.batch_job_id.is_not(None),
                tasks.error.is_(None), ~tasks.error.startswith(CAPACITY_HOLD_PREFIX, autoescape=True))
    if issuing_task_id is not None:
        attempt = main.RestoreAttempt
        # In the worker, pristine queued tasks can be considered in turn.
        # A frozen manifest or a known job on a different retry still fences.
        possibly_sent = select(attempt.id).where(attempt.wave_id == tasks.wave_id,
            or_(attempt.manifest_etag.is_not(None), attempt.job_id.is_not(None))).exists()
        ready = ready & or_(waves.batch_job_id.is_not(None), possibly_sent)
    pending = select(tasks.id).join(waves).where(tasks.kind == 'SUBMIT_BATCH_RESTORE',
        or_(ready, tasks.state == 'RUNNING',
            (tasks.state == 'SUCCEEDED') & restore_slack.requires_submission_capture(waves)
            & tasks.id.not_in(observed)))
    if issuing_task_id is not None:
        pending = pending.where(tasks.id != issuing_task_id)
    # Check both kinds of evidence at one database instant. A task may
    # be cancelled mid-CreateJob, before Sei can persist the returned ID.
    interrupted = restore_slack.interrupted_submissions().subquery()
    live = pending.with_only_columns(tasks.id.label('task_id'), tasks.wave_id.label('pending_wave'),
        tasks.state.label('task_state'), waves.source_id).limit(1).subquery()
    anchor = select(literal(1).label('one')).subquery()
    rows = session.execute(select(live, interrupted).select_from(
        anchor.outerjoin(live, anchor.c.one == 1).outerjoin(interrupted, live.c.task_id.is_(None)))).all()
    row = rows[0]
    if row.task_id is not None:
        from app.express_admission_trace import note
        note(task_id=row.task_id, blocking_wave=row.pending_wave, capture_reason=row.task_state)
        if evidence is not None:
            evidence.update(task_id=row.task_id, wave_id=row.pending_wave, source_id=row.source_id,
                task_state=row.task_state, reason='AWAITING_PUBLICATION' if row.task_state == 'SUCCEEDED'
                else 'SUBMISSION_IN_PROGRESS' if row.task_state == 'RUNNING' else 'SUBMISSION_QUEUED')
        return True
    if row.wave_id is not None and restore_slack.interrupted_restore_uncertain(rows):
        from app.express_admission_trace import note
        note(capture_reason='INTERRUPTED_SUBMISSION', blocking_wave=next((r.wave_id for r in rows
            if restore_slack.interrupted_restore_uncertain([r])), None))
        if evidence is not None:
            evidence.update(reason='INTERRUPTED_SUBMISSION', wave_ids=sorted({r.wave_id for r in rows
                if restore_slack.interrupted_restore_uncertain([r])})[:restore_slack.MAX_INTERRUPTED])
        return True
    return False


def preflight(session, wave, size_bytes, continuity_due, *, legacy_safe=False, issuing_task_id=None):
    """Share the P0 claim lock until the task or its issuance receipt commits."""
    from app import main, express_priority as priority
    from app.express_window_reservation import covered_standard_bytes, reservation
    q, policy = main.TransferQueueItem, priority.policies
    w, s, p = main.Wave, main.Source, main.MigrationProject
    # A hold prevents new P0 leases but never refunds an in-flight copy.
    runnable = (priority.active_wave(w)
                & priority.active_owner(s, p) & s.continuous_transfer_drain_requested.is_(False)
                & p.continuous_transfer_drain_requested.is_(False))
    # Resolve eligibility once per P0 wave, not once per file. The queue's
    # (wave_id, state, id) index also excludes completed historical entries.
    eligible = (select(policy.c.wave_id).select_from(policy)
                .join(w, w.id == policy.c.wave_id).join(s, s.id == w.source_id)
                .join(p, p.id == s.migration_project_id)
                .where(policy.c.priority == 0, runnable,
                       policy.c.source_id == w.source_id,
                       policy.c.pipeline_run_id == w.pipeline_run_id,
                       policy.c.configuration_id == w.creation_configuration_id,
                       policy.c.bucket == s.s3_bucket,
                       policy.c.destination == s.destination_bucket,
                       policy.c.route == s.destination_prefix,
                       main.source_region_aligned_condition()))
    # Reuse dispatch's exact credential-context holds, not a region-wide
    # guess. Resolve them once per admission, never once per queued file.
    blocked_sources = main.aws_auth_blocker.blocked_source_ids(session)
    if blocked_sources:
        eligible = eligible.where(w.source_id.not_in(blocked_sources))
    from app.express_dispatch_control import artifact
    approved = artifact(session) if priority.ui_build() else priority.APPROVED_BATCH
    if approved is not None:
        from app.incremental_pipeline import batch_runs
        run = main.DynamicPipelineRun
        eligible = eligible.join(batch_runs, batch_runs.c.run_id == w.pipeline_run_id).join(
            run, run.id == batch_runs.c.run_id).where(
            run.source_id == s.id, priority.active_run(run),
            batch_runs.c.job_id == approved.job_id, w.source_id == approved.source_id,
            p.id == approved.project_id)
    obj = main.ObjectRecord
    # Inspect only the queue item's PK, not the source inventory. A creation
    # without a receipt is parked, not future runnable capacity demand.
    if approved is not None:
        usable_object = ((q.source_id == approved.source_id) & (q.project_id == approved.project_id)
                         & priority.scoped_multipart(q))
    else:
        usable_object = select(obj.id).where(obj.id == q.object_id,
            or_(obj.multipart_upload_marker.is_(None), obj.multipart_upload_id.is_not(None))).exists()
    queued = (q.wave_id.in_(eligible) & usable_object &
              q.state.in_(('AVAILABLE', 'READY', 'RETRY_WAIT', 'MULTIPART_RESUME')))
    leased = (q.state == 'LEASED') & ~priority.ordinary(q.wave_id)
    reserved = select(reservation.c.id).where(reservation.c.id == 1, reservation.c.reserved_bytes > 0)
    committed_demand = select(q.id).where(leased).exists() | reserved.exists()

    def import_work():
        # Temporary copies already contribute to the restore forecast. Count
        # only approved direct-access work that can still use the shared lane.
        from app.express_import_authority import scheduled, COPY_STATES
        owners = (select(w.id).join(s, s.id == w.source_id).join(p, p.id == s.migration_project_id)
                  .where(w.planner_mode == 'P0_IMPORT', w.status.in_(COPY_STATES),
                         w.restore_reapproval_required.is_(False), priority.active_owner(s, p),
                         s.continuous_transfer_drain_requested.is_(False),
                         p.continuous_transfer_drain_requested.is_(False),
                         main.source_region_aligned_condition()))
        if blocked_sources:
            owners = owners.where(w.source_id.not_in(blocked_sources))
        return (q.wave_id.in_(owners) & q.restore_expires_at.is_(None)
                & q.state.in_(('AVAILABLE', 'READY', 'RETRY_WAIT', 'MULTIPART_RESUME'))
                & scheduled(q, main.utcnow()))

    def future_work():
        # A later authorization is a new decision. Neither a delayed release
        # nor a retry can start at the exclusive end of this one. Read again
        # under the lane barrier; never apply this cutoff to committed work.
        if priority.ui_build() and approved is None:
            return False
        if approved is None or not priority.dispatch_capable():
            return queued
        from app.express_dispatch_control import active_window
        try:
            window = active_window(session)
        except SQLAlchemyError:
            # An unreadable grant is not evidence of an idle Express lane.
            return None
        if window is None:
            return False
        if priority.ui_build() and window.batch != approved:
            return None
        return queued & (q.available_at < window.expires_at) & or_(
            q.retry_at.is_(None), q.retry_at < window.expires_at)

    def approved_scope():
        try:
            return approved.matches(session, propagate_database_error=True)
        except SQLAlchemyError:
            # The scope verifier rolled back its own savepoint.
            return None

    def has_demand():
        predicate = future_work()
        if predicate is None:
            return None
        future_demand = select(q.id).where(predicate).exists()
        # The older single-file artifact may remain after expiry or revocation.
        # Its fingerprint must never authorize or hide a continuous import.
        if priority.ui_build():
            import_demand = select(q.id).where(import_work()).exists()
            future, committed = session.execute(select(future_demand, committed_demand | import_demand)).one()
        else:
            future, committed = session.execute(select(future_demand, committed_demand)).one()
        if committed or not future or approved is None:
            return committed or future
        return approved_scope()

    lane = main.RuntimeLaneControlState
    lock = select(lane.id).where(lane.id == 1).with_for_update(skip_locked=True)
    # A P0 submission is itself protected demand, even on an empty queue.
    imported = getattr(wave, 'planner_mode', None) == 'P0_IMPORT'
    if imported:
        continuity_due = False
    demand = True if imported else has_demand()
    if demand is None:
        return Decision('PILOT_SCOPE_UNVERIFIED')
    if not demand:
        if not session.scalar(lock) and session.scalar(select(lane.id).where(lane.id == 1)):
            return Decision('CONTROLLER_UNAVAILABLE')
        # Keep the lock until the caller commits its restore task, so a P0
        # claim cannot slip into the gap. If demand appeared while taking
        # the lock, retry rather than locking the snapshot in reverse order.
        # A fresh deployment without a controller must still be able to
        # issue its first ordinary restore. P0 cannot claim before startup.
        demand = has_demand()
        if demand is None:
            return Decision('PILOT_SCOPE_UNVERIFIED')
        if demand:
            return Decision('EXPRESS_DEMAND_CHANGED')
        return Decision('NO_EXPRESS', True)
    point = priority.published(session, claim=True)
    if not point or not point.get('payload'):
        return Decision('UNKNOWN_BUDGET')
    if not session.scalar(lock):
        return Decision('CONTROLLER_UNAVAILABLE')
    budget = point['payload']
    try:
        published = timestamp(point.get('computed_at'))
        if published is None or published != timestamp(budget.get('observed_at')):
            return Decision('UNKNOWN_BUDGET')
    except (ArithmeticError, AttributeError, OSError, TypeError, ValueError):
        return Decision('UNKNOWN_BUDGET')
    if awaiting_capture(session, budget, issuing_task_id=issuing_task_id):
        return Decision('RESTORE_CAPTURE_PENDING')
    started = main.utcnow()
    leases = session.execute(select(q.id, q.size_bytes, q.dispatch_batch_id, q.lease_expires_at, q.lease_token,
                                    q.object_id, q.source_id, q.wave_id)
        .where(q.state == 'LEASED').limit(restore_slack.MAX_ACTIVE + 1)).all()
    occupancy = budget.get('occupancy') or {}
    accounted = occupancy.get('batches')
    if (not isinstance(accounted, dict) or occupancy.get('leased_objects') != len(accounted)
            or max(len(leases), len(accounted)) > restore_slack.MAX_ACTIVE):
        return Decision('OCCUPANCY_UNCERTAIN')
    # Recovering a dead worker returns the queue item but does not prove
    # that OCI stopped processing the reserved parts. Keep charging the
    # batch until it settles; charge it only once for the exact live lease.
    grant = session.execute(select(reservation.c.item_id, reservation.c.lease_token,
        reservation.c.reserved_bytes).where(reservation.c.id == 1)).first()
    future_bytes = q.size_bytes if approved is None else _scoped_future_bytes(q)
    held_bytes = 0
    if grant and grant.reserved_bytes:
        owner = next((row for row in leases if row.id == grant.item_id
                      and row.lease_token == grant.lease_token), None)
        if owner is not None:
            # A reconciliation can reopen parts after publication. A batch
            # ID alone does not prove that the new reservation was covered.
            # Unpublished leases pay their full size in unobserved_bytes.
            covered = (covered_standard_bytes(occupancy, owner)
                       if str(owner.id) in accounted else owner.size_bytes)
            held_bytes = max(0, grant.reserved_bytes - covered)
        else:
            held_bytes = grant.reserved_bytes
            # Move the parked item's reserved portion from future work into
            # non-preemptible occupancy, in the same demand query.
            remaining = case((q.size_bytes >= held_bytes, q.size_bytes - held_bytes), else_=0)
            # Receipts may overlap this unresolved reservation. Do not
            # discount any checkpoints on its owner until settlement.
            future_bytes = case((q.id == grant.item_id, remaining), else_=future_bytes)
    deadline = demand_deadline(budget, started, wave.restore_days)
    # Recheck under the lane barrier. This never refunds an active lease or
    # unresolved provider reservation.
    future = future_work()
    if future is None:
        return Decision('PILOT_SCOPE_UNVERIFIED')
    scope = future is not False
    if approved is not None:
        present = session.scalar(select(q.id).where(future).limit(1))
        scope = approved_scope() if present is not None else False
    if scope is None:
        return Decision('PILOT_SCOPE_UNVERIFIED')
    if priority.ui_build():
        future = or_(future, import_work()) if scope else import_work()
        scope = True
    volume, deferred = _queued_demand(session, q, future, future_bytes, started, deadline) if scope else (0, [])
    # Scope verification and the demand aggregate can outlive the original
    # measurement. Check live risk, cap and the three indexed samples after
    # that work, while the lane and publication are still locked.
    settings = priority.live_risk_settings(session)
    if settings is None:
        return Decision('NO_SETTINGS')
    if priority.risk_pending(session, settings, main.utcnow()):
        return Decision('RESTORE_RISK')
    current = priority.live_risk_settings(session)
    if current is None:
        return Decision('NO_SETTINGS')
    if current.continuous_transfer_min_buffer_seconds > settings.continuous_transfer_min_buffer_seconds:
        return Decision('RESTORE_RISK')
    if restore_slack.bandwidth_limit_changed(budget, current.max_throughput_mbps):
        return Decision('BANDWIDTH_LIMIT_CHANGED')
    if budget.get('sample_basis') is not None and not restore_slack.matches_recent_samples(
            session.connection(), budget['sample_basis']):
        return Decision('UNKNOWN_BUDGET')
    now = main.utcnow()
    if now < started:
        return Decision('STALE_BUDGET')
    extra = priority.unobserved_bytes(leases, accounted, now)
    if extra is None:
        return Decision('OCCUPANCY_UNCERTAIN')
    extra += held_bytes
    # Without a positive transfer sample, P0 cannot start. At cold start
    # let the ordinary lane warm up only when there is no protected work.
    if (legacy_safe and continuity_due and not leases and not accounted and not extra
            and occupancy.get('additional_bytes') == 0 and budget.get('windows') == []
            and restore_slack.no_protected_volume(budget)
            and budget.get('reason') in ('MISSING_SAMPLES', 'STALE_SAMPLES', 'NO_MEASURED_CAPACITY')
            and budget.get('schema') == 3 and budget.get('mode') == 'OBSERVE'
            and type(size_bytes) is int and size_bytes > 0
            and type(wave.restore_days) is int and 1 <= wave.restore_days <= 30):
        if published <= now < published + restore_slack.TTL:
            return Decision('ORDINARY_COLD_START', True)
        return Decision('STALE_BUDGET')
    return evaluate(budget, now, size_bytes=size_bytes, retention_days=wave.restore_days,
                    express_seconds=wave.predicted_transfer_seconds if imported else None,
                    queued_express_bytes=volume, deferred=deferred,
                    unobserved_bytes=extra, continuity_due=continuity_due)
