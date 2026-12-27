"""Measure local deliveries, dispatch intervals or the current first-dispatch backlog."""
import argparse
import json
from time import monotonic

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.express_calibration import stamp
from app.express_pilot_scope import bound_pilot_reads
from app.express_priority import SHA256_BASE64
from app.express_sample_contract import MAX_RESTORE_EVENTS
from app.raiju_multipart import DIRECT_SHA_LIMIT

MAX_OBJECTS = 10000
MAX_SEGMENTS = 20000
MAX_BACKLOG = 32768
BACKLOG_PAGE = 2048
BACKLOG_BUDGET_SECONDS = 2

# All cohorts use the same frozen lane identity, not today's source priority.
LANE = """
    WHEN p.priority = 0 OR b.priority = 0 THEN
      CASE WHEN p.priority = 0 AND b.priority = 0 AND p.source_id = o.source_id
              AND p.pipeline_run_id = w.pipeline_run_id
              AND p.configuration_id = w.creation_configuration_id
              AND o.storage_class = 'STANDARD' AND nullif(o.archive_status, '') IS NULL
              AND o.restore_requested_at IS NULL AND o.restore_attempt_id IS NULL
              AND o.restore_expires_at IS NULL AND q.restore_expires_at IS NULL
           THEN 'EXPRESS' ELSE 'CONFLICTING_P0' END
    WHEN o.restore_requested_at IS NOT NULL OR o.restore_expires_at IS NOT NULL
      OR o.restore_attempt_id IS NOT NULL OR q.restore_expires_at IS NOT NULL THEN 'RESTORED'
    WHEN nullif(o.storage_class, '') IS NULL OR nullif(o.archive_status, '') IS NOT NULL OR o.storage_class IN
         ('DEEP_ARCHIVE','GLACIER','INTELLIGENT_TIERING_ARCHIVE_ACCESS',
          'INTELLIGENT_TIERING_DEEP_ARCHIVE_ACCESS') THEN 'UNKNOWN_RESTORE'
    ELSE 'ORDINARY'
"""

# Start from the indexed receipt clock. A retry can open multiple segments
# and a finalizer can close the queue later. Neither should multiply bytes.
DELIVERIES = text(f"""
WITH receipts AS MATERIALIZED (
    SELECT id, wave_id, source_id, state, size_bytes, transferred_at, storage_class,
           nullif(archive_status, '') AS archive_status,
           restore_requested_at, restore_attempt_id, restore_expires_at,
           delivery_integrity_status, delivery_integrity_verified_at, delivery_integrity_algorithm,
           delivery_integrity_checksum
      FROM objects
     WHERE transferred_at >= :start AND transferred_at < :end
     ORDER BY transferred_at
     LIMIT :object_limit
), members AS MATERIALIZED (
    SELECT o.wave_id, o.source_id, o.size_bytes, o.transferred_at, q.id AS item_id, q.created_at,
           q.decision_reason IS NOT DISTINCT FROM
             'OCI multipart commit independently verified by operator' AS assisted,
           q.transferred_at = o.transferred_at AND o.delivery_integrity_verified_at = o.transferred_at
             AND o.delivery_integrity_algorithm = 'SHA256_MULTIPART' AS atomic_receipt,
           CASE
             WHEN o.delivery_integrity_status = 'OCI_PREEXISTING' THEN 'PREEXISTING'
             WHEN q.id IS NULL OR q.source_id <> o.source_id OR q.size_bytes <> o.size_bytes
               OR w.source_id IS DISTINCT FROM o.source_id THEN 'UNMATCHED_QUEUE'
             WHEN o.state NOT IN ('TRANSFERRED','VERIFIED') OR o.size_bytes < 0
               OR o.delivery_integrity_status IS DISTINCT FROM 'OCI_ACCEPTED'
               OR o.delivery_integrity_verified_at IS NULL
               OR o.delivery_integrity_verified_at > o.transferred_at
               OR nullif(btrim(o.delivery_integrity_checksum), '') IS NULL
               OR ((p.priority = 0 OR b.priority = 0) AND
                   (length(o.delivery_integrity_checksum) <> 44 OR o.delivery_integrity_checksum !~ '{SHA256_BASE64}'))
               OR o.delivery_integrity_algorithm IS DISTINCT FROM
                  CASE WHEN o.size_bytes <= :direct THEN 'SHA256' ELSE 'SHA256_MULTIPART' END
               THEN 'UNCONFIRMED_RECEIPT'
             WHEN q.state <> 'TRANSFERRED' OR q.transferred_at IS NULL THEN 'UNSETTLED_QUEUE'
             {LANE}
           END AS lane
      FROM receipts o
      LEFT JOIN transfer_queue_items q ON (q.wave_id, q.object_id) = (o.wave_id, o.id)
      LEFT JOIN waves w ON w.id = o.wave_id
      LEFT JOIN transfer_wave_priorities p ON p.wave_id = w.id
      LEFT JOIN incremental_batch_runs b ON b.run_id = w.pipeline_run_id
), segments AS MATERIALIZED (
    SELECT s.queue_item_id, s.started_at, s.completed_at, s.bytes_transferred,
           (s.source_id = m.source_id AND s.wave_id = m.wave_id
            AND s.completed_at IS NOT NULL AND s.completed_at >= s.started_at
            AND s.bytes_transferred IN (0, m.size_bytes)) AS consistent
      FROM members m JOIN transfer_lane_segments s ON s.queue_item_id = m.item_id
     WHERE m.lane IN ('EXPRESS','RESTORED','ORDINARY')
     LIMIT :segment_limit
), starts AS (
    SELECT queue_item_id, min(started_at) AS first_at, max(completed_at) AS last_at, count(*) AS dispatches,
           bool_and(consistent) AS consistent,
           count(*) FILTER (WHERE bytes_transferred > 0) AS credits
      FROM segments GROUP BY queue_item_id
), checked AS MATERIALIZED (
    SELECT lane, size_bytes, dispatches, credits, assisted,
           -- An assisted commit has no successful transfer segment. Check
           -- its retained receipt once, only for these rare candidates.
           -- Count a duplicate even if its clock is inconsistent.
           CASE WHEN assisted AND lane = 'EXPRESS' AND atomic_receipt AND consistent
                     AND first_at >= created_at AND last_at <= transferred_at THEN
             (SELECT CASE WHEN count(*) > 1 THEN 2
                          WHEN min(event_at) BETWEEN m.transferred_at AND statement_timestamp() THEN 1
                          ELSE 0 END FROM (
                 SELECT e.created_at AS event_at FROM events e
                  WHERE e.wave_id = m.wave_id AND e.source_id = m.source_id
                    AND e.kind = 'EXPRESS_MULTIPART_COMMIT_RECONCILED'
                    AND e.message = concat('Queue item ', m.item_id, ': OCI commit verified without retransmission')
                  LIMIT 2
             ) matching_events)
           ELSE 0 END AS recoveries,
           CASE WHEN consistent AND first_at BETWEEN created_at AND transferred_at
                THEN extract(epoch FROM first_at - created_at) END AS wait_s
      FROM members m LEFT JOIN starts ON queue_item_id = item_id
)
SELECT lane, count(*) AS files, sum(size_bytes) AS bytes,
       count(*) FILTER (WHERE size_bytes <= :direct) AS small_files,
       count(*) FILTER (WHERE dispatches > 1) AS redispatched_files,
       count(*) FILTER (WHERE recoveries = 1 AND credits = 0) AS assisted_files,
       sum(size_bytes) FILTER (WHERE recoveries = 1 AND credits = 0) AS assisted_bytes,
       count(*) FILTER (WHERE credits > 1 OR recoveries > 1 OR (assisted AND credits > 0)) AS multiple_credit_files,
       count(*) FILTER (WHERE (size_bytes > 0 OR assisted) AND coalesce(credits, 0) + recoveries = 0)
           AS missing_credit_files,
       count(wait_s) AS wait_samples, min(wait_s) AS min_wait_s,
       percentile_disc(0.95) WITHIN GROUP (ORDER BY wait_s) AS p95_wait_s,
       max(wait_s) AS max_wait_s, (SELECT count(*) FROM segments) AS segment_count
  FROM checked GROUP BY lane ORDER BY lane
""")


# Count only retained event evidence. Match complete producer formats:
# arbitrary provider messages may contain the same words as a deadline.
RESTORE_EVENTS = text("""
WITH recorded AS MATERIALIZED (
    SELECT wave_id, source_id, kind, CASE WHEN octet_length(message) <= 512 THEN message END AS detail
      FROM events
     WHERE created_at >= :start AND created_at < :end
       AND kind IN ('BATCH_RESTORE_SUBMITTED', 'INDIVIDUAL_RESTORE_RESULT',
                    'RESTORE_REAPPROVAL_REQUIRED')
     LIMIT :event_limit
), classified AS (
    SELECT CASE
             WHEN e.kind = 'BATCH_RESTORE_SUBMITTED' THEN 'batch_submissions'
             WHEN e.kind = 'RESTORE_REAPPROVAL_REQUIRED' THEN
               CASE WHEN e.detail ~ '^Object [0-9]+ is no longer available for transfer; explicit approval is required before another restore: Temporary restored copy expired before transfer$'
                    THEN 'deadline_reapprovals' ELSE 'other_reapprovals' END
             WHEN e.detail ~ '^Attempt #[0-9]+, object #[0-9]+: ACCEPTED[.]$' THEN 'individual_accepted'
             WHEN e.detail ~ '^Attempt #[0-9]+, object #[0-9]+: IN_PROGRESS[.]$' THEN 'individual_in_progress'
             WHEN e.detail ~ '^Attempt #[0-9]+, object #[0-9]+: (ACCESS_DENIED|REJECTED)[.]$'
               THEN 'individual_rejected'
             ELSE 'other_individual_results'
           END AS category,
           w.id IS NULL OR w.source_id IS DISTINCT FROM e.source_id AS unmatched,
           p.priority = 0 OR b.priority = 0 AS express_marker
      FROM recorded e
      LEFT JOIN waves w ON w.id = e.wave_id
      LEFT JOIN transfer_wave_priorities p ON p.wave_id = e.wave_id
      LEFT JOIN incremental_batch_runs b ON b.run_id = w.pipeline_run_id
)
SELECT category, count(*) AS records, count(*) FILTER (WHERE unmatched) AS unmatched,
       count(*) FILTER (WHERE express_marker) AS express_markers
  FROM classified GROUP BY category
""")


def _restore_events(session, start, end):
    rows = session.execute(RESTORE_EVENTS, dict(start=start, end=end,
                                                event_limit=MAX_RESTORE_EVENTS + 1)).mappings().all()
    records = sum(row.records for row in rows)
    if records > MAX_RESTORE_EVENTS:
        return dict(status='EVENT_LIMIT')
    unmatched = sum(row.unmatched for row in rows)
    markers = sum(row.express_markers for row in rows)
    return dict(status='REVIEW' if unmatched or markers else 'COUNTED',
                records=records, unmatched=unmatched, express_markers=markers,
                counts={row.category: row.records for row in rows})


def _read(engine, start, end, query, measurement, *, include_restore_events=False):
    seconds = (end - start).total_seconds()
    if not 0 < seconds <= 3600 or engine.dialect.name != 'postgresql':
        raise ValueError('Expected a PostgreSQL window of at most one hour')
    with Session(engine) as session:
        session.execute(text('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY'))
        bound_pilot_reads(session, ordered_joins=True)
        # As for backlog, keep compilation out of this short, one-shot
        # report's statement budget without changing the session defaults.
        session.execute(text('SET LOCAL jit = off'))
        captured = session.scalar(text('SELECT statement_timestamp()'))
        if end > captured:
            raise ValueError('Window has not ended')
        rows = session.execute(query, dict(
            start=start, end=end, direct=DIRECT_SHA_LIMIT,
            object_limit=MAX_OBJECTS + 1, segment_limit=MAX_SEGMENTS + 1,
        )).mappings().all()
        events = _restore_events(session, start, end) if include_restore_events else None
    report = dict(start=start.isoformat(), end=end.isoformat(), captured_at=captured.isoformat(),
                  pilot_authorized=False, measurement=measurement, lanes={}, excluded={})
    if events is not None:
        report['restore_events'] = events
    return report, rows, seconds


def measure(engine, start, end):
    report, rows, seconds = _read(engine, start, end, DELIVERIES, 'LOCAL_DELIVERY_COMPLETIONS')
    if sum(row.files for row in rows) > MAX_OBJECTS:
        return dict(report, status='OBJECT_LIMIT')
    if rows and rows[0].segment_count > MAX_SEGMENTS:
        return dict(report, status='SEGMENT_LIMIT')
    for row in rows:
        if row.lane not in ('ORDINARY', 'EXPRESS', 'RESTORED'):
            report['excluded'][row.lane] = row.files
            continue
        report['lanes'][row.lane] = dict(
            files=row.files, bytes=int(row.bytes), completed_mbps=int(row.bytes) * 8 / seconds / 1e6,
            small_files=row.small_files, redispatched_files=row.redispatched_files,
            assisted_files=row.assisted_files, assisted_bytes=int(row.assisted_bytes or 0),
            multiple_credit_files=row.multiple_credit_files, missing_credit_files=row.missing_credit_files,
            wait_samples=row.wait_samples,
            **{key: float(row[key]) if row[key] is not None else None
               for key in ('min_wait_s', 'p95_wait_s', 'max_wait_s')})
    incomplete = any(group['wait_samples'] != group['files'] or group['multiple_credit_files']
                     or group['missing_credit_files'] for group in report['lanes'].values())
    status = 'PARTIAL' if incomplete or report['excluded'] else 'OBSERVED' if rows else 'EMPTY'
    return dict(report, status=status)


# Include work crossing either boundary even when no object was delivered.
# A finish exactly at start contributes an exit event but no busy time.
DISPATCHES = text(f"""
WITH sample AS MATERIALIZED (
    SELECT id, queue_item_id, source_id, wave_id, started_at, completed_at, exit_reason
      FROM transfer_lane_segments
     WHERE started_at < :end AND (completed_at IS NULL OR completed_at >= :start)
     LIMIT :segment_limit
), classified AS (
    SELECT s.*, q.created_at,
           CASE
             WHEN q.id IS NULL OR q.wave_id <> s.wave_id OR q.source_id <> s.source_id
               OR o.source_id IS DISTINCT FROM s.source_id OR o.wave_id IS DISTINCT FROM s.wave_id
               OR w.source_id IS DISTINCT FROM s.source_id OR q.size_bytes <> o.size_bytes
               THEN 'UNMATCHED_QUEUE'
             {LANE}
           END AS lane,
           max(s.completed_at) OVER (PARTITION BY s.queue_item_id ORDER BY s.started_at, s.id
               ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prior_end
      FROM sample s
      LEFT JOIN transfer_queue_items q ON q.id = s.queue_item_id
      LEFT JOIN objects o ON o.id = q.object_id
      LEFT JOIN waves w ON w.id = s.wave_id
      LEFT JOIN transfer_wave_priorities p ON p.wave_id = s.wave_id
      LEFT JOIN incremental_batch_runs b ON b.run_id = w.pipeline_run_id
), measured AS MATERIALIZED (
    SELECT lane, started_at >= :start AS dispatched,
           completed_at < :end AS exited, exit_reason,
           completed_at IS NULL AS unfinished,
           (completed_at < started_at OR prior_end > started_at OR started_at < created_at
            OR exit_reason LIKE 'reconciled after Raiju interruption;%') AS unreliable,
           extract(epoch FROM least(:end, completed_at) - greatest(:start, started_at)) AS busy_s,
           started_at >= :start AND NOT EXISTS (
                SELECT 1 FROM transfer_lane_segments prev
                 WHERE prev.queue_item_id = s.queue_item_id AND (prev.started_at, prev.id) < (s.started_at, s.id)
           ) AS first_dispatch,
           CASE WHEN started_at >= created_at THEN extract(epoch FROM started_at - created_at) END AS wait_s
      FROM classified s
)
SELECT lane, count(*) AS segments, count(*) FILTER (WHERE dispatched) AS dispatches,
       count(*) FILTER (WHERE first_dispatch) AS first_dispatches,
       count(wait_s) FILTER (WHERE first_dispatch) AS wait_samples,
       percentile_disc(0.95) WITHIN GROUP (ORDER BY wait_s) FILTER (WHERE first_dispatch) AS p95_wait_s,
       max(wait_s) FILTER (WHERE first_dispatch) AS max_wait_s, sum(busy_s) AS busy_s,
       count(*) FILTER (WHERE unfinished) AS open_segments,
       count(*) FILTER (WHERE unreliable) AS unreliable_segments,
       count(*) FILTER (WHERE exited AND (exit_reason = 'transient transfer error; returned to retry queue'
                          OR exit_reason LIKE 'OCI 401: automatic copy retry %')) AS retry_returns,
       count(*) FILTER (WHERE exited AND exit_reason IN
           ('Cooperative hold at a durable object/part checkpoint',
            'Express multipart window closed; delivery evidence preserved')) AS checkpoint_holds
  FROM measured GROUP BY lane ORDER BY lane
""")


def measure_dispatches(engine, start, end):
    report, rows, seconds = _read(engine, start, end, DISPATCHES, 'LOCAL_DISPATCH_INTERVALS',
                                 include_restore_events=True)
    if sum(row.segments for row in rows) > MAX_SEGMENTS:
        return dict(report, status='SEGMENT_LIMIT')
    for row in rows:
        if row.lane not in ('ORDINARY', 'EXPRESS', 'RESTORED'):
            report['excluded'][row.lane] = row.segments
            continue
        busy = None if row.open_segments or row.unreliable_segments else float(row.busy_s)
        report['lanes'][row.lane] = dict(
            dispatches=row.dispatches, first_dispatches=row.first_dispatches,
            redispatches=row.dispatches - row.first_dispatches, wait_samples=row.wait_samples,
            retry_returns=row.retry_returns, checkpoint_holds=row.checkpoint_holds,
            open_segments=row.open_segments, unreliable_segments=row.unreliable_segments,
            busy_seconds=busy, mean_busy_workers=None if busy is None else busy / seconds,
            **{key: float(row[key]) if row[key] is not None else None
               for key in ('p95_wait_s', 'max_wait_s')})
    incomplete = (report['restore_events']['status'] != 'COUNTED'
                  or any(group['busy_seconds'] is None for group in report['lanes'].values()))
    status = 'PARTIAL' if incomplete or report['excluded'] else 'OBSERVED' if rows else 'EMPTY'
    return dict(report, status=status)


# Current queue state cannot reconstruct prior holds. Measure queue age and
# time since the latest known release separately, never as time eligible.
BACKLOG = f"""
WITH pending AS (
    SELECT id, source_id, project_id, wave_id, object_id, state, size_bytes, created_at,
           available_at, retry_at, restore_expires_at, last_dispatched_at, lease_expires_at, transferred_at,
           nullif(lease_token, '') IS NOT NULL AS has_lease
      FROM transfer_queue_items
     WHERE state IN ('AVAILABLE', 'READY', 'RETRY_WAIT', 'MULTIPART_RESUME', 'LEASED')
       {{wave_filter}}
     LIMIT :object_limit
)
    SELECT q.size_bytes, extract(epoch FROM :at - q.created_at)::float8 AS age_s,
           extract(epoch FROM :at - greatest(q.created_at, q.available_at, q.retry_at))::float8 AS due_s,
           CASE
             WHEN (seg.found IS TRUE) <> (q.last_dispatched_at IS NOT NULL) THEN 'DISPATCH_MISMATCH'
             WHEN q.created_at > :at OR q.last_dispatched_at > :at
               OR q.last_dispatched_at < q.created_at THEN 'INVALID_CLOCK'
             WHEN seg.found THEN 'PREVIOUSLY_DISPATCHED'
             WHEN (q.state = 'LEASED' AND (NOT q.has_lease OR q.lease_expires_at IS NULL
                                          OR q.lease_expires_at <= :at))
               OR (q.state <> 'LEASED' AND (q.has_lease OR q.lease_expires_at IS NOT NULL))
               THEN 'LEASE_UNCONFIRMED'
             WHEN o.source_id IS DISTINCT FROM q.source_id OR o.wave_id IS DISTINCT FROM q.wave_id
               OR w.source_id IS DISTINCT FROM q.source_id OR q.size_bytes <> o.size_bytes
               OR q.size_bytes < 0 OR NOT o.is_current_revision OR o.transferred_at IS NOT NULL
               OR (p.priority = 0 AND (q.transferred_at IS NOT NULL OR o.has_delivery_receipt))
               OR (q.project_id IS NOT NULL AND q.project_id IS DISTINCT FROM s.migration_project_id)
               THEN 'UNMATCHED_QUEUE'
             WHEN o.multipart_upload_id IS NOT NULL OR o.multipart_upload_marker IS NOT NULL
               OR o.transfer_progress_bytes > 0 OR q.state = 'MULTIPART_RESUME'
               OR part.found
               THEN 'UNCONFIRMED_HISTORY'
             {LANE}
           END AS lane,
           CASE
             WHEN q.state = 'LEASED' THEN 'LEASED'
             WHEN least(q.restore_expires_at, o.restore_expires_at) <= :at THEN 'EXPIRED'
             WHEN w.restore_reapproval_required OR w.status = 'RESTORE_REAPPROVAL_REQUIRED'
               THEN 'REAPPROVAL_REQUIRED'
             WHEN (SELECT active FROM maintenance_control WHERE id = 1) IS NOT FALSE THEN 'MAINTENANCE_HOLD'
             WHEN s.archived_at IS NOT NULL OR project.archived_at IS NOT NULL THEN 'ARCHIVED'
             WHEN s.status = 'PAUSED' OR project.status = 'PAUSED' OR w.status = 'PAUSED' THEN 'PAUSED'
             WHEN s.continuous_transfer_drain_requested OR project.continuous_transfer_drain_requested
               OR EXISTS (SELECT 1 FROM runtime_settings WHERE continuous_transfer_drain_requested)
               THEN 'DRAINING'
             WHEN p.priority = 0 AND (b.job_id IS DISTINCT FROM :approved_job
                    OR q.project_id IS DISTINCT FROM s.migration_project_id
                    OR EXISTS (SELECT 1 FROM express_multipart_window_reservations)) THEN 'PILOT_HELD'
             WHEN p.priority = 0 AND greatest(q.available_at, q.retry_at) >= :dispatch_expires_at
               THEN 'OUTSIDE_DISPATCH_WINDOW'
             WHEN q.retry_at > :at THEN 'RETRY_SCHEDULED'
             WHEN q.available_at > :at THEN 'NOT_YET_AVAILABLE'
             WHEN q.state = 'AVAILABLE' OR o.state <> 'RESTORED' THEN 'NOT_READY'
             ELSE 'WAITING'
           END AS reason
      FROM pending q
      -- Keep the cursor streaming: point probes rather than a history-wide
      -- hash build or a merge scan through unrelated inventory.
      LEFT JOIN LATERAL (SELECT true AS found FROM transfer_lane_segments
                          WHERE queue_item_id = q.id LIMIT 1) seg ON true
      LEFT JOIN LATERAL (
          SELECT id, source_id, wave_id, size_bytes, is_current_revision, transferred_at,
                 (delivery_integrity_status IS NOT NULL OR delivery_integrity_verified_at IS NOT NULL
                  OR delivery_integrity_algorithm IS NOT NULL OR delivery_integrity_checksum IS NOT NULL)
                     AS has_delivery_receipt,
                 multipart_upload_id, multipart_upload_marker, transfer_progress_bytes,
                 storage_class, archive_status, restore_requested_at, restore_attempt_id,
                 restore_expires_at, state
            FROM objects WHERE id = q.object_id LIMIT 1
      ) o ON true
      LEFT JOIN LATERAL (SELECT true AS found FROM multipart_checkpoint_parts
                          WHERE object_id = o.id LIMIT 1) part ON true
      LEFT JOIN waves w ON w.id = q.wave_id
      LEFT JOIN transfer_wave_priorities p ON p.wave_id = w.id
      LEFT JOIN incremental_batch_runs b ON b.run_id = w.pipeline_run_id
      LEFT JOIN sources s ON s.id = q.source_id
      LEFT JOIN migration_projects project ON project.id = s.migration_project_id
"""


def measure_backlog(engine, *, wave_id=None):
    from app import express_dispatch_control as control

    if engine.dialect.name != 'postgresql' or (wave_id is not None and not 0 < wave_id < 2**63):
        raise ValueError('Expected PostgreSQL and an optional positive wave ID')
    query = text(BACKLOG.format(wave_filter='AND wave_id = :wave_id' if wave_id else ''))
    with Session(engine) as session:
        session.execute(text('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY'))
        bound_pilot_reads(session, ordered_joins=True)
        # Avoid compiling the entire plan before a short-lived cursor can
        # return its first page. This setting ends with this transaction.
        session.execute(text('SET LOCAL jit = off'))
        captured = session.scalar(text('SELECT statement_timestamp()'))
        # A persisted grant alone cannot establish that the frozen batch
        # still matches. Check the single approved scope once per snapshot.
        approval = control.artifact(session)
        window = control.active_window(session) if approval else None
        if window and not approval.matches(session, propagate_database_error=True):
            window = None
        # One server cursor, one repeatable-read snapshot. Bound each FETCH
        # by the existing statement timeout and the entire read by a deadline.
        deadline = monotonic() + BACKLOG_BUDGET_SECONDS
        with session.execute(query.execution_options(yield_per=BACKLOG_PAGE),
                             dict(at=captured, wave_id=wave_id,
                                  approved_job=approval.job_id if window else None,
                                  dispatch_expires_at=window.expires_at if window else None,
                                  object_limit=MAX_BACKLOG + 1)) as result:
            return _summarize_backlog(result.partitions(BACKLOG_PAGE), captured, wave_id, deadline)


def _summarize_backlog(pages, captured, wave_id, deadline):
    report = dict(measurement='LOCAL_FIRST_DISPATCH_BACKLOG', captured_at=captured.isoformat(),
                  wave_id=wave_id, pilot_authorized=False, previously_dispatched=0,
                  pending_files=0, excluded={}, lanes={})
    seen = 0
    waits = {}
    for page in pages:
        seen += len(page)
        if seen > MAX_BACKLOG:
            return dict(report, status='OBJECT_LIMIT', pending_files=None, previously_dispatched=None,
                        lanes={}, excluded={})
        for size, age, due, lane, reason in page:
            if lane == 'PREVIOUSLY_DISPATCHED':
                report['previously_dispatched'] += 1
            elif lane not in ('ORDINARY', 'RESTORED', 'EXPRESS'):
                excluded = report['excluded']
                excluded[lane] = excluded.get(lane, 0) + 1
            else:
                report['pending_files'] += 1
                groups = report['lanes'].setdefault(lane, {})
                if reason not in groups:
                    groups[reason] = dict(files=0, bytes=0, max_age_s=age, max_due_s=None, p95_due_s=None)
                group = groups[reason]
                group['files'] += 1
                group['bytes'] += size
                group['max_age_s'] = max(group['max_age_s'], age)
                if reason == 'WAITING':
                    waits.setdefault(lane, []).append(due)
        if monotonic() >= deadline:
            raise ValueError('Backlog snapshot exceeded its time budget')
    # Exact percentile_disc across pages, never a percentile of percentiles.
    for lane, values in waits.items():
        values.sort()
        report['lanes'][lane]['WAITING'].update(
            max_due_s=values[-1], p95_due_s=values[(95 * len(values) - 1) // 100])
    if monotonic() >= deadline:
        raise ValueError('Backlog snapshot exceeded its time budget')
    status = 'PARTIAL' if report['excluded'] else 'OBSERVED' if report['pending_files'] else 'EMPTY'
    return dict(report, status=status)


def run():
    from app.main import engine
    from app.runtime_context import RAIJIN_BUILD_REVISION, boot_identity

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--start', help='Inclusive ISO timestamp with time zone.')
    parser.add_argument('--end', help='Exclusive ISO timestamp with time zone.')
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--dispatches', action='store_true',
                      help='Measure worker intervals and first dispatch waits instead of completions.')
    mode.add_argument('--backlog', action='store_true', help='Inspect current work awaiting first dispatch.')
    parser.add_argument('--wave-id', type=int, help='Limit --backlog to one wave.')
    args = parser.parse_args()
    if args.backlog and (args.start is not None or args.end is not None):
        parser.error('--backlog is a current snapshot and cannot use --start or --end.')
    if not args.backlog and (not args.start or not args.end or args.wave_id is not None):
        parser.error('Provide --start and --end, or use --backlog with an optional --wave-id.')
    try:
        if args.backlog:
            report = measure_backlog(engine, wave_id=args.wave_id)
        else:
            reader = measure_dispatches if args.dispatches else measure
            report = reader(engine, stamp(args.start), stamp(args.end))
    except (SQLAlchemyError, ValueError, OverflowError):
        if args.backlog:
            parser.exit(2, 'Backlog unavailable. Check the wave ID or limit the read to one wave.\n')
        parser.exit(2, 'Delivery measurement unavailable. Check the interval or try a shorter window.\n')
    report.update(build_revision=RAIJIN_BUILD_REVISION, boot_id=boot_identity())
    print(json.dumps(report))
    return 0 if report['status'] == 'OBSERVED' else 1


if __name__ == '__main__':
    raise SystemExit(run())
