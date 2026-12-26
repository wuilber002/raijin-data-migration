"""Measure local continuous-lane deliveries or dispatches over a finished interval."""
import argparse
import json

from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from app.express_calibration import stamp
from app.express_pilot_scope import bound_pilot_reads
from app.raiju_multipart import DIRECT_SHA_LIMIT

MAX_OBJECTS = 10000
MAX_SEGMENTS = 20000

# Both cohorts use the same frozen lane identity, not today's source priority.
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
           nullif(btrim(delivery_integrity_checksum), '') IS NOT NULL AS has_checksum
      FROM objects
     WHERE transferred_at >= :start AND transferred_at < :end
     ORDER BY transferred_at
     LIMIT :object_limit
), members AS MATERIALIZED (
    SELECT o.wave_id, o.source_id, o.size_bytes, o.transferred_at, q.id AS item_id, q.created_at,
           CASE
             WHEN o.delivery_integrity_status = 'OCI_PREEXISTING' THEN 'PREEXISTING'
             WHEN q.id IS NULL OR q.source_id <> o.source_id OR q.size_bytes <> o.size_bytes
               OR w.source_id IS DISTINCT FROM o.source_id THEN 'UNMATCHED_QUEUE'
             WHEN o.state NOT IN ('TRANSFERRED','VERIFIED') OR o.size_bytes < 0
               OR o.delivery_integrity_status IS DISTINCT FROM 'OCI_ACCEPTED'
               OR o.delivery_integrity_verified_at IS NULL
               OR o.delivery_integrity_verified_at > o.transferred_at OR NOT o.has_checksum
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
    SELECT s.queue_item_id, s.started_at, s.bytes_transferred,
           (s.source_id = m.source_id AND s.wave_id = m.wave_id
            AND s.completed_at IS NOT NULL AND s.completed_at >= s.started_at
            AND s.bytes_transferred IN (0, m.size_bytes)) AS consistent
      FROM members m JOIN transfer_lane_segments s ON s.queue_item_id = m.item_id
     WHERE m.lane IN ('EXPRESS','RESTORED','ORDINARY')
     LIMIT :segment_limit
), starts AS (
    SELECT queue_item_id, min(started_at) AS first_at, count(*) AS dispatches,
           bool_and(consistent) AS consistent,
           count(*) FILTER (WHERE bytes_transferred > 0) AS credits
      FROM segments GROUP BY queue_item_id
), measured AS (
    SELECT lane, size_bytes, dispatches, credits,
           CASE WHEN consistent AND first_at BETWEEN created_at AND transferred_at
                THEN extract(epoch FROM first_at - created_at) END AS wait_s
      FROM members LEFT JOIN starts ON queue_item_id = item_id
)
SELECT lane, count(*) AS files, sum(size_bytes) AS bytes,
       count(*) FILTER (WHERE size_bytes <= :direct) AS small_files,
       count(*) FILTER (WHERE dispatches > 1) AS redispatched_files,
       count(*) FILTER (WHERE credits > 1) AS multiple_credit_files,
       count(*) FILTER (WHERE size_bytes > 0 AND coalesce(credits, 0) = 0) AS missing_credit_files,
       count(wait_s) AS wait_samples, min(wait_s) AS min_wait_s,
       percentile_disc(0.95) WITHIN GROUP (ORDER BY wait_s) AS p95_wait_s,
       max(wait_s) AS max_wait_s, (SELECT count(*) FROM segments) AS segment_count
  FROM measured GROUP BY lane ORDER BY lane
""")


def _read(engine, start, end, query, measurement):
    seconds = (end - start).total_seconds()
    if not 0 < seconds <= 3600 or engine.dialect.name != 'postgresql':
        raise ValueError('Expected a PostgreSQL window of at most one hour')
    with Session(engine) as session:
        session.execute(text('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY'))
        bound_pilot_reads(session, ordered_joins=True)
        captured = session.scalar(text('SELECT statement_timestamp()'))
        if end > captured:
            raise ValueError('Window has not ended')
        rows = session.execute(query, dict(
            start=start, end=end, direct=DIRECT_SHA_LIMIT,
            object_limit=MAX_OBJECTS + 1, segment_limit=MAX_SEGMENTS + 1,
        )).mappings().all()
    report = dict(start=start.isoformat(), end=end.isoformat(), captured_at=captured.isoformat(),
                  pilot_authorized=False, measurement=measurement, lanes={}, excluded={})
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
    report, rows, seconds = _read(engine, start, end, DISPATCHES, 'LOCAL_DISPATCH_INTERVALS')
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
    incomplete = any(group['busy_seconds'] is None for group in report['lanes'].values())
    status = 'PARTIAL' if incomplete or report['excluded'] else 'OBSERVED' if rows else 'EMPTY'
    return dict(report, status=status)


def run():
    from app.main import engine
    from app.runtime_context import RAIJIN_BUILD_REVISION, boot_identity

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--start', required=True, help='Inclusive ISO timestamp with time zone.')
    parser.add_argument('--end', required=True, help='Exclusive ISO timestamp with time zone.')
    parser.add_argument('--dispatches', action='store_true',
                        help='Measure worker intervals and first dispatch waits instead of completions.')
    args = parser.parse_args()
    try:
        reader = measure_dispatches if args.dispatches else measure
        report = reader(engine, stamp(args.start), stamp(args.end))
    except (SQLAlchemyError, ValueError, OverflowError):
        parser.exit(2, 'Delivery measurement unavailable. Check the interval or try a shorter window.\n')
    report.update(build_revision=RAIJIN_BUILD_REVISION, boot_id=boot_identity())
    print(json.dumps(report))
    return 0 if report['status'] == 'OBSERVED' else 1


if __name__ == '__main__':
    raise SystemExit(run())
