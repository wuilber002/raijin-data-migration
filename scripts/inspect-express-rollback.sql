-- One incremental discovery batch; only aggregate evidence, no object keys.
\if :{?job_id}
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout = '3s';
SET LOCAL lock_timeout = '250ms';
WITH batch AS MATERIALIZED (
    SELECT job_id, configuration_id, revision, state, cursor IS NOT NULL AS has_cursor
    FROM incremental_discovery_batches
    WHERE job_id = :'job_id'::bigint
), runs AS MATERIALIZED (
    SELECT r.run_id FROM incremental_batch_runs r JOIN batch b USING (job_id)
    ORDER BY r.run_id LIMIT 513
), batch_waves AS MATERIALIZED (
    SELECT w.id, w.batch_job_id IS NOT NULL AS aws_job, p.priority
    FROM runs r JOIN waves w ON w.pipeline_run_id = r.run_id
    LEFT JOIN transfer_wave_priorities p ON p.wave_id = w.id
    ORDER BY w.id LIMIT 513
), lane AS MATERIALIZED (
    SELECT q.id, q.state, q.size_bytes, q.attempts, o.multipart_upload_id IS NOT NULL AS checkpoint,
           o.transferred_at IS NOT NULL AS transfer_stamp
    FROM batch_waves w JOIN transfer_queue_items q ON q.wave_id = w.id
    JOIN objects o ON o.id = q.object_id
    ORDER BY q.id
    LIMIT 10001
), bounds AS (
    SELECT (SELECT count(*) FROM runs) > 512
        OR (SELECT count(*) FROM batch_waves) > 512
        OR (SELECT count(*) FROM lane) > 10000 AS truncated
)
SELECT now() AS captured_at, :'job_id'::bigint AS requested_job_id,
       b.job_id, b.configuration_id, b.revision, b.state, b.has_cursor,
       m.active AS maintenance_active, m.state AS maintenance_state, m.generation,
       x.truncated,
       CASE WHEN NOT x.truncated AND b.job_id IS NOT NULL THEN
           (SELECT count(*) FROM batch_waves) END AS waves,
       CASE WHEN NOT x.truncated AND b.job_id IS NOT NULL THEN
           (SELECT count(*) FROM batch_waves WHERE priority IS DISTINCT FROM 0) END AS non_p0_waves,
       CASE WHEN NOT x.truncated AND b.job_id IS NOT NULL THEN
           (SELECT EXISTS (SELECT 1 FROM batch_waves w JOIN restore_attempts a ON a.wave_id = w.id)
                OR EXISTS (SELECT 1 FROM batch_waves WHERE aws_job)) END AS aws_restore_evidence,
       CASE WHEN NOT x.truncated AND b.job_id IS NOT NULL THEN (
           SELECT coalesce(jsonb_object_agg(state, metrics), '{}'::jsonb)
           FROM (
               SELECT state, jsonb_build_object('items', count(*), 'bytes', sum(size_bytes),
                   'attempts', sum(attempts), 'checkpoints', count(*) FILTER (WHERE checkpoint),
                   'transfer_stamps', count(*) FILTER (WHERE transfer_stamp)) AS metrics
               FROM lane GROUP BY state
           ) by_state
       ) END AS queue
FROM bounds x LEFT JOIN batch b ON true
LEFT JOIN maintenance_control m ON m.id = 1;
COMMIT;
\else
\echo 'Usage: psql -v job_id=ID -f inspect-express-rollback.sql'
\endif
