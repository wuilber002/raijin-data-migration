-- One incremental discovery batch; only aggregate evidence, no object keys.
\if :{?job_id}
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout = '3s';
SET LOCAL lock_timeout = '250ms';
WITH batch AS MATERIALIZED (
    SELECT b.job_id, b.configuration_id, b.revision, b.state, b.cursor IS NOT NULL AS has_cursor,
           CASE WHEN b.cursor IS NOT NULL THEN
               encode(sha256(convert_to(b.cursor, 'UTF8')), 'hex') END AS cursor_fingerprint,
           j.state AS discovery_state, j.attempts AS discovery_attempts,
           j.checkpoint_pages_completed, j.checkpoint_objects_observed, j.checkpoint_bytes_observed,
           coalesce(j.lease_expires_at > now(), false) AS active_discovery_lease,
           -- The current summary belongs to the configuration. It can
           -- legitimately point to a newer listing than this parked batch.
           CASE WHEN j.id IS NOT NULL AND p.configuration_id IS NOT NULL THEN
               encode(sha256(convert_to(jsonb_build_array(
                   b.request_id, b.excluded_count, j.source_id, j.mode, j.checkpoint_prefix,
                   p.job_id, p.preview_job_id, p.choice, p.historical_objects, p.historical_bytes,
                   p.admitted_objects, p.admitted_bytes
               )::text, 'UTF8')), 'hex') END AS discovery_scope_fingerprint,
           c.revision AS current_configuration_revision, c.source_id,
           CASE WHEN project.id IS NOT NULL THEN
               encode(sha256(convert_to(jsonb_build_array(
                   s.id, s.status = 'PAUSED', extract(epoch FROM s.archived_at),
                   s.continuous_transfer_drain_requested, extract(epoch FROM s.continuous_transfer_drain_requested_at),
                   project.id, project.status = 'PAUSED', extract(epoch FROM project.archived_at),
                   project.continuous_transfer_drain_requested, extract(epoch FROM project.continuous_transfer_drain_requested_at)
               )::text, 'UTF8')), 'hex') END AS owner_holds_fingerprint,
           CASE WHEN c.id IS NOT NULL AND s.id IS NOT NULL THEN
               encode(sha256(convert_to(jsonb_build_array(
                   c.source_id, c.mode, c.revision, c.parameters_json::jsonb,
                   s.s3_bucket, s.s3_prefix, s.aws_region, s.destination_bucket, s.destination_prefix,
                   s.migration_project_id, s.aws_connection_id, s.aws_connection_region_id,
                   s.aws_endpoint_snapshot_json
               )::text, 'UTF8')), 'hex') END AS configuration_scope_fingerprint
    FROM incremental_discovery_batches b
    LEFT JOIN discovery_jobs j ON j.id = b.job_id
    LEFT JOIN incremental_pipeline_summaries p ON p.configuration_id = b.configuration_id
    LEFT JOIN wave_creation_configurations c ON c.id = b.configuration_id
    LEFT JOIN sources s ON s.id = c.source_id
    LEFT JOIN migration_projects project ON project.id = s.migration_project_id
    WHERE b.job_id = :'job_id'::bigint
), staged_items AS MATERIALIZED (
    SELECT i.object_key, i.etag, i.last_modified, i.size_bytes, i.storage_class, i.state
    FROM batch b CROSS JOIN LATERAL (
        SELECT object_key, etag, last_modified, size_bytes, storage_class, state
        FROM incremental_discovery_items
        WHERE job_id = b.job_id ORDER BY object_key LIMIT 10001
    ) i
), run_links AS MATERIALIZED (
    SELECT r.run_id, r.priority, b.configuration_id, b.source_id
    FROM incremental_batch_runs r JOIN batch b USING (job_id)
    ORDER BY r.run_id LIMIT 513
), runs AS MATERIALIZED (
    -- Keep broken links visible. A paused run is valid evidence, but its
    -- hold and the child selection must survive the change of build.
    SELECT l.run_id, l.priority,
           (l.priority = 0 AND o.configuration_id = l.configuration_id
            AND d.source_id = l.source_id AND c.source_id = l.source_id
            AND c.mode = 'incremental-batch' AND c.parameters_json <> ''
            AND d.selection_storage_class = 'STANDARD') IS TRUE AS owned,
           CASE WHEN octet_length(c.parameters_json) <= 131072
                     AND char_length(left(c.parameters_json, 32769)) <= 32768 THEN
               encode(sha256(convert_to(jsonb_build_array(
                   o.configuration_id, d.source_id, d.status, d.planner_version,
                   d.selection_prefix, d.selection_storage_class, d.scheduled_restores,
                   d.target_max_bytes, d.max_objects, d.target_transfer_seconds,
                   d.restore_safety_seconds, d.restore_horizon_waves, d.restore_days,
                   d.restore_tier, d.transfer_strategy, d.discovery_generation,
                   d.next_sequence, d.queue_position, d.restore_validation_wave_id,
                   extract(epoch FROM d.completed_at), extract(epoch FROM d.generation_completed_at),
                   c.id, c.source_id, c.mode, c.revision, c.parameters_json
               )::text, 'UTF8')), 'hex') END AS run_fingerprint
    FROM run_links l
    LEFT JOIN incremental_run_owners o ON o.run_id = l.run_id
    LEFT JOIN dynamic_pipeline_runs d ON d.id = l.run_id
    LEFT JOIN wave_creation_configurations c ON c.pipeline_run_id = l.run_id
), batch_waves AS MATERIALIZED (
    SELECT w.id, w.pipeline_run_id, w.creation_configuration_id, w.source_id, w.status,
           w.restore_reapproval_required,
           w.batch_job_id IS NOT NULL AS aws_job, p.priority,
           jsonb_build_array(w.source_id, p.source_id, p.pipeline_run_id, p.configuration_id,
                             p.revision, p.prefix, p.bucket, p.destination, p.route) AS frozen_scope
    FROM runs r JOIN waves w ON w.pipeline_run_id = r.run_id
    LEFT JOIN transfer_wave_priorities p ON p.wave_id = w.id
    ORDER BY w.id LIMIT 513
), pause_markers AS MATERIALIZED (
    -- Same source, wave and ordering as the resume handler. A historical
    -- pause followed by resume must not mask a missing current marker.
    SELECT w.id AS wave_id, marker.id, marker.kind, extract(epoch FROM marker.created_at) AS recorded
    FROM batch_waves w CROSS JOIN LATERAL (
        SELECT e.id, e.kind, e.created_at
        FROM events e WHERE e.wave_id = w.id AND e.source_id = w.source_id
            AND e.kind IN ('EXPRESS_PAUSED_RESTORE_SCHEDULED', 'EXPRESS_PAUSED_TRANSFER_DRAINING',
                           'EXPRESS_PAUSED_RESTORED', 'EXPRESS_PAUSED_TRANSFERRING', 'EXPRESS_WAVE_RESUMED')
        ORDER BY e.id DESC LIMIT 1
    ) marker
    WHERE w.status = 'PAUSED'
), members AS MATERIALIZED (
    -- A materialized file can still be waiting for Sei, without a queue row.
    SELECT i.id, (o.restore_attempt_id IS NOT NULL OR o.restore_requested_at IS NOT NULL
                  OR o.restore_expires_at IS NOT NULL) AS restore_link,
        encode(sha256(convert_to(jsonb_build_array(
        i.id, i.pipeline_run_id, i.sequence, i.wave_id, i.object_id,
        o.id, o.source_id, o.wave_id, o.state, o.object_key, o.destination_object_key,
        o.version_id, o.etag, extract(epoch FROM o.last_modified), o.size_bytes,
        o.storage_class, o.is_current_revision, o.archive_status,
        extract(epoch FROM o.restore_requested_at), extract(epoch FROM o.restore_expires_at)
    )::text, 'UTF8')), 'hex') AS member_digest
    FROM runs r CROSS JOIN LATERAL (
        SELECT id, pipeline_run_id, sequence, wave_id, object_id
        FROM import_pipeline_items WHERE pipeline_run_id = r.run_id OFFSET 0
    ) i LEFT JOIN objects o ON o.id = i.object_id
    LIMIT 10001
), preparation_tasks AS MATERIALIZED (
    SELECT t.id, t.kind, t.state, t.attempts, t.failure_count, t.wave_id,
           extract(epoch FROM t.available_at) AS available_at,
           p.task_id IS NOT NULL AS has_receipt, p.protocol, p.wave_id AS receipt_wave,
           encode(sha256(convert_to(left(p.context_json, 32768), 'UTF8')), 'hex') AS context_digest,
           encode(sha256(convert_to(left(p.progress_json, 32768), 'UTF8')), 'hex') AS progress_digest,
           length(left(p.context_json, 32769)) > 32768
               OR length(left(p.progress_json, 32769)) > 32768 AS over_limit
    FROM batch_waves w CROSS JOIN LATERAL (
        SELECT id, kind, state, attempts, failure_count, wave_id, available_at
        FROM tasks WHERE wave_id = w.id AND kind IN ('PREPARE_STANDARD', 'SUBMIT_BATCH_RESTORE', 'POLL_RESTORE')
        OFFSET 0
    ) t LEFT JOIN restore_submission_preparations p ON p.task_id = t.id
    LIMIT 1025
), lane AS MATERIALIZED (
    SELECT q.id, q.wave_id, q.object_id, q.state, q.size_bytes, q.attempts,
           q.project_id, q.source_id, q.priority_band, q.priority_score,
           -- Reasons and retry policies can outlive the last priority refresh.
           -- Keep raw text private, including malformed historical JSON.
           q.decision_reason, q.priority_details_json,
           q.dispatch_batch_id, q.lease_owner, q.lease_token, q.lease_expires_at,
           q.available_at, q.retry_at, q.restore_expires_at,
           (o.restore_attempt_id IS NOT NULL OR o.restore_requested_at IS NOT NULL
            OR o.restore_expires_at IS NOT NULL) AS restore_link,
           encode(sha256(convert_to(jsonb_build_array(
               o.source_id, o.wave_id, o.state, o.object_key, o.destination_object_key,
               o.version_id, o.etag, extract(epoch FROM o.last_modified),
               o.size_bytes, o.storage_class, o.is_current_revision
           )::text, 'UTF8')), 'hex') AS object_digest,
           q.transferred_at AS queue_transferred_at, o.transferred_at AS object_transferred_at,
           o.delivery_integrity_status, o.delivery_integrity_algorithm, o.delivery_integrity_checksum,
           o.delivery_integrity_verified_at, o.destination_checksum,
           o.source_checksum, o.checksum_algorithm, o.integrity_verified_at, o.integrity_error,
           o.multipart_upload_id, o.multipart_upload_marker, o.multipart_part_size,
           o.multipart_parts_json, o.transfer_progress_bytes,
           q.lease_token IS NOT NULL AND q.lease_expires_at > now() AS active_lease,
           coalesce(btrim(o.multipart_upload_id, E' \t\r\n'), '') <> '' AS checkpoint,
           o.transferred_at IS NOT NULL AS transfer_stamp
    FROM batch_waves w JOIN transfer_queue_items q ON q.wave_id = w.id
    JOIN objects o ON o.id = q.object_id
    ORDER BY q.id
    LIMIT 10001
), lane_objects AS MATERIALIZED (
    -- Retain orphaned working parts for comparison, but do not count them
    -- as recovery coverage without a parked upload.
    SELECT object_id, bool_or(checkpoint AND state IN
        ('AVAILABLE', 'READY', 'MULTIPART_RESUME', 'RETRY_WAIT')) AS parked
    FROM lane GROUP BY object_id
), unconfirmed_creates AS MATERIALIZED (
    -- A creation intent can predate both the upload ID and normalized parts.
    SELECT o.id, o.wave_id, o.multipart_upload_marker, o.multipart_updated_at,
           encode(sha256(convert_to(jsonb_build_array(
               o.source_id, o.wave_id, o.state, o.object_key, o.destination_object_key,
               o.version_id, o.etag, extract(epoch FROM o.last_modified),
               o.size_bytes, o.storage_class, o.is_current_revision
           )::text, 'UTF8')), 'hex') AS object_digest
    FROM batch_waves w JOIN objects o ON o.wave_id = w.id
    WHERE o.multipart_upload_marker IS NOT NULL AND o.multipart_upload_id IS NULL
    LIMIT 10001
), checkpoint_parts AS MATERIALIZED (
    SELECT p.object_id, p.part_number, p.size_bytes, p.etag, p.checksum_sha256, c.parked
    FROM lane_objects c CROSS JOIN LATERAL (
        SELECT object_id, part_number, size_bytes, etag, checksum_sha256
        FROM multipart_checkpoint_parts WHERE object_id = c.object_id
        OFFSET 0
    ) p
    LIMIT 20001
), dispatch_history AS MATERIALIZED (
    SELECT d.id, d.wave_id, d.queue_item_id, d.reason, d.observed_at
    FROM batch_waves w CROSS JOIN LATERAL (
        SELECT id, wave_id, queue_item_id, reason, observed_at
        FROM express_dispatch_decisions WHERE wave_id = w.id
        OFFSET 0
    ) d
    LIMIT 20001
), schema_receipts AS MATERIALIZED (
    SELECT version, description, checksum
    FROM raijin_schema_revisions
    ORDER BY version DESC LIMIT 513
), lane_fence AS MATERIALIZED (
    -- The reservation is global. Include it even when it belongs to a
    -- different batch: losing it could unblock this batch after rollback.
    SELECT EXISTS (SELECT 1 FROM lane WHERE id = r.item_id) AS in_batch,
           encode(sha256(convert_to(to_jsonb(r)::text, 'UTF8')), 'hex') AS grant_digest,
           c.token IS NOT NULL AS has_commit_intent,
           encode(sha256(convert_to(to_jsonb(c)::text, 'UTF8')), 'hex') AS commit_digest,
           (SELECT jsonb_agg(encode(sha256(convert_to(to_jsonb(p)::text, 'UTF8')), 'hex')
                    ORDER BY p.part_number)
            FROM (SELECT * FROM express_multipart_part_requests
                  WHERE token = r.token ORDER BY part_number LIMIT 5) p) AS request_digests
    FROM express_multipart_window_reservations r
    LEFT JOIN express_multipart_commit_intents c ON c.token = r.token
    WHERE r.id = 1
), bounds AS (
    SELECT (SELECT count(*) FROM runs) > 512
        OR EXISTS (SELECT 1 FROM runs WHERE owned AND run_fingerprint IS NULL)
        OR (SELECT count(*) FROM staged_items) > 10000
        OR (SELECT count(*) FROM batch_waves) > 512
        OR (SELECT count(*) FROM members) > 10000
        OR (SELECT count(*) FROM preparation_tasks) > 1024
        OR EXISTS (SELECT 1 FROM preparation_tasks WHERE over_limit)
        OR (SELECT count(*) FROM lane) > 10000
        -- Bound the combined variable-length receipt and retry payload
        -- before hashing. Never report a matching pair of truncated values.
        OR (SELECT coalesce(sum(coalesce(octet_length(multipart_parts_json), 0)::bigint
                    + coalesce(octet_length(priority_details_json), 0)
                    + coalesce(octet_length(decision_reason), 0)
                    + coalesce(octet_length(integrity_error), 0)), 0) FROM lane) > 67108864
        OR (SELECT count(*) FROM checkpoint_parts) > 20000
        OR (SELECT count(*) FROM unconfirmed_creates) > 10000
        OR (SELECT count(*) FROM dispatch_history) > 20000
        OR coalesce((SELECT jsonb_array_length(request_digests) > 4 FROM lane_fence), false)
        OR (SELECT count(*) FROM schema_receipts) > 512 AS truncated
)
SELECT to_char(now() AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.US"+00:00"') AS captured_at,
       15 AS evidence_format,
       b.owner_holds_fingerprint,
       CASE WHEN settings.id IS NOT NULL THEN
           encode(sha256(convert_to(jsonb_build_array(
               settings.continuous_transfer_drain_requested,
               extract(epoch FROM settings.continuous_transfer_drain_requested_at)
           )::text, 'UTF8')), 'hex') END AS global_drain_fingerprint,
       CASE WHEN NOT x.truncated AND b.job_id IS NOT NULL THEN (
           SELECT count(*) FROM pause_markers WHERE kind <> 'EXPRESS_WAVE_RESUMED'
       ) END AS operator_pauses,
       CASE WHEN NOT x.truncated AND b.job_id IS NOT NULL THEN
           NOT EXISTS (SELECT 1 FROM runs WHERE NOT owned)
           AND (b.state <> 'ADMITTED' OR EXISTS (SELECT 1 FROM runs))
       END AS run_ownership_verified,
       -- These grants are global. Expiry, a changed boot or maintenance
       -- alone is not explicit revocation. Never export a proposal.
       p.proposal IS NULL AS preparation_off,
       (d.id IS NULL OR (d.revoked_at IS NOT NULL
                         AND d.revoked_at BETWEEN d.issued_at AND now())) AS dispatch_off,
       encode(sha256(convert_to(jsonb_build_array(
           p.revision, p.source_id, p.build, p.fingerprint, extract(epoch FROM p.expires_at),
           d.revision, d.source_id, d.job_id, d.fingerprint, d.candidate, d.build, d.boot,
           d.generation, extract(epoch FROM d.issued_at), extract(epoch FROM d.expires_at),
           extract(epoch FROM d.revoked_at)
       )::text, 'UTF8')), 'hex') AS authorization_fingerprint,
       :'job_id'::bigint AS requested_job_id,
       b.job_id, b.configuration_id, b.revision, b.state, b.has_cursor,
       b.cursor_fingerprint, b.discovery_scope_fingerprint, b.discovery_state, b.discovery_attempts,
       b.current_configuration_revision, b.configuration_scope_fingerprint,
       b.checkpoint_pages_completed, b.checkpoint_objects_observed, b.checkpoint_bytes_observed,
       CASE WHEN b.discovery_state IS NOT NULL THEN b.active_discovery_lease END AS active_discovery_lease,
       m.active AS maintenance_active, m.state AS maintenance_state, m.generation,
       m.execution_id AS maintenance_execution_id,
       m.target_revision AS maintenance_target_revision,
       (SELECT max(version) FROM schema_receipts) AS schema_revision,
       CASE WHEN NOT x.truncated THEN (
           SELECT encode(sha256(convert_to(jsonb_agg(jsonb_build_array(
               version, description, checksum
           ) ORDER BY version)::text, 'UTF8')), 'hex')
           FROM schema_receipts
       ) END AS schema_lineage_fingerprint,
       workers.revision AS worker_revision,
       CASE WHEN m.active THEN (
           workers.revision IS NOT NULL
           AND r.state = m.state AND r.generation = m.generation
           AND r.target_revision = m.target_revision AND r.ended_at IS NULL
           AND (m.state <> 'PAUSED_AFTER_UPDATE' OR workers.revision = m.target_revision)
           AND NOT EXISTS (SELECT 1 FROM maintenance_operations)
           AND NOT EXISTS (SELECT 1 FROM tasks WHERE state = 'RUNNING')
           AND NOT EXISTS (SELECT 1 FROM transfer_queue_items WHERE state = 'LEASED')
           AND NOT EXISTS (SELECT 1 FROM discovery_jobs WHERE state = 'RUNNING')
       ) END AS maintenance_workers_held,
       CASE WHEN m.state = 'PAUSED_AFTER_UPDATE' THEN coalesce(
           r.update_result_json::jsonb->>'state' = 'SUCCEEDED'
           AND r.update_result_json::jsonb->>'current_revision' = m.target_revision
           AND r.state = m.state AND r.generation = m.generation, false)
       END AS expected_update_succeeded,
       x.truncated,
       CASE WHEN NOT x.truncated AND b.job_id IS NOT NULL THEN (
           SELECT jsonb_build_object('items', count(*), 'fingerprint',
               encode(sha256(decode(coalesce(string_agg(
                   encode(sha256(convert_to(jsonb_build_array(
                       object_key, etag, extract(epoch FROM last_modified),
                       size_bytes, storage_class, state
                   )::text, 'UTF8')), 'hex'), '' ORDER BY object_key), ''), 'hex')), 'hex'))
           FROM staged_items
       ) END AS staged_discovery,
       CASE WHEN NOT x.truncated AND b.job_id IS NOT NULL THEN
           (SELECT count(*) FROM batch_waves) END AS waves,
       CASE WHEN NOT x.truncated AND b.job_id IS NOT NULL THEN
           (SELECT count(*) FROM batch_waves WHERE priority IS DISTINCT FROM 0) END AS non_p0_waves,
       CASE WHEN NOT x.truncated AND b.job_id IS NOT NULL THEN
           (SELECT count(*) FROM lane WHERE active_lease) END AS active_transfer_leases,
       CASE WHEN NOT x.truncated AND b.job_id IS NOT NULL THEN (
           SELECT encode(sha256(convert_to(jsonb_build_array(
               (SELECT jsonb_agg(jsonb_build_array(run_id, priority, run_fingerprint) ORDER BY run_id) FROM runs),
               (SELECT jsonb_agg(jsonb_build_array(id, pipeline_run_id, creation_configuration_id,
                                                   status, restore_reapproval_required, priority, frozen_scope)
                                 ORDER BY id) FROM batch_waves),
               (SELECT jsonb_agg(jsonb_build_array(wave_id, id, kind, recorded)
                                 ORDER BY wave_id) FROM pause_markers)
           )::text, 'UTF8')), 'hex')
       ) END AS wave_membership_fingerprint,
       CASE WHEN NOT x.truncated AND b.job_id IS NOT NULL THEN (
           SELECT jsonb_build_object('items', count(*), 'fingerprint',
               encode(sha256(decode(coalesce(string_agg(member_digest, '' ORDER BY id), ''), 'hex')), 'hex'))
           FROM members
       ) END AS import_membership,
       CASE WHEN NOT x.truncated AND b.job_id IS NOT NULL THEN (
           SELECT jsonb_build_object('tasks', count(*), 'receipts', count(*) FILTER (WHERE has_receipt),
               'fingerprint', encode(sha256(convert_to(coalesce(jsonb_agg(jsonb_build_array(
                   id, wave_id, kind, state, attempts, failure_count, available_at,
                   receipt_wave, protocol, context_digest, progress_digest
               ) ORDER BY id), '[]'::jsonb)::text, 'UTF8')), 'hex'))
           FROM preparation_tasks
       ) END AS sei_preparation,
       CASE WHEN NOT x.truncated AND b.job_id IS NOT NULL THEN (
           SELECT encode(sha256(convert_to(coalesce(jsonb_agg(jsonb_build_array(
               id, wave_id, object_id, state, size_bytes, attempts,
               project_id, source_id, priority_band, priority_score, object_digest,
               encode(sha256(convert_to(priority_details_json, 'UTF8')), 'hex'),
               encode(sha256(convert_to(decision_reason, 'UTF8')), 'hex'),
               dispatch_batch_id, lease_owner, lease_token, extract(epoch FROM lease_expires_at),
               extract(epoch FROM available_at), extract(epoch FROM retry_at), extract(epoch FROM restore_expires_at),
               extract(epoch FROM queue_transferred_at), extract(epoch FROM object_transferred_at),
               delivery_integrity_status, delivery_integrity_algorithm, delivery_integrity_checksum,
               extract(epoch FROM delivery_integrity_verified_at), destination_checksum,
               source_checksum, checksum_algorithm, extract(epoch FROM integrity_verified_at),
               encode(sha256(convert_to(integrity_error, 'UTF8')), 'hex')
           ) ORDER BY id), '[]'::jsonb)::text, 'UTF8')), 'hex')
           FROM lane
       ) END AS queue_membership_fingerprint,
       CASE WHEN NOT x.truncated AND b.job_id IS NOT NULL THEN (
           SELECT jsonb_build_object('records', count(*), 'fingerprint',
               encode(sha256(convert_to(coalesce(jsonb_agg(jsonb_build_array(
                   id, wave_id, queue_item_id, reason, extract(epoch FROM observed_at)
               ) ORDER BY id), '[]'::jsonb)::text, 'UTF8')), 'hex'))
           FROM dispatch_history
       ) END AS decision_history,
       CASE WHEN NOT x.truncated AND b.job_id IS NOT NULL THEN
           (SELECT EXISTS (SELECT 1 FROM batch_waves w JOIN restore_attempts a ON a.wave_id = w.id)
                OR EXISTS (SELECT 1 FROM preparation_tasks WHERE kind IN ('SUBMIT_BATCH_RESTORE', 'POLL_RESTORE'))
                OR EXISTS (SELECT 1 FROM members WHERE restore_link)
                OR EXISTS (SELECT 1 FROM lane WHERE restore_link OR restore_expires_at IS NOT NULL)
                OR EXISTS (SELECT 1 FROM batch_waves WHERE aws_job)) END AS aws_restore_evidence,
       CASE WHEN NOT x.truncated AND b.job_id IS NOT NULL THEN (
           SELECT coalesce(jsonb_object_agg(state, metrics), '{}'::jsonb)
           FROM (
               SELECT state, jsonb_build_object('items', count(*), 'bytes', sum(size_bytes),
                   'attempts', sum(attempts), 'checkpoints', count(*) FILTER (WHERE checkpoint),
                   'transfer_stamps', count(*) FILTER (WHERE transfer_stamp)) AS metrics
               FROM lane GROUP BY state
           ) by_state
       ) END AS queue,
       CASE WHEN NOT x.truncated AND b.job_id IS NOT NULL THEN (
           SELECT jsonb_build_object(
               'parts', count(*),
               'parked_parts', count(*) FILTER (WHERE parked),
               'parts_fingerprint', encode(sha256(decode(coalesce(string_agg(
                   encode(sha256(convert_to(jsonb_build_array(
                       object_id, part_number, size_bytes, etag, checksum_sha256
                   )::text, 'UTF8')), 'hex'),
                   '' ORDER BY object_id, part_number), ''), 'hex')), 'hex')
           )
           FROM checkpoint_parts
       ) END AS multipart_parts,
       CASE WHEN NOT x.truncated AND b.job_id IS NOT NULL THEN coalesce((
           SELECT jsonb_build_object('reserved', true, 'in_batch', in_batch,
               'commit_intent', has_commit_intent, 'part_requests', coalesce(jsonb_array_length(request_digests), 0),
               'fingerprint', encode(sha256(convert_to(jsonb_build_array(
                   grant_digest, commit_digest, request_digests
               )::text, 'UTF8')), 'hex'))
           FROM lane_fence
       ), jsonb_build_object('reserved', false, 'in_batch', false, 'commit_intent', false, 'part_requests', 0,
                            'fingerprint', encode(sha256(''::bytea), 'hex'))) END AS express_lane_fence,
       CASE WHEN NOT x.truncated AND b.job_id IS NOT NULL THEN (
           SELECT encode(sha256(decode(coalesce(string_agg(
               encode(sha256(convert_to(jsonb_build_array(
                   -- Commit retires the upload ID but leaves Deep Audit receipts.
                   id, object_id, object_digest, multipart_upload_id, multipart_upload_marker,
                   multipart_part_size, encode(sha256(convert_to(multipart_parts_json, 'UTF8')), 'hex'),
                   transfer_progress_bytes
               )::text, 'UTF8')), 'hex'),
               '' ORDER BY id), ''), 'hex')), 'hex')
           FROM lane
       ) END AS multipart_uploads_fingerprint,
       CASE WHEN NOT x.truncated AND b.job_id IS NOT NULL THEN (
           SELECT jsonb_build_object('items', count(*), 'fingerprint',
               encode(sha256(convert_to(coalesce(jsonb_agg(jsonb_build_array(
                   id, wave_id, object_digest, multipart_upload_marker, extract(epoch FROM multipart_updated_at)
               ) ORDER BY id), '[]'::jsonb)::text, 'UTF8')), 'hex'))
           FROM unconfirmed_creates
       ) END AS unconfirmed_creates
FROM bounds x LEFT JOIN batch b ON true
LEFT JOIN runtime_settings settings ON settings.id = 1
LEFT JOIN express_preparation_control p ON p.id = 1
LEFT JOIN express_dispatch_control d ON d.id = 1
LEFT JOIN maintenance_control m ON m.id = 1
LEFT JOIN maintenance_runs r ON r.id = m.execution_id
-- One row per component (primary key). Match the 30-second Express
-- recovery fence. A hold can precede QUIESCENT but not the run itself.
LEFT JOIN LATERAL (
    SELECT min(w.revision) AS revision
    FROM maintenance_participants w
    WHERE w.component IN ('raikou-shin', 'raikou-sei', 'raikou-ko',
                          'raikou-kai', 'raiju', 'raikou-kei')
      AND w.protocol = 1 AND w.generation = m.generation AND w.state = 'HELD'
      AND w.last_seen_at BETWEEN now() - interval '30 seconds' AND now()
      AND w.last_seen_at >= r.created_at
      AND (m.state <> 'PAUSED_AFTER_UPDATE' OR w.last_seen_at >= m.updated_at)
      AND w.revision ~ '^[0-9a-f]{40}$'
    HAVING count(*) = 6 AND count(DISTINCT w.revision) = 1
) workers ON true;
COMMIT;
\else
\echo 'Usage: psql -v job_id=ID -f inspect-express-rollback.sql'
\endif
