-- Diagnostic only: no provider calls, no tokens, no release recommendation.
\set ON_ERROR_STOP on
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout = '3s';
SET LOCAL lock_timeout = '250ms';

SELECT to_regclass('express_multipart_window_reservations') IS NOT NULL AS window_installed \gset
\if :window_installed
SELECT CASE
           WHEN r.id IS NULL THEN 'NO_RESERVATION'
           WHEN r.valid_until <= now() THEN 'EXPIRED_STILL_RESERVED'
           ELSE 'RESERVED'
       END AS reservation_state,
       r.item_id AS queue_item_id, q.wave_id, r.part_count, r.reserved_bytes,
       r.valid_until, q.state AS queue_state,
       coalesce(q.state = 'LEASED' AND q.lease_token = r.lease_token, false) AS original_lease_attached,
       coalesce(q.lease_expires_at > now(), false) AS current_lease_in_time,
       o.multipart_upload_id IS NOT NULL AS has_upload_checkpoint,
       o.transfer_progress_bytes AS local_progress_bytes,
       o.state AS object_state,
       o.delivery_integrity_status AS local_delivery_status,
       false AS remote_settlement_verified
FROM (VALUES (1)) AS lane(id)
LEFT JOIN express_multipart_window_reservations r USING (id)
LEFT JOIN transfer_queue_items q ON q.id = r.item_id
LEFT JOIN objects o ON o.id = q.object_id;
SELECT to_regclass('express_multipart_part_requests') IS NOT NULL
   AND to_regclass('express_multipart_commit_intents') IS NOT NULL
   AND to_regclass('multipart_checkpoint_parts') IS NOT NULL AS trace_installed \gset
\if :trace_installed
-- Local shape only. Four requests are allowed; a fifth detects overflow.
-- A checkpoint matches a part number, not a specific SDK attempt.
SELECT r.item_id AS queue_item_id,
       CASE
           WHEN c.token IS NOT NULL AND (r.part_count <> 0 OR r.reserved_bytes <> 0 OR t.n > 0)
               THEN 'MIXED_COMMIT_AND_PARTS'
           WHEN r.part_count = 0 AND r.reserved_bytes = 0 AND t.n = 0
               THEN 'NO_PART_BATCH'
           WHEN t.n > 4 OR r.part_count > 4 THEN 'PART_LIMIT_EXCEEDED'
           WHEN t.n < r.part_count THEN 'MISSING_REQUESTS'
           WHEN t.n > r.part_count THEN 'EXTRA_REQUESTS'
           WHEN t.distinct_ids <> t.n OR t.bytes IS DISTINCT FROM r.reserved_bytes
               OR (q.source_id, q.wave_id, q.size_bytes) IS DISTINCT FROM (o.source_id, o.wave_id, o.size_bytes)
               OR t.matching_parts IS NOT TRUE OR t.invalid_checkpoint THEN 'LOCAL_CONFLICT'
           ELSE 'LOCAL_SHAPE_MATCH'
       END AS part_trace_state,
       t.n AS sampled_requests,
       t.checkpoints AS sampled_local_checkpoints,
       coalesce(t.missing, ARRAY[]::integer[]) AS sampled_parts_without_checkpoint,
       false AS remote_settlement_verified
FROM express_multipart_window_reservations r
LEFT JOIN express_multipart_commit_intents c ON c.token = r.token
LEFT JOIN transfer_queue_items q ON q.id = r.item_id
LEFT JOIN objects o ON o.id = q.object_id
CROSS JOIN LATERAL (
    SELECT count(*) AS n, sum(p.size_bytes) AS bytes,
           count(DISTINCT nullif(btrim(p.client_request_id, E' \t\r\n'), '')) AS distinct_ids,
           bool_and(o.multipart_upload_id IS NOT NULL AND p.upload_id = o.multipart_upload_id
                    AND btrim(p.upload_id, E' \t\r\n') <> ''
                    AND o.multipart_part_size IS NOT NULL AND o.multipart_part_size > 0
                    AND p.size_bytes = least(o.multipart_part_size,
                        o.size_bytes - (p.part_number - 1) * o.multipart_part_size::bigint)) AS matching_parts,
           count(k.part_number) AS checkpoints,
           bool_or(k.part_number IS NOT NULL AND (k.size_bytes <> p.size_bytes
                   OR btrim(k.etag, E' \t\r\n') = ''
                   OR length(k.checksum_sha256) <> 44
                   OR k.checksum_sha256 !~ '^[A-Za-z0-9+/]{42}[AEIMQUYcgkosw048]=$')) AS invalid_checkpoint,
           array_agg(p.part_number ORDER BY p.part_number) FILTER (WHERE k.part_number IS NULL) AS missing
    FROM (SELECT part_number, size_bytes, upload_id, client_request_id
          FROM express_multipart_part_requests WHERE token = r.token
          ORDER BY part_number LIMIT 5) p
    LEFT JOIN multipart_checkpoint_parts k ON k.object_id = o.id AND k.part_number = p.part_number
) t
WHERE r.id = 1;
\if :{?include_support_request_ids}
\if :include_support_request_ids
-- Explicit support-only output. Never collect this in a diagnostic bundle.
SELECT r.item_id AS queue_item_id, p.part_number, p.size_bytes, p.client_request_id, p.upload_id
FROM express_multipart_window_reservations r
JOIN express_multipart_part_requests p ON p.token = r.token
WHERE r.id = 1
ORDER BY p.part_number LIMIT 5;
\endif
\endif
\else
SELECT 'TRACE_SCHEMA_NOT_INSTALLED' AS part_trace_state;
\endif
\else
SELECT 'SCHEMA_NOT_INSTALLED' AS reservation_state;
\endif
\if :{?queue_item_id}
SELECT EXISTS (
    SELECT 1 FROM pg_attribute
    WHERE attrelid = to_regclass('objects') AND attname = 'multipart_upload_marker'
      AND attnum > 0 AND NOT attisdropped
) AND to_regclass('multipart_checkpoint_parts') IS NOT NULL AS create_marker_installed \gset
\if :create_marker_installed
-- Requested item only. A create hold can exist without a lane reservation.
SELECT q.id AS queue_item_id, q.wave_id, q.state AS queue_state,
       CASE WHEN o.id IS NULL THEN 'OBJECT_NOT_FOUND'
            WHEN o.multipart_upload_marker IS NOT NULL AND o.multipart_upload_id IS NULL
                THEN 'EXPRESS_CREATE_UNCONFIRMED'
            ELSE 'NO_UNCONFIRMED_CREATE_MARKER'
       END AS creation_state,
       CASE WHEN o.id IS NULL THEN 'OBJECT_NOT_FOUND'
            WHEN (q.source_id, q.wave_id, q.size_bytes) IS DISTINCT FROM
                 (o.source_id, o.wave_id, o.size_bytes) THEN 'QUEUE_OBJECT_MISMATCH'
            -- Completed multipart copies retain the part width and audit JSON.
            WHEN o.multipart_upload_id IS NULL AND o.multipart_upload_marker IS NULL
                 AND q.state = 'TRANSFERRED' AND o.state IN ('TRANSFERRED', 'VERIFIED')
                 AND q.transferred_at IS NOT NULL AND o.transferred_at IS NOT NULL
                 AND o.delivery_integrity_algorithm = 'SHA256_MULTIPART'
                 AND o.delivery_integrity_status = 'OCI_ACCEPTED'
                 AND NOT EXISTS (SELECT 1 FROM multipart_checkpoint_parts k WHERE k.object_id = o.id)
                THEN CASE WHEN o.delivery_integrity_verified_at <= o.transferred_at
                           AND length(o.delivery_integrity_checksum) = 44
                           AND o.delivery_integrity_checksum ~ '^[A-Za-z0-9+/]{42}[AEIMQUYcgkosw048]=$'
                          THEN 'LOCAL_DELIVERY_RECORDED' ELSE 'INCOMPLETE_DELIVERY_RECEIPT' END
            WHEN o.multipart_upload_id IS NULL AND o.multipart_upload_marker IS NULL
                 AND (o.transfer_progress_bytes IS DISTINCT FROM 0
                      OR o.multipart_part_size IS NOT NULL OR o.multipart_parts_json IS DISTINCT FROM '{}'
                      OR EXISTS (SELECT 1 FROM multipart_checkpoint_parts k WHERE k.object_id = o.id))
                THEN 'ORPHANED_PART_EVIDENCE'
            WHEN o.multipart_upload_id IS NULL AND o.multipart_upload_marker IS NULL
                THEN 'NO_UPLOAD_IDENTITY'
            WHEN o.multipart_upload_id IS NULL THEN 'EXPRESS_CREATE_UNCONFIRMED'
            WHEN btrim(o.multipart_upload_id, E' \t\r\n') = '' THEN 'EMPTY_UPLOAD_ID'
            WHEN coalesce(btrim(o.multipart_upload_marker, E' \t\r\n'), '') = '' THEN 'MISSING_UPLOAD_MARKER'
            WHEN coalesce(o.multipart_part_size, 0) < 16 * 1024 * 1024 THEN 'INVALID_PART_WIDTH'
            WHEN o.multipart_part_size::bigint * 10000 < o.size_bytes THEN 'PART_LIMIT_EXCEEDED'
            ELSE 'LOCAL_RESUME_FIELDS_PRESENT'
       END AS multipart_evidence,
       CASE WHEN o.multipart_upload_marker IS NOT NULL AND o.multipart_upload_id IS NULL
            THEN o.multipart_updated_at END AS marker_recorded_at,
       false AS remote_settlement_verified
FROM transfer_queue_items q
LEFT JOIN objects o ON o.id = q.object_id
WHERE q.id = :'queue_item_id'::bigint;
\if :{?include_support_request_ids}
\if :include_support_request_ids
SELECT q.id AS queue_item_id, 'raijin-create-' || o.multipart_upload_marker AS client_request_id
FROM transfer_queue_items q JOIN objects o ON o.id = q.object_id
WHERE q.id = :'queue_item_id'::bigint
  AND o.multipart_upload_marker IS NOT NULL AND o.multipart_upload_id IS NULL;
\endif
\endif
\else
SELECT 'CREATE_MARKER_SCHEMA_NOT_INSTALLED' AS creation_state;
\endif
\endif
COMMIT;
