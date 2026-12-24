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
\if :{?include_support_request_ids}
\if :include_support_request_ids
SELECT to_regclass('express_multipart_part_requests') IS NOT NULL AS trace_installed \gset
\if :trace_installed
-- Explicit support-only output. Never collect this in a diagnostic bundle.
SELECT r.item_id AS queue_item_id, p.part_number, p.size_bytes, p.client_request_id, p.upload_id
FROM express_multipart_window_reservations r
JOIN express_multipart_part_requests p ON p.token = r.token
WHERE r.id = 1
ORDER BY p.part_number;
\endif
\endif
\endif
\else
SELECT 'SCHEMA_NOT_INSTALLED' AS reservation_state;
\endif
\if :{?queue_item_id}
SELECT EXISTS (
    SELECT 1 FROM pg_attribute
    WHERE attrelid = to_regclass('objects') AND attname = 'multipart_upload_marker'
      AND attnum > 0 AND NOT attisdropped
) AS create_marker_installed \gset
\if :create_marker_installed
-- Requested item only. A create hold can exist without a lane reservation.
SELECT q.id AS queue_item_id, q.wave_id, q.state AS queue_state,
       CASE WHEN o.id IS NULL THEN 'OBJECT_NOT_FOUND'
            WHEN o.multipart_upload_marker IS NOT NULL AND o.multipart_upload_id IS NULL
                THEN 'EXPRESS_CREATE_UNCONFIRMED'
            ELSE 'NO_UNCONFIRMED_CREATE_MARKER'
       END AS creation_state,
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
