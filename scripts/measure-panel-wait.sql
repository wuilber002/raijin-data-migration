-- Execute via psql -X -f. Each sample is a separate read-only transaction.
\set ON_ERROR_STOP on
\pset pager off
SET default_transaction_read_only = on;
SET statement_timeout = '5s';
SET timezone = 'UTC';
SET datestyle = 'ISO, YMD';
WITH panels(family) AS (
    VALUES ('operations'), ('transfer-queue'), ('active-operations'),
           ('discovery-queue'), ('deep-audits'), ('observability')
)
SELECT now() AS sampled_at, p.family, s.version AS content_version,
       round(extract(epoch FROM now() - s.computed_at)) AS content_age_s,
       j.requested_version, round(extract(epoch FROM now() - j.queued_at)) AS pending_s,
       j.attempts, j.error_code, c.generation, c.version AS control_version,
       (c.state = 'SHADOW' AND c.capture_enabled AND c.baseline_complete
        AND c.consecutive_failures = 0) AS control_ready,
       (s.generation = c.generation) AS same_generation,
       ceil(extract(epoch FROM now() - c.updated_at)) AS heartbeat_age_s,
       s.contract_version
FROM console_read_control c CROSS JOIN panels p
LEFT JOIN console_read_snapshots s ON s.tenant_id = c.tenant_id
    AND s.scope_type = 'ui/' || p.family AND s.scope_id = 0
LEFT JOIN console_read_panel_jobs j ON j.tenant_id = c.tenant_id
    AND j.family = p.family AND j.scope_id = 0
WHERE c.id = 1
ORDER BY p.family
\watch 10
