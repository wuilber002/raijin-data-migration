-- Pre-installation upper bound only. No restore, queue or object reads.
BEGIN READ ONLY;
SET LOCAL statement_timeout = '3s';
WITH recent AS MATERIALIZED (
    SELECT id, observed_at, aggregate_mbps
    FROM runtime_lane_measurements
    ORDER BY observed_at DESC, id DESC
    LIMIT 1001
), samples AS (
    SELECT * FROM recent ORDER BY observed_at DESC, id DESC LIMIT 1000
), intervals AS (
    SELECT *, extract(epoch FROM observed_at - lead(observed_at) OVER w) AS gap_s
    FROM samples WINDOW w AS (ORDER BY observed_at DESC, id DESC)
), windows AS (
    SELECT *, count(*) OVER w = 3
           AND bool_and(aggregate_mbps > 0 AND aggregate_mbps < 'Infinity'::float8) OVER w
           AND gap_s > 0 AND gap_s <= 60
           AND lead(gap_s) OVER w > 0 AND lead(gap_s) OVER w <= 60 AS valid
    FROM intervals
    WINDOW w AS (ORDER BY observed_at DESC, id DESC ROWS BETWEEN CURRENT ROW AND 2 FOLLOWING)
), pairs AS (
    SELECT *, lead(valid) OVER (ORDER BY observed_at DESC, id DESC) AS prior_valid
    FROM windows
)
SELECT now() AS captured_at, min(observed_at) AS oldest, max(observed_at) AS newest,
       count(*) AS samples, (SELECT count(*) > 1000 FROM recent) AS truncated,
       now() - max(observed_at) >= interval '0 seconds'
         AND now() - max(observed_at) < interval '30 seconds' AS fresh_at_capture,
       percentile_disc(0.95) WITHIN GROUP (ORDER BY gap_s) AS gap_p95_s,
       count(*) FILTER (WHERE gap_s >= 30) AS gaps_at_least_ttl,
       count(*) FILTER (WHERE gap_s = 0) AS duplicate_times,
       count(*) FILTER (WHERE valid AND prior_valid AND gap_s < 30) AS eligible_pairs_upper_bound,
       greatest(0, count(*) - 3) AS possible_pairs
FROM pairs;
COMMIT;
