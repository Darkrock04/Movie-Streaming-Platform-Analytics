-- ============================================================
-- Snowflake – Performance Optimization
-- Query profiling, warehouse sizing, result caching, optimization
-- ============================================================

-- ── 1. Query Profiling & Execution Plan ──────────────────
-- Run a query and capture its Query ID
SELECT
    d.year, d.month_name, g.genre_name,
    COUNT(fv.view_id)        AS total_views,
    AVG(fv.completion_pct)   AS avg_completion
FROM fact_views fv
JOIN dim_date   d  ON fv.date_key  = d.date_key
JOIN dim_movie  m  ON fv.movie_key = m.movie_key
JOIN dim_genre  g  ON m.genre_id   = g.genre_id
GROUP BY d.year, d.month_name, g.genre_name
ORDER BY total_views DESC;

-- Inspect execution stats for the last query
SELECT LAST_QUERY_ID() AS qid;
-- SELECT * FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()));  -- View results from cache

-- Query History for profiling
SELECT
    query_id, query_text,
    ROUND(total_elapsed_time/1000.0, 2)    AS elapsed_seconds,
    ROUND(bytes_scanned/1024/1024.0, 1)    AS mb_scanned,
    partitions_scanned,
    partitions_total,
    ROUND(partitions_scanned * 100.0 / NULLIF(partitions_total,0), 1) AS pct_partitions_scanned,
    rows_produced,
    warehouse_name
FROM TABLE(INFORMATION_SCHEMA.QUERY_HISTORY(
    DATE_RANGE_START => DATEADD(HOUR, -24, CURRENT_TIMESTAMP()),
    RESULT_LIMIT     => 20
))
WHERE query_type = 'SELECT'
ORDER BY total_elapsed_time DESC;

-- ── 2. Result Cache (automatic – no action required) ─────
-- First run: computes result
SELECT SUM(amount), COUNT(*) FROM fact_revenue WHERE payment_status = 'Completed';
-- Second identical run within 24h: returns instantaneously from result cache
SELECT SUM(amount), COUNT(*) FROM fact_revenue WHERE payment_status = 'Completed';

-- Disable result cache to force re-computation (useful for benchmarking)
ALTER SESSION SET USE_CACHED_RESULT = FALSE;
SELECT SUM(amount), COUNT(*) FROM fact_revenue WHERE payment_status = 'Completed';
ALTER SESSION SET USE_CACHED_RESULT = TRUE;  -- Re-enable

-- ── 3. Warehouse Scaling Strategies ──────────────────────
-- Scale UP for complex queries (temporarily)
ALTER WAREHOUSE ANALYTICS_WH SET WAREHOUSE_SIZE = 'MEDIUM';
-- ... run heavy query ...
ALTER WAREHOUSE ANALYTICS_WH SET WAREHOUSE_SIZE = 'X-SMALL';

-- Multi-cluster warehouse for concurrency
ALTER WAREHOUSE ANALYTICS_WH SET
    MIN_CLUSTER_COUNT = 1
    MAX_CLUSTER_COUNT = 3
    SCALING_POLICY    = 'ECONOMY';   -- ECONOMY waits before adding clusters

-- ── 4. Clustering Depth Inspection ───────────────────────
-- Check how well-clustered the fact_views table is
-- (lower average depth = fewer micro-partitions to scan per query)
SELECT SYSTEM$CLUSTERING_DEPTH('fact_views');
SELECT SYSTEM$CLUSTERING_INFORMATION('fact_views', '(date_key, location_key)');

-- Force reclustering if needed
ALTER TABLE fact_views RECLUSTER;

-- ── 5. Search Optimization Service ───────────────────────
-- Enable for point-lookup and equality-filter queries on large tables
ALTER TABLE dim_user  ADD SEARCH OPTIMIZATION ON EQUALITY(user_id, email);
ALTER TABLE dim_movie ADD SEARCH OPTIMIZATION ON EQUALITY(movie_id, title);

-- ── 6. Materialized View Refresh ─────────────────────────
-- Materialized views refresh automatically; force manual refresh if needed:
ALTER MATERIALIZED VIEW mv_monthly_genre_views RESUME;  -- Resume if suspended
-- SELECT SYSTEM$LAST_CHANGE_COMMIT_TIME('mv_monthly_genre_views');

-- ── 7. Query Optimization Best Practices ─────────────────
-- BAD: SELECT * (scans all columns in all micro-partitions)
-- SELECT * FROM fact_views WHERE date_key = 20260224;

-- GOOD: Only project needed columns (column-level pruning)
SELECT user_key, movie_key, watch_duration_mins, completion_pct
FROM fact_views
WHERE date_key = 20260224   -- Partition pruning via clustering key
  AND location_key IN (1,2,3);

-- BAD: Non-sargable predicate (function on clustered column)
-- SELECT * FROM fact_views WHERE YEAR(start_time) = 2026;

-- GOOD: Use pre-computed date_key instead
SELECT user_key, watch_duration_mins
FROM fact_views
WHERE date_key BETWEEN 20260101 AND 20261231;  -- Range scan on clustering key

-- BAD: DISTINCT with large result set
-- SELECT DISTINCT user_key FROM fact_views;   -- Expensive de-dup

-- GOOD: COUNT(DISTINCT ...) or use approximate distinct count
SELECT APPROX_COUNT_DISTINCT(user_key) AS approx_unique_users FROM fact_views;

-- ── 8. Snowflake Query Tags for monitoring ────────────────
ALTER SESSION SET QUERY_TAG = 'dashboard_query;genre_report;team=analytics';
SELECT g.genre_name, COUNT(*) AS views
FROM fact_views fv
JOIN dim_movie m ON fv.movie_key = m.movie_key
JOIN dim_genre g ON m.genre_id   = g.genre_id
GROUP BY g.genre_name;
ALTER SESSION UNSET QUERY_TAG;
