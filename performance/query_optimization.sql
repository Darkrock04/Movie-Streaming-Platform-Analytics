-- ============================================================
-- Performance Tuning – Query Optimization
-- Before/After examples demonstrating optimization techniques
-- ============================================================

-- ══════════════════════════════════════════════════════════════
-- EXAMPLE 1: Avoid SELECT * – Column Pruning
-- ══════════════════════════════════════════════════════════════

-- ❌ BAD: Scans all columns across all micro-partitions
SELECT *
FROM fact_views
WHERE date_key BETWEEN 20260101 AND 20260224;

-- ✅ GOOD: Only reads needed columns → fewer micro-partitions touched
SELECT user_key, movie_key, watch_duration_mins, completion_pct
FROM fact_views
WHERE date_key BETWEEN 20260101 AND 20260224
  AND is_completed = TRUE;

-- ══════════════════════════════════════════════════════════════
-- EXAMPLE 2: Predicate Pushdown – Filter Early
-- ══════════════════════════════════════════════════════════════

-- ❌ BAD: Subquery scans entire table before filtering
SELECT u.username, agg.total_views
FROM dim_user u
JOIN (
    SELECT user_key, COUNT(*) AS total_views
    FROM fact_views
    GROUP BY user_key                 -- Aggregates ALL rows first
) agg ON u.user_key = agg.user_key
WHERE u.subscription_type = 'Premium'
  AND u.is_active = TRUE;

-- ✅ GOOD: Filter premium users first (small set), then aggregate
WITH premium_users AS (
    SELECT user_key, username
    FROM dim_user
    WHERE subscription_type = 'Premium'  -- Predicate pushed down
      AND is_active = TRUE
      AND is_current = TRUE
)
SELECT pu.username, COUNT(fv.view_id) AS total_views
FROM premium_users pu
JOIN fact_views fv ON pu.user_key = fv.user_key
GROUP BY pu.username
ORDER BY total_views DESC
LIMIT 50;

-- ══════════════════════════════════════════════════════════════
-- EXAMPLE 3: Avoid Non-Sargable Predicates
-- ══════════════════════════════════════════════════════════════

-- ❌ BAD: Function on clustered column prevents partition pruning
SELECT COUNT(*) FROM fact_views
WHERE SUBSTR(CAST(date_key AS VARCHAR), 1, 4) = '2026';    -- Full table scan!

SELECT COUNT(*) FROM fact_views
WHERE TO_CHAR(start_time, 'YYYY') = '2026';                 -- Function prevents index use

-- ✅ GOOD: Direct range comparison on clustering key → partition pruning
SELECT COUNT(*) FROM fact_views
WHERE date_key BETWEEN 20260101 AND 20261231;               -- Uses clustering key

-- ══════════════════════════════════════════════════════════════
-- EXAMPLE 4: CTE vs Subquery Performance
-- ══════════════════════════════════════════════════════════════

-- Approach A: Nested subqueries (hard to read + possible repeated scans)
SELECT title,
       (SELECT AVG(completion_pct) FROM fact_views
        WHERE movie_key = m.movie_key) AS avg_completion,
       (SELECT COUNT(*) FROM fact_views
        WHERE movie_key = m.movie_key) AS total_views
FROM dim_movie m
ORDER BY total_views DESC
LIMIT 20;

-- Approach B: CTE (computed once, referenced twice) – preferred
WITH movie_stats AS (
    SELECT movie_key,
           COUNT(*)                     AS total_views,
           AVG(completion_pct)          AS avg_completion,
           SUM(watch_duration_mins)     AS total_watch_mins
    FROM fact_views
    GROUP BY movie_key                  -- Computed exactly once
)
SELECT m.title, ms.total_views, ROUND(ms.avg_completion,1) AS avg_completion_pct
FROM movie_stats ms
JOIN dim_movie m ON ms.movie_key = m.movie_key
ORDER BY ms.total_views DESC
LIMIT 20;

-- ══════════════════════════════════════════════════════════════
-- EXAMPLE 5: EXISTS vs IN for Large Sets
-- ══════════════════════════════════════════════════════════════

-- ❌ Slow: IN with large subquery (materializes full subquery)
SELECT user_id, username
FROM dim_user
WHERE user_key IN (
    SELECT DISTINCT user_key FROM fact_views
    WHERE watch_duration_mins > 120
);

-- ✅ Fast: EXISTS short-circuits on first match
SELECT u.user_id, u.username
FROM dim_user u
WHERE EXISTS (
    SELECT 1 FROM fact_views fv
    WHERE fv.user_key = u.user_key
      AND fv.watch_duration_mins > 120
);

-- ══════════════════════════════════════════════════════════════
-- EXAMPLE 6: APPROXIMATE Functions for Large Scale
-- ══════════════════════════════════════════════════════════════

-- ❌ Exact COUNT(DISTINCT) – expensive for 500M rows
SELECT COUNT(DISTINCT user_key) FROM fact_views;

-- ✅ HyperLogLog approximation – ~1-2% error, 100x faster
SELECT APPROX_COUNT_DISTINCT(user_key) AS approx_unique_users FROM fact_views;

-- ══════════════════════════════════════════════════════════════
-- EXAMPLE 7: Materialized View for Pre-Aggregated Dashboard
-- ══════════════════════════════════════════════════════════════

-- Dashboard query using expensive real-time aggregation (slow)
SELECT d.year, d.month_name, g.genre_name,
       COUNT(fv.view_id) AS total_views
FROM fact_views fv
JOIN dim_date  d ON fv.date_key = d.date_key
JOIN dim_movie m ON fv.movie_key = m.movie_key
JOIN dim_genre g ON m.genre_id  = g.genre_id
GROUP BY d.year, d.month_name, g.genre_name;

-- ✅ Same result from materialized view (pre-computed, instant response)
SELECT year, month_name, genre_name, total_views
FROM mv_monthly_genre_views
ORDER BY year, month_name, total_views DESC;
