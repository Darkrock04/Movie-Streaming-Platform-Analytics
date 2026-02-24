-- ============================================================
-- Performance Tuning – Indexing Strategy (SQLite / Standard SQL)
-- Composite, covering, partial, and function-based indexes
-- ============================================================

-- ── 1. Composite Indexes (multiple columns) ────────────────
-- Index for the most common query pattern:
-- "views by user in a date range"
CREATE INDEX IF NOT EXISTS idx_fv_user_date_range
    ON fact_views(user_key, date_key, watch_duration_mins);
-- → Optimizer uses this for: WHERE user_key = ? AND date_key BETWEEN ? AND ?

-- Index for movie + date queries (genre reports)
CREATE INDEX IF NOT EXISTS idx_fv_movie_date_completion
    ON fact_views(movie_key, date_key, completion_pct, is_completed);
-- → WHERE movie_key = ? AND date_key >= ? AND is_completed = 1

-- ── 2. Covering Index ─────────────────────────────────────
-- Includes all columns needed by common dashboard query
-- so the DB never needs to access the main table (index-only scan)
CREATE INDEX IF NOT EXISTS idx_revenue_covering
    ON fact_revenue(date_key, revenue_type, payment_status, amount, user_key);
-- Query: SELECT SUM(amount) FROM fact_revenue
--         WHERE date_key BETWEEN 20260101 AND 20261231
--           AND revenue_type = 'Subscription'
--           AND payment_status = 'Completed'
-- → Entire query served from index, zero table reads

-- ── 3. Partial Index (filtered index) ─────────────────────
-- Only index completed views (typically 70% of rows)
-- Smaller index = faster maintenance + fewer pages to scan
CREATE INDEX IF NOT EXISTS idx_fv_completed_views
    ON fact_views(user_key, movie_key, date_key)
    WHERE is_completed = 1;
-- → Any query with WHERE is_completed = 1 benefits

-- Index only active users (avoid overhead from inactive accounts)
CREATE INDEX IF NOT EXISTS idx_user_active
    ON dim_user(subscription_type, country, age_group)
    WHERE is_active = 1 AND is_current = 1;
-- → SELECT ... FROM dim_user WHERE is_active=1 AND subscription_type='Premium'

-- ── 4. Index on High-Cardinality Exact-Match Columns ──────
-- Natural key lookups (UUID columns)
CREATE INDEX IF NOT EXISTS idx_user_uuid      ON dim_user(user_id);
CREATE INDEX IF NOT EXISTS idx_movie_uuid     ON dim_movie(movie_id);
CREATE INDEX IF NOT EXISTS idx_device_uuid    ON dim_device(device_id);
CREATE INDEX IF NOT EXISTS idx_txn_uuid       ON fact_revenue(transaction_id);

-- ── 5. Descending Index for ORDER BY DESC LIMIT N ─────────
-- Common query: "latest 50 viewing events"
CREATE INDEX IF NOT EXISTS idx_fv_latest_events
    ON fact_views(start_time DESC, user_key);
-- → SELECT ... FROM fact_views ORDER BY start_time DESC LIMIT 50
--   uses this index to avoid full table scan + sort

-- ── 6. Multi-table Index Strategy Summary ─────────────────
/*
INDEX SELECTION RULES:
──────────────────────
1. HIGH selectivity first  → put most selective column leftmost in composite index
2. Equality before range   → (country_code, date_key) not (date_key, country_code)
   when filtering: WHERE country_code = 'US' AND date_key BETWEEN ...
3. Include ORDER BY cols   → trailing columns in index eliminate sort
4. Partial indexes         → use WHERE clause to reduce index size for sparse conditions
5. Covering index          → add frequently projected columns as trailing index members
6. Avoid over-indexing     → each index adds write overhead; maximum ~5–7 per table
7. Monitor index usage     → drop unused indexes

INDEX ANTI-PATTERNS TO AVOID:
──────────────────────────────
× Indexing low-cardinality columns alone (e.g. is_completed BOOLEAN)
× Applying functions to indexed columns in WHERE (defeats index use)
× Redundant indexes (idx_a,b supersedes separate idx_a and idx_b for most queries)
× Indexing columns never used in WHERE, JOIN, or ORDER BY
*/

-- ── 7. Index Monitoring (SQLite) ──────────────────────────
-- Check which indexes exist
SELECT name, tbl_name, sql
FROM sqlite_master
WHERE type = 'index'
ORDER BY tbl_name, name;

-- Analyze query plan to verify index usage
EXPLAIN QUERY PLAN
SELECT user_key, SUM(watch_duration_mins)
FROM fact_views
WHERE movie_key = 42
  AND date_key BETWEEN 20260101 AND 20261231
  AND is_completed = 1;
-- Look for: "USING INDEX idx_fv_movie_date_completion" in output

-- ── 8. Snowflake Search Optimization (equivalent) ─────────
-- ALTER TABLE dim_user  ADD SEARCH OPTIMIZATION ON EQUALITY(user_id, email);
-- ALTER TABLE dim_movie ADD SEARCH OPTIMIZATION ON EQUALITY(movie_id, title);
-- ALTER TABLE fact_views ADD SEARCH OPTIMIZATION ON EQUALITY(user_key, movie_key);
-- → For point lookups on large Snowflake tables; complements clustering
