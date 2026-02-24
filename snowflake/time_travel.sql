-- ============================================================
-- Snowflake – Time Travel Examples
-- Query historical data, restore, and clone tables
-- ============================================================

-- ── 1. Query data as of a specific timestamp ───────────────
-- View fact_views as it existed 1 hour ago
SELECT COUNT(*), SUM(watch_duration_mins)
FROM fact_views
AT (TIMESTAMP => DATEADD(HOUR, -1, CURRENT_TIMESTAMP()));

-- View dim_user table before a specific date
SELECT user_id, subscription_type, effective_start
FROM dim_user
AT (TIMESTAMP => '2026-02-01 00:00:00'::TIMESTAMP_NTZ)
WHERE is_current = TRUE;

-- ── 2. Query using OFFSET (seconds back) ──────────────────
-- View the table 30 minutes ago
SELECT COUNT(*) AS row_count_30min_ago
FROM fact_revenue
AT (OFFSET => -30 * 60);  -- -1800 seconds

-- ── 3. Query BEFORE a specific statement ID ───────────────
-- (from Snowflake query history: SELECT LAST_QUERY_ID())
-- SELECT * FROM fact_views
-- BEFORE (STATEMENT => '01b3f8a2-0604-c2de-0000-00035d9d2e01');

-- ── 4. Restore accidentally deleted data ──────────────────
-- Step 1: Identify when rows were deleted
-- SELECT COUNT(*) FROM fact_revenue BEFORE (OFFSET => -60);

-- Step 2: Restore deleted rows
-- INSERT INTO fact_revenue
-- SELECT * FROM fact_revenue
-- AT (OFFSET => -60)
-- MINUS
-- SELECT * FROM fact_revenue;

-- ── 5. UNDROP – Recover a dropped table ───────────────────
-- DROP TABLE dim_movie;         -- Accidental drop
-- UNDROP TABLE dim_movie;       -- Recover within retention period

-- ── 6. CREATE TABLE ... CLONE (zero-copy cloning) ─────────
-- Clone production fact_views for dev/test (no data copy!)
CREATE TABLE IF NOT EXISTS fact_views_dev
    CLONE fact_views;

-- Clone with Time Travel – clone as of yesterday
CREATE TABLE IF NOT EXISTS fact_views_backup_yesterday
    CLONE fact_views
    AT (OFFSET => -24 * 3600);

-- Clone entire schema for a dev environment
-- CREATE SCHEMA streaming_analytics.dev
--     CLONE streaming_analytics.prod;

-- ── 7. Clone for QA Testing ───────────────────────────────
CREATE TABLE IF NOT EXISTS fact_revenue_qa
    CLONE fact_revenue;

-- Modify the QA clone without affecting production
UPDATE fact_revenue_qa
SET amount = amount * 1.1
WHERE revenue_type = 'Subscription';

-- Original fact_revenue is unchanged
SELECT AVG(amount) AS prod_avg FROM fact_revenue WHERE revenue_type = 'Subscription';
SELECT AVG(amount) AS qa_avg   FROM fact_revenue_qa WHERE revenue_type = 'Subscription';

-- ── 8. Time Travel for audit/compliance ──────────────────
-- Show all changes to a user's subscription in the last 7 days
WITH current_state AS (
    SELECT user_id, subscription_type, is_active
    FROM dim_user
),
past_state AS (
    SELECT user_id, subscription_type, is_active
    FROM dim_user
    AT (TIMESTAMP => DATEADD(DAY, -7, CURRENT_TIMESTAMP()))
)
SELECT
    c.user_id,
    p.subscription_type AS old_sub,
    c.subscription_type AS new_sub,
    p.is_active         AS was_active,
    c.is_active         AS now_active
FROM current_state c
JOIN past_state p ON c.user_id = p.user_id
WHERE c.subscription_type <> p.subscription_type
   OR c.is_active <> p.is_active
LIMIT 50;

-- ── 9. DATA_RETENTION_TIME settings ──────────────────────
-- Check current retention settings
SHOW PARAMETERS LIKE 'DATA_RETENTION_TIME_IN_DAYS' IN TABLE fact_views;

-- Extend retention for critical tables (max 90 days on Enterprise)
ALTER TABLE fact_revenue SET DATA_RETENTION_TIME_IN_DAYS = 14;
ALTER TABLE dim_user     SET DATA_RETENTION_TIME_IN_DAYS = 30;

-- Disable Time Travel for transient/staging tables (save storage)
-- CREATE TRANSIENT TABLE stg_raw_events (...) DATA_RETENTION_TIME_IN_DAYS = 0;
