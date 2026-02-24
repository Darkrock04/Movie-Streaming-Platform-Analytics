-- ============================================================
-- Movie Streaming Platform Analytics
-- Phase 3: Advanced SQL Queries
-- CTE, Window Functions, Indexing, Partitioning
-- ============================================================

-- ============================================================
-- SECTION 1: CTEs (Common Table Expressions)
-- ============================================================

-- 1.1 Monthly Active Users (MAU) using CTE
WITH monthly_views AS (
    SELECT
        d.year,
        d.month_num,
        d.month_name,
        COUNT(DISTINCT fv.user_key) AS active_users
    FROM fact_views fv
    JOIN dim_date d ON fv.date_key = d.date_key
    GROUP BY d.year, d.month_num, d.month_name
),
mau_ranked AS (
    SELECT *,
           RANK() OVER (ORDER BY active_users DESC) AS rank_by_users
    FROM monthly_views
)
SELECT year, month_name, active_users, rank_by_users
FROM mau_ranked
ORDER BY year, month_num;


-- 1.2 User Churn Analysis (CTE + self-join pattern)
WITH user_last_view AS (
    SELECT
        user_key,
        MAX(date_key) AS last_view_date_key
    FROM fact_views
    GROUP BY user_key
),
churned_users AS (
    SELECT
        u.user_key,
        u.user_id,
        u.username,
        u.subscription_type,
        u.country,
        ulv.last_view_date_key,
        d.full_date AS last_view_date,
        -- Churn: no activity in last 90 days (simulated as date_key difference)
        CASE WHEN (20260224 - ulv.last_view_date_key) > 90 THEN 'Churned'
             ELSE 'Active'
        END AS churn_status
    FROM dim_user u
    JOIN user_last_view ulv ON u.user_key = ulv.user_key
    JOIN dim_date d ON ulv.last_view_date_key = d.date_key
    WHERE u.is_current = 1
)
SELECT
    subscription_type,
    churn_status,
    COUNT(*) AS user_count,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (PARTITION BY subscription_type), 2) AS pct
FROM churned_users
GROUP BY subscription_type, churn_status
ORDER BY subscription_type, churn_status;


-- 1.3 Retention Cohort Analysis
WITH cohort_base AS (
    SELECT
        user_key,
        MIN(date_key) AS cohort_date_key    -- First viewing month
    FROM fact_views
    GROUP BY user_key
),
cohort_activity AS (
    SELECT
        cb.user_key,
        cb.cohort_date_key,
        fv.date_key AS activity_date_key,
        (fv.date_key / 100 - cb.cohort_date_key / 100) AS months_since_join  -- Approximation
    FROM cohort_base cb
    JOIN fact_views fv ON cb.user_key = fv.user_key
)
SELECT
    cohort_date_key,
    months_since_join,
    COUNT(DISTINCT user_key) AS retained_users
FROM cohort_activity
GROUP BY cohort_date_key, months_since_join
ORDER BY cohort_date_key, months_since_join;


-- 1.4 Top Content by Genre (Recursive-style CTE)
WITH genre_views AS (
    SELECT
        g.genre_name,
        m.title,
        COUNT(fv.view_id) AS total_views,
        SUM(fv.watch_duration_mins) AS total_watch_mins,
        AVG(fv.completion_pct) AS avg_completion_pct
    FROM fact_views fv
    JOIN dim_movie m ON fv.movie_key = m.movie_key
    JOIN dim_genre g ON m.genre_id = g.genre_id
    GROUP BY g.genre_name, m.title
),
ranked_by_genre AS (
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY genre_name ORDER BY total_views DESC) AS genre_rank
    FROM genre_views
)
SELECT genre_name, title, total_views, total_watch_mins,
       ROUND(avg_completion_pct, 1) AS avg_completion_pct
FROM ranked_by_genre
WHERE genre_rank <= 5
ORDER BY genre_name, genre_rank;


-- ============================================================
-- SECTION 2: WINDOW FUNCTIONS
-- ============================================================

-- 2.1 RANK, DENSE_RANK, ROW_NUMBER – Top movies globally
SELECT
    m.title,
    g.genre_name,
    COUNT(fv.view_id)                                              AS total_views,
    ROW_NUMBER() OVER (ORDER BY COUNT(fv.view_id) DESC)           AS row_num,
    RANK()       OVER (ORDER BY COUNT(fv.view_id) DESC)           AS rank_views,
    DENSE_RANK() OVER (ORDER BY COUNT(fv.view_id) DESC)           AS dense_rank_views
FROM fact_views fv
JOIN dim_movie m ON fv.movie_key = m.movie_key
JOIN dim_genre g ON m.genre_id = g.genre_id
GROUP BY m.title, g.genre_name
ORDER BY total_views DESC
LIMIT 20;


-- 2.2 LAG / LEAD – Month-over-Month Revenue Change
SELECT
    d.year,
    d.month_name,
    SUM(fr.amount)                                                             AS monthly_revenue,
    LAG(SUM(fr.amount), 1)  OVER (ORDER BY d.year, d.month_num)               AS prev_month_revenue,
    LEAD(SUM(fr.amount), 1) OVER (ORDER BY d.year, d.month_num)               AS next_month_revenue,
    ROUND(
        (SUM(fr.amount) - LAG(SUM(fr.amount), 1) OVER (ORDER BY d.year, d.month_num))
        / NULLIF(LAG(SUM(fr.amount), 1) OVER (ORDER BY d.year, d.month_num), 0) * 100
    , 2) AS mom_growth_pct
FROM fact_revenue fr
JOIN dim_date d ON fr.date_key = d.date_key
GROUP BY d.year, d.month_num, d.month_name
ORDER BY d.year, d.month_num;


-- 2.3 Running Total & Moving Average (30-day cumulative views)
SELECT
    d.full_date,
    COUNT(fv.view_id) AS daily_views,
    SUM(COUNT(fv.view_id)) OVER (
        ORDER BY d.full_date
        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    ) AS running_total_views,
    AVG(COUNT(fv.view_id)) OVER (
        ORDER BY d.full_date
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
    ) AS rolling_7day_avg
FROM fact_views fv
JOIN dim_date d ON fv.date_key = d.date_key
GROUP BY d.full_date
ORDER BY d.full_date;


-- 2.4 NTILE – Segment users by watch time quartile
SELECT
    u.user_id,
    u.username,
    u.subscription_type,
    SUM(fv.watch_duration_mins)                                       AS total_watch_mins,
    NTILE(4) OVER (ORDER BY SUM(fv.watch_duration_mins) DESC)         AS watch_quartile,
    PERCENT_RANK() OVER (ORDER BY SUM(fv.watch_duration_mins) DESC)   AS pct_rank
FROM fact_views fv
JOIN dim_user u ON fv.user_key = u.user_key
GROUP BY u.user_key, u.user_id, u.username, u.subscription_type
ORDER BY total_watch_mins DESC;


-- 2.5 FIRST_VALUE / LAST_VALUE – First and latest movie watched per user
SELECT DISTINCT
    u.user_id,
    u.username,
    FIRST_VALUE(m.title) OVER (
        PARTITION BY fv.user_key ORDER BY fv.start_time
        ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    ) AS first_movie_watched,
    LAST_VALUE(m.title) OVER (
        PARTITION BY fv.user_key ORDER BY fv.start_time
        ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING
    ) AS last_movie_watched
FROM fact_views fv
JOIN dim_user u ON fv.user_key = u.user_key
JOIN dim_movie m ON fv.movie_key = m.movie_key
LIMIT 50;


-- ============================================================
-- SECTION 3: INDEXING STRATEGIES
-- ============================================================

-- 3.1 Composite Index on fact_views for common filter patterns
-- Covers queries filtering on user + date, movie + date
CREATE INDEX IF NOT EXISTS idx_fv_user_date      ON fact_views(user_key, date_key);
CREATE INDEX IF NOT EXISTS idx_fv_movie_date     ON fact_views(movie_key, date_key);
CREATE INDEX IF NOT EXISTS idx_fv_device_date    ON fact_views(device_key, date_key);
CREATE INDEX IF NOT EXISTS idx_fv_completion     ON fact_views(completion_pct, is_completed);

-- 3.2 Partial Index (SQLite supports WHERE clause indexes)
-- Optimizes queries that only look at completed views
CREATE INDEX IF NOT EXISTS idx_fv_completed_only
    ON fact_views(user_key, movie_key)
    WHERE is_completed = 1;

-- 3.3 Covering Index – includes all columns needed by a common query
-- so the DB engine never needs to touch the main table
CREATE INDEX IF NOT EXISTS idx_revenue_covering
    ON fact_revenue(date_key, revenue_type, amount, user_key);

-- 3.4 Index on dim_movie for genre + year lookups
CREATE INDEX IF NOT EXISTS idx_movie_genre_year  ON dim_movie(genre_id, release_year);
CREATE INDEX IF NOT EXISTS idx_movie_imdb        ON dim_movie(imdb_score DESC);

-- 3.5 Index for user activity lookup
CREATE INDEX IF NOT EXISTS idx_user_active_sub
    ON dim_user(is_active, subscription_type, country);


-- ============================================================
-- SECTION 4: PARTITIONING EXAMPLES (SQL concept demonstration)
-- ============================================================

-- SQLite does not support native partitioning, but the concept
-- is demonstrated below as standard SQL (Snowflake / PostgreSQL style)

-- 4.1 Range Partitioning on fact_views by year
-- CREATE TABLE fact_views_2024 PARTITION OF fact_views
--     FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');
-- CREATE TABLE fact_views_2025 PARTITION OF fact_views
--     FOR VALUES FROM ('2025-01-01') TO ('2026-01-01');
-- CREATE TABLE fact_views_2026 PARTITION OF fact_views
--     FOR VALUES FROM ('2026-01-01') TO ('2027-01-01');

-- 4.2 List Partitioning by subscription type
-- CREATE TABLE fact_revenue_premium PARTITION OF fact_revenue
--     FOR VALUES IN ('Premium');
-- CREATE TABLE fact_revenue_standard PARTITION OF fact_revenue
--     FOR VALUES IN ('Standard');
-- CREATE TABLE fact_revenue_basic PARTITION OF fact_revenue
--     FOR VALUES IN ('Basic');
-- CREATE TABLE fact_revenue_free PARTITION OF fact_revenue
--     FOR VALUES IN ('Free');

-- 4.3 Hash Partitioning for even data distribution
-- CREATE TABLE fact_views_p0 PARTITION OF fact_views
--     FOR VALUES WITH (MODULUS 4, REMAINDER 0);
-- CREATE TABLE fact_views_p1 PARTITION OF fact_views
--     FOR VALUES WITH (MODULUS 4, REMAINDER 1);


-- ============================================================
-- SECTION 5: ANALYTICAL BUSINESS QUERIES
-- ============================================================

-- 5.1 Revenue by Subscription Tier
SELECT
    subscription_type,
    COUNT(DISTINCT user_key)          AS paying_users,
    SUM(amount)                        AS total_revenue,
    AVG(amount)                        AS avg_revenue_per_user,
    ROUND(SUM(amount) * 100.0 /
          SUM(SUM(amount)) OVER (), 2) AS revenue_share_pct
FROM fact_revenue
WHERE payment_status = 'Completed'
GROUP BY subscription_type
ORDER BY total_revenue DESC;


-- 5.2 Geographic Performance Analytics
SELECT
    l.continent,
    l.country,
    COUNT(DISTINCT fv.user_key)           AS unique_viewers,
    COUNT(fv.view_id)                      AS total_views,
    ROUND(AVG(fv.watch_duration_mins), 1)  AS avg_watch_mins,
    ROUND(AVG(fv.completion_pct), 1)       AS avg_completion_pct,
    SUM(fr.amount)                         AS total_revenue
FROM fact_views fv
JOIN dim_location l  ON fv.location_key = l.location_key
LEFT JOIN fact_revenue fr ON fv.user_key = fr.user_key
GROUP BY l.continent, l.country
ORDER BY total_views DESC
LIMIT 20;


-- 5.3 Device Usage Breakdown
SELECT
    d.device_type,
    d.os,
    COUNT(fv.view_id)                      AS total_sessions,
    COUNT(DISTINCT fv.user_key)             AS unique_users,
    ROUND(AVG(fv.watch_duration_mins), 1)   AS avg_session_mins,
    ROUND(AVG(fv.completion_pct), 1)        AS avg_completion_pct,
    ROUND(COUNT(fv.view_id) * 100.0 /
          SUM(COUNT(fv.view_id)) OVER (), 2) AS session_share_pct
FROM fact_views fv
JOIN dim_device d ON fv.device_key = d.device_key
GROUP BY d.device_type, d.os
ORDER BY total_sessions DESC;


-- 5.4 Content Performance Dashboard Query
SELECT
    m.title,
    g.genre_name,
    m.imdb_score,
    m.duration_minutes,
    COUNT(fv.view_id)                      AS total_views,
    COUNT(DISTINCT fv.user_key)             AS unique_viewers,
    SUM(fv.watch_duration_mins)             AS total_watch_mins,
    ROUND(AVG(fv.completion_pct), 1)        AS avg_completion_pct,
    SUM(CASE WHEN fv.is_completed THEN 1 ELSE 0 END) AS completed_views,
    RANK() OVER (ORDER BY COUNT(fv.view_id) DESC) AS popularity_rank
FROM fact_views fv
JOIN dim_movie m ON fv.movie_key = m.movie_key
JOIN dim_genre g ON m.genre_id = g.genre_id
GROUP BY m.movie_key, m.title, g.genre_name, m.imdb_score, m.duration_minutes
ORDER BY total_views DESC;
