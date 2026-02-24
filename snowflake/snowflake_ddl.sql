-- ============================================================
-- Snowflake Data Warehouse – DDL
-- Clustering Keys, Transient Tables, External Stages
-- ============================================================

-- ── Database & Warehouse Setup ─────────────────────────────
CREATE DATABASE IF NOT EXISTS STREAMING_ANALYTICS;
USE DATABASE STREAMING_ANALYTICS;

CREATE SCHEMA IF NOT EXISTS STREAMING_ANALYTICS.PROD;
USE SCHEMA STREAMING_ANALYTICS.PROD;

-- Virtual Warehouse sizing
CREATE WAREHOUSE IF NOT EXISTS ANALYTICS_WH
    WAREHOUSE_SIZE = 'X-SMALL'
    AUTO_SUSPEND   = 120          -- Suspend after 2 minutes idle
    AUTO_RESUME    = TRUE
    INITIALLY_SUSPENDED = TRUE
    COMMENT = 'Analytics workload warehouse';

CREATE WAREHOUSE IF NOT EXISTS ETL_WH
    WAREHOUSE_SIZE = 'SMALL'
    AUTO_SUSPEND   = 60
    AUTO_RESUME    = TRUE
    INITIALLY_SUSPENDED = TRUE
    COMMENT = 'ETL/ELT pipeline warehouse';

-- ── Resource Monitor ───────────────────────────────────────
CREATE RESOURCE MONITOR IF NOT EXISTS MONTHLY_BUDGET
    WITH CREDIT_QUOTA = 100
    FREQUENCY = MONTHLY
    START_TIMESTAMP = IMMEDIATELY
    TRIGGERS
        ON 75 PERCENT DO NOTIFY
        ON 90 PERCENT DO NOTIFY
        ON 100 PERCENT DO SUSPEND_IMMEDIATE;

ALTER WAREHOUSE ANALYTICS_WH SET RESOURCE_MONITOR = MONTHLY_BUDGET;

-- ── Dimension Tables ───────────────────────────────────────
CREATE TABLE IF NOT EXISTS dim_date (
    date_key        NUMBER(8,0)    NOT NULL PRIMARY KEY,
    full_date       DATE           NOT NULL,
    day_of_week     VARCHAR(10)    NOT NULL,
    day_of_month    NUMBER(2,0)    NOT NULL,
    month_num       NUMBER(2,0)    NOT NULL,
    month_name      VARCHAR(15)    NOT NULL,
    quarter         NUMBER(1,0)    NOT NULL,
    year            NUMBER(4,0)    NOT NULL,
    is_weekend      BOOLEAN        NOT NULL DEFAULT FALSE,
    week_of_year    NUMBER(2,0)    NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_user (
    user_key        NUMBER         NOT NULL AUTOINCREMENT PRIMARY KEY,
    user_id         VARCHAR(36)    NOT NULL UNIQUE,
    username        VARCHAR(100)   NOT NULL,
    email           VARCHAR(255)   NOT NULL,          -- masked in lower roles
    phone           VARCHAR(20),                      -- masked in lower roles
    country         VARCHAR(100)   NOT NULL,
    city            VARCHAR(100),
    age             NUMBER(3,0),
    age_group       VARCHAR(20),
    gender          VARCHAR(10),
    subscription_type VARCHAR(20)  NOT NULL,
    registration_date DATE         NOT NULL,
    is_active       BOOLEAN        NOT NULL DEFAULT TRUE,
    effective_start DATE           NOT NULL,
    effective_end   DATE,
    is_current      BOOLEAN        NOT NULL DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS dim_movie (
    movie_key       NUMBER         NOT NULL AUTOINCREMENT PRIMARY KEY,
    movie_id        VARCHAR(36)    NOT NULL UNIQUE,
    title           VARCHAR(255)   NOT NULL,
    genre_id        NUMBER(3,0),
    release_year    NUMBER(4,0),
    director        VARCHAR(100),
    rating          VARCHAR(10),
    imdb_score      NUMBER(3,1),
    duration_minutes NUMBER(3,0),
    language        VARCHAR(50),
    content_type    VARCHAR(20),
    production_country VARCHAR(100)
)
CLUSTER BY (genre_id, release_year);      -- Clustering key for genre+year filters
-- Clustering improves pruning/micro-partition elimination for common query patterns

CREATE TABLE IF NOT EXISTS dim_genre (
    genre_key       NUMBER         NOT NULL AUTOINCREMENT PRIMARY KEY,
    genre_id        NUMBER(3,0)    NOT NULL UNIQUE,
    genre_name      VARCHAR(50)    NOT NULL,
    genre_category  VARCHAR(50)
);

CREATE TABLE IF NOT EXISTS dim_device (
    device_key      NUMBER         NOT NULL AUTOINCREMENT PRIMARY KEY,
    device_id       VARCHAR(36)    NOT NULL UNIQUE,
    device_type     VARCHAR(30)    NOT NULL,
    os              VARCHAR(30),
    browser         VARCHAR(30),
    is_mobile       BOOLEAN        NOT NULL DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS dim_location (
    location_key    NUMBER         NOT NULL AUTOINCREMENT PRIMARY KEY,
    country         VARCHAR(100)   NOT NULL,
    country_code    CHAR(2)        NOT NULL,
    region          VARCHAR(100),
    city            VARCHAR(100),
    timezone        VARCHAR(50),
    continent       VARCHAR(50)
);

-- ── Fact Tables with Clustering ───────────────────────────
CREATE TABLE IF NOT EXISTS fact_views (
    view_id         VARCHAR(36)    NOT NULL,
    user_key        NUMBER         NOT NULL REFERENCES dim_user(user_key),
    movie_key       NUMBER         NOT NULL REFERENCES dim_movie(movie_key),
    device_key      NUMBER         NOT NULL REFERENCES dim_device(device_key),
    location_key    NUMBER         NOT NULL REFERENCES dim_location(location_key),
    date_key        NUMBER(8,0)    NOT NULL REFERENCES dim_date(date_key),
    watch_duration_mins NUMBER(5,0) NOT NULL,
    completion_pct  NUMBER(5,2)    NOT NULL,
    is_completed    BOOLEAN        NOT NULL DEFAULT FALSE,
    quality_stream  VARCHAR(10),
    start_time      TIMESTAMP_NTZ  NOT NULL,
    end_time        TIMESTAMP_NTZ,
    pause_count     NUMBER(3,0)    NOT NULL DEFAULT 0,
    buffer_events   NUMBER(3,0)    NOT NULL DEFAULT 0
)
CLUSTER BY (date_key, location_key)
DATA_RETENTION_TIME_IN_DAYS = 7;   -- Time Travel for 7 days

-- Automatic clustering (Snowflake manages re-clustering)
ALTER TABLE fact_views CLUSTER BY (date_key, location_key);

CREATE TABLE IF NOT EXISTS fact_revenue (
    revenue_id      NUMBER         NOT NULL AUTOINCREMENT PRIMARY KEY,
    user_key        NUMBER         NOT NULL REFERENCES dim_user(user_key),
    date_key        NUMBER(8,0)    NOT NULL REFERENCES dim_date(date_key),
    amount          NUMBER(10,2)   NOT NULL,
    currency        CHAR(3)        NOT NULL DEFAULT 'USD',
    revenue_type    VARCHAR(30)    NOT NULL,
    subscription_type VARCHAR(20),
    payment_status  VARCHAR(20)    NOT NULL DEFAULT 'Completed',
    transaction_id  VARCHAR(36)    NOT NULL UNIQUE
)
CLUSTER BY (date_key, revenue_type)
DATA_RETENTION_TIME_IN_DAYS = 14;

-- ── Transient Tables (no Time Travel overhead, for staging) ─
CREATE TRANSIENT TABLE IF NOT EXISTS stg_raw_events (
    raw_payload     VARIANT,          -- Semi-structured JSON landing zone
    ingest_time     TIMESTAMP_NTZ     DEFAULT CURRENT_TIMESTAMP(),
    source_file     VARCHAR(500),
    batch_id        VARCHAR(36)
);

CREATE TRANSIENT TABLE IF NOT EXISTS stg_raw_users LIKE stg_raw_events;
CREATE TRANSIENT TABLE IF NOT EXISTS stg_raw_movies LIKE stg_raw_events;

-- ── External Stage (S3 / Azure / GCS data ingestion) ──────
-- CREATE STAGE IF NOT EXISTS streaming_data_stage
--     URL = 's3://your-bucket/streaming-data/'
--     CREDENTIALS = (AWS_KEY_ID = '...' AWS_SECRET_KEY = '...')
--     FILE_FORMAT = (TYPE = 'CSV' SKIP_HEADER = 1 FIELD_OPTIONALLY_ENCLOSED_BY = '"');

-- ── Materialized View ──────────────────────────────────────
-- Precomputes expensive aggregation for dashboard queries
CREATE MATERIALIZED VIEW IF NOT EXISTS mv_monthly_genre_views AS
SELECT
    d.year,
    d.month_num,
    d.month_name,
    g.genre_name,
    COUNT(fv.view_id)                AS total_views,
    COUNT(DISTINCT fv.user_key)      AS unique_viewers,
    AVG(fv.completion_pct)           AS avg_completion_pct,
    SUM(fv.watch_duration_mins)      AS total_watch_mins
FROM fact_views fv
JOIN dim_date  d ON fv.date_key  = d.date_key
JOIN dim_movie m ON fv.movie_key = m.movie_key
JOIN dim_genre g ON m.genre_id   = g.genre_id
GROUP BY d.year, d.month_num, d.month_name, g.genre_name;
