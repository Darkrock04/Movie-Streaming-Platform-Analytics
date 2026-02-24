-- ============================================================
-- Movie Streaming Platform Analytics
-- Phase 1: Star Schema DDL
-- ============================================================

-- ------------------------------------------------------------
-- DIMENSION TABLES
-- ------------------------------------------------------------

CREATE TABLE IF NOT EXISTS dim_date (
    date_key        INTEGER PRIMARY KEY,   -- YYYYMMDD integer key
    full_date       DATE        NOT NULL,
    day_of_week     VARCHAR(10) NOT NULL,
    day_of_month    INTEGER     NOT NULL,
    month_num       INTEGER     NOT NULL,
    month_name      VARCHAR(15) NOT NULL,
    quarter         INTEGER     NOT NULL,
    year            INTEGER     NOT NULL,
    is_weekend      BOOLEAN     NOT NULL DEFAULT FALSE,
    week_of_year    INTEGER     NOT NULL
);

CREATE TABLE IF NOT EXISTS dim_user (
    user_key        INTEGER PRIMARY KEY AUTOINCREMENT,
    user_id         VARCHAR(36)  NOT NULL UNIQUE,
    username        VARCHAR(100) NOT NULL,
    email           VARCHAR(255) NOT NULL,
    phone           VARCHAR(20),
    country         VARCHAR(100) NOT NULL,
    city            VARCHAR(100),
    age             INTEGER,
    age_group       VARCHAR(20),              -- Teen, Young Adult, Adult, Senior
    gender          VARCHAR(10),
    subscription_type VARCHAR(20) NOT NULL,   -- Free, Basic, Standard, Premium
    registration_date DATE        NOT NULL,
    is_active       BOOLEAN      NOT NULL DEFAULT TRUE,
    -- SCD Type 2 fields
    effective_start DATE         NOT NULL,
    effective_end   DATE,
    is_current      BOOLEAN      NOT NULL DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS dim_movie (
    movie_key       INTEGER PRIMARY KEY AUTOINCREMENT,
    movie_id        VARCHAR(36)  NOT NULL UNIQUE,
    title           VARCHAR(255) NOT NULL,
    genre_id        INTEGER      NOT NULL,
    release_year    INTEGER,
    director        VARCHAR(100),
    rating          VARCHAR(10),              -- G, PG, PG-13, R, NC-17
    imdb_score      DECIMAL(3,1),
    duration_minutes INTEGER,
    language        VARCHAR(50),
    content_type    VARCHAR(20),              -- Movie, TV Show, Documentary, Short
    production_country VARCHAR(100)
);

CREATE TABLE IF NOT EXISTS dim_genre (
    genre_key       INTEGER PRIMARY KEY AUTOINCREMENT,
    genre_id        INTEGER      NOT NULL UNIQUE,
    genre_name      VARCHAR(50)  NOT NULL,
    genre_category  VARCHAR(50)               -- Action, Comedy, Drama, etc.
);

CREATE TABLE IF NOT EXISTS dim_device (
    device_key      INTEGER PRIMARY KEY AUTOINCREMENT,
    device_id       VARCHAR(36)  NOT NULL UNIQUE,
    device_type     VARCHAR(30)  NOT NULL,    -- Mobile, Tablet, Desktop, Smart TV, Console
    os              VARCHAR(30),
    browser         VARCHAR(30),
    is_mobile       BOOLEAN      NOT NULL DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS dim_location (
    location_key    INTEGER PRIMARY KEY AUTOINCREMENT,
    country         VARCHAR(100) NOT NULL,
    country_code    CHAR(2)      NOT NULL,
    region          VARCHAR(100),
    city            VARCHAR(100),
    timezone        VARCHAR(50),
    continent       VARCHAR(50)
);

-- ------------------------------------------------------------
-- FACT TABLES
-- ------------------------------------------------------------

CREATE TABLE IF NOT EXISTS fact_views (
    view_id         INTEGER PRIMARY KEY AUTOINCREMENT,
    user_key        INTEGER      NOT NULL REFERENCES dim_user(user_key),
    movie_key       INTEGER      NOT NULL REFERENCES dim_movie(movie_key),
    device_key      INTEGER      NOT NULL REFERENCES dim_device(device_key),
    location_key    INTEGER      NOT NULL REFERENCES dim_location(location_key),
    date_key        INTEGER      NOT NULL REFERENCES dim_date(date_key),
    -- Measures
    watch_duration_mins INTEGER  NOT NULL,    -- Actual minutes watched
    completion_pct  DECIMAL(5,2) NOT NULL,    -- 0.00 – 100.00
    is_completed    BOOLEAN      NOT NULL DEFAULT FALSE,
    quality_stream  VARCHAR(10),              -- SD, HD, FHD, 4K
    start_time      TIMESTAMP    NOT NULL,
    end_time        TIMESTAMP,
    pause_count     INTEGER      NOT NULL DEFAULT 0,
    buffer_events   INTEGER      NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS fact_subscriptions (
    subscription_id INTEGER PRIMARY KEY AUTOINCREMENT,
    user_key        INTEGER      NOT NULL REFERENCES dim_user(user_key),
    date_key        INTEGER      NOT NULL REFERENCES dim_date(date_key),
    -- Measures
    subscription_type VARCHAR(20) NOT NULL,  -- Free, Basic, Standard, Premium
    monthly_fee     DECIMAL(10,2) NOT NULL DEFAULT 0.00,
    is_active       BOOLEAN      NOT NULL DEFAULT TRUE,
    start_date      DATE         NOT NULL,
    end_date        DATE,
    payment_method  VARCHAR(30),
    auto_renewal    BOOLEAN      NOT NULL DEFAULT TRUE
);

CREATE TABLE IF NOT EXISTS fact_revenue (
    revenue_id      INTEGER PRIMARY KEY AUTOINCREMENT,
    user_key        INTEGER      NOT NULL REFERENCES dim_user(user_key),
    date_key        INTEGER      NOT NULL REFERENCES dim_date(date_key),
    -- Measures
    amount          DECIMAL(10,2) NOT NULL,
    currency        CHAR(3)      NOT NULL DEFAULT 'USD',
    revenue_type    VARCHAR(30)  NOT NULL,    -- Subscription, Rental, Purchase, Ad
    subscription_type VARCHAR(20),
    payment_status  VARCHAR(20)  NOT NULL DEFAULT 'Completed',
    transaction_id  VARCHAR(36)  NOT NULL UNIQUE
);

-- ------------------------------------------------------------
-- INDEXES (Performance Optimization)
-- ------------------------------------------------------------

CREATE INDEX IF NOT EXISTS idx_fact_views_user     ON fact_views(user_key);
CREATE INDEX IF NOT EXISTS idx_fact_views_movie    ON fact_views(movie_key);
CREATE INDEX IF NOT EXISTS idx_fact_views_date     ON fact_views(date_key);
CREATE INDEX IF NOT EXISTS idx_fact_views_location ON fact_views(location_key);

CREATE INDEX IF NOT EXISTS idx_fact_revenue_user   ON fact_revenue(user_key);
CREATE INDEX IF NOT EXISTS idx_fact_revenue_date   ON fact_revenue(date_key);

CREATE INDEX IF NOT EXISTS idx_dim_user_sub_type   ON dim_user(subscription_type);
CREATE INDEX IF NOT EXISTS idx_dim_movie_genre     ON dim_movie(genre_id);
CREATE INDEX IF NOT EXISTS idx_dim_movie_year      ON dim_movie(release_year);
