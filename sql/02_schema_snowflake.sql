-- ============================================================
-- Movie Streaming Platform Analytics
-- Phase 1: Snowflake Schema DDL (Normalized Extension)
-- ============================================================
-- The Snowflake Schema normalizes dim_genre and dim_location
-- into sub-dimension tables, reducing redundancy vs. Star Schema.
-- ============================================================

-- ------------------------------------------------------------
-- NORMALIZED SUB-DIMENSIONS (Snowflake-specific additions)
-- ------------------------------------------------------------

CREATE TABLE IF NOT EXISTS dim_genre_category (
    category_key    INTEGER PRIMARY KEY AUTOINCREMENT,
    category_name   VARCHAR(50)  NOT NULL UNIQUE,    -- Action, Drama, Comedy ...
    category_desc   TEXT
);

CREATE TABLE IF NOT EXISTS dim_genre_snowflake (
    genre_key       INTEGER PRIMARY KEY AUTOINCREMENT,
    genre_id        INTEGER      NOT NULL UNIQUE,
    genre_name      VARCHAR(50)  NOT NULL,
    category_key    INTEGER      NOT NULL REFERENCES dim_genre_category(category_key)
    -- Points to dim_genre_category instead of embedding category inline
);

-- Location normalization
CREATE TABLE IF NOT EXISTS dim_continent (
    continent_key   INTEGER PRIMARY KEY AUTOINCREMENT,
    continent_name  VARCHAR(50)  NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS dim_country (
    country_key     INTEGER PRIMARY KEY AUTOINCREMENT,
    country_code    CHAR(2)      NOT NULL UNIQUE,
    country_name    VARCHAR(100) NOT NULL,
    continent_key   INTEGER      NOT NULL REFERENCES dim_continent(continent_key)
);

CREATE TABLE IF NOT EXISTS dim_region (
    region_key      INTEGER PRIMARY KEY AUTOINCREMENT,
    region_name     VARCHAR(100) NOT NULL,
    country_key     INTEGER      NOT NULL REFERENCES dim_country(country_key)
);

CREATE TABLE IF NOT EXISTS dim_city (
    city_key        INTEGER PRIMARY KEY AUTOINCREMENT,
    city_name       VARCHAR(100) NOT NULL,
    timezone        VARCHAR(50),
    region_key      INTEGER      NOT NULL REFERENCES dim_region(region_key)
);

-- Content normalization
CREATE TABLE IF NOT EXISTS dim_content_type (
    content_type_key INTEGER PRIMARY KEY AUTOINCREMENT,
    type_name        VARCHAR(30)  NOT NULL UNIQUE,   -- Movie, TV Show, Documentary
    description      TEXT
);

CREATE TABLE IF NOT EXISTS dim_rating_system (
    rating_key      INTEGER PRIMARY KEY AUTOINCREMENT,
    rating_code     VARCHAR(10)  NOT NULL UNIQUE,    -- G, PG, PG-13, R, NC-17
    description     TEXT,
    min_age         INTEGER
);

-- Subscription plan dimension (normalized)
CREATE TABLE IF NOT EXISTS dim_subscription_plan (
    plan_key        INTEGER PRIMARY KEY AUTOINCREMENT,
    plan_name       VARCHAR(30)  NOT NULL UNIQUE,    -- Free, Basic, Standard, Premium
    monthly_price   DECIMAL(10,2) NOT NULL,
    max_screens     INTEGER,
    hd_available    BOOLEAN DEFAULT FALSE,
    uhd_available   BOOLEAN DEFAULT FALSE,
    download_allowed BOOLEAN DEFAULT FALSE
);

-- ------------------------------------------------------------
-- SNOWFLAKE SCHEMA FACT TABLES (reference normalized dims)
-- ------------------------------------------------------------

CREATE TABLE IF NOT EXISTS fact_views_sf (
    view_id                 INTEGER PRIMARY KEY AUTOINCREMENT,
    user_key                INTEGER      NOT NULL REFERENCES dim_user(user_key),
    movie_key               INTEGER      NOT NULL REFERENCES dim_movie(movie_key),
    genre_key               INTEGER      NOT NULL REFERENCES dim_genre_snowflake(genre_key),
    device_key              INTEGER      NOT NULL REFERENCES dim_device(device_key),
    city_key                INTEGER      NOT NULL REFERENCES dim_city(city_key),
    date_key                INTEGER      NOT NULL REFERENCES dim_date(date_key),
    content_type_key        INTEGER      NOT NULL REFERENCES dim_content_type(content_type_key),
    -- Measures
    watch_duration_mins     INTEGER      NOT NULL,
    completion_pct          DECIMAL(5,2) NOT NULL,
    is_completed            BOOLEAN      NOT NULL DEFAULT FALSE,
    quality_stream          VARCHAR(10),
    start_time              TIMESTAMP    NOT NULL
);

-- ------------------------------------------------------------
-- SNOWFLAKE SCHEMA ADVANTAGE SUMMARY
-- Star Schema:      7 tables, some denormalization
-- Snowflake Schema: 14+ tables, fully normalized, less storage
-- Trade-off:        More JOINs needed in Snowflake Schema queries
-- ------------------------------------------------------------
