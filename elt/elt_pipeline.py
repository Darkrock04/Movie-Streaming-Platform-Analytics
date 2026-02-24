"""
ELT Pipeline – Extract → Load Raw → Transform in-DB
Demonstrates the ELT pattern: load raw data first, then apply
SQL-based transformations directly inside the database.
"""

import os
import sqlite3
import logging
import pandas as pd
from datetime import datetime

logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s  %(levelname)-8s  %(message)s',
    datefmt='%H:%M:%S',
    handlers=[logging.StreamHandler()]
)
logger = logging.getLogger(__name__)

DATA_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'data')
DB_PATH  = os.path.join(DATA_DIR, 'elt_streaming.db')


def get_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.execute("PRAGMA journal_mode = WAL")
    return conn


# ── Step 1: Load raw CSVs into staging tables ──────────────────
def load_raw(conn: sqlite3.Connection):
    logger.info("[ELT] STEP 1 – Loading raw CSV files into staging tables ...")

    files = {
        'stg_users':          'users.csv',
        'stg_movies':         'movies.csv',
        'stg_viewing_events': 'viewing_events.csv',
        'stg_revenue':        'revenue.csv',
        'stg_subscriptions':  'subscriptions.csv',
        'stg_genres':         'genres.csv',
        'stg_devices':        'devices.csv',
    }

    for table, filename in files.items():
        path = os.path.join(DATA_DIR, filename)
        if not os.path.exists(path):
            logger.warning(f"  [SKIP] {path} not found – run generate_data.py first")
            continue
        df = pd.read_csv(path, low_memory=False)
        df.to_sql(table, conn, if_exists='replace', index=False)
        logger.info(f"  ✓ {table:30s}: {len(df):>10,} rows loaded")

    conn.commit()
    logger.info("[ELT] Raw data loaded into staging tables ✅")


# ── Step 2: SQL-based transformations in-DB ───────────────────
SQL_TRANSFORMS = {
    'elt_clean_users': """
        CREATE TABLE IF NOT EXISTS elt_clean_users AS
        SELECT
            user_id,
            username,
            LOWER(TRIM(email))          AS email,
            COALESCE(phone, 'N/A')      AS phone,
            country,
            COALESCE(city, 'Unknown')   AS city,
            CAST(COALESCE(age, 25) AS INTEGER) AS age,
            CASE
                WHEN CAST(age AS INT) BETWEEN 13  AND 17 THEN 'Teen'
                WHEN CAST(age AS INT) BETWEEN 18  AND 24 THEN 'Young Adult'
                WHEN CAST(age AS INT) BETWEEN 25  AND 40 THEN 'Adult'
                WHEN CAST(age AS INT) BETWEEN 41  AND 60 THEN 'Middle-Aged'
                ELSE 'Senior'
            END                         AS age_group,
            COALESCE(gender, 'Unknown') AS gender,
            subscription_type,
            registration_date,
            is_active
        FROM stg_users
        WHERE user_id IS NOT NULL
    """,

    'elt_clean_movies': """
        CREATE TABLE IF NOT EXISTS elt_clean_movies AS
        SELECT
            movie_id,
            TRIM(title)                          AS title,
            genre_id,
            CAST(COALESCE(release_year, 2020) AS INTEGER) AS release_year,
            COALESCE(director, 'Unknown')        AS director,
            COALESCE(rating, 'PG-13')            AS rating,
            ROUND(CAST(COALESCE(imdb_score, 6.0) AS REAL), 1) AS imdb_score,
            CAST(COALESCE(duration_minutes, 90) AS INTEGER)    AS duration_minutes,
            COALESCE(language, 'English')        AS language,
            content_type,
            production_country
        FROM stg_movies
        WHERE movie_id IS NOT NULL
    """,

    'elt_clean_events': """
        CREATE TABLE IF NOT EXISTS elt_clean_events AS
        SELECT
            view_id,
            user_id,
            movie_id,
            device_id,
            country_code,
            country,
            continent,
            CAST(watch_duration_mins AS INTEGER)    AS watch_duration_mins,
            ROUND(CAST(completion_pct AS REAL), 2)  AS completion_pct,
            CASE WHEN LOWER(CAST(is_completed AS TEXT)) IN ('true','1') THEN 1 ELSE 0 END AS is_completed,
            COALESCE(quality_stream, 'HD')          AS quality_stream,
            start_time,
            end_time,
            CAST(COALESCE(pause_count, 0) AS INTEGER)   AS pause_count,
            CAST(COALESCE(buffer_events, 0) AS INTEGER) AS buffer_events,
            -- Derive date_key from start_time string YYYY-MM-DD
            CAST(REPLACE(SUBSTR(start_time, 1, 10), '-', '') AS INTEGER) AS date_key,
            -- Time-of-day derived column
            CASE
                WHEN CAST(SUBSTR(start_time, 12, 2) AS INTEGER) BETWEEN 0  AND 5  THEN 'Late Night'
                WHEN CAST(SUBSTR(start_time, 12, 2) AS INTEGER) BETWEEN 6  AND 11 THEN 'Morning'
                WHEN CAST(SUBSTR(start_time, 12, 2) AS INTEGER) BETWEEN 12 AND 16 THEN 'Afternoon'
                WHEN CAST(SUBSTR(start_time, 12, 2) AS INTEGER) BETWEEN 17 AND 20 THEN 'Evening'
                ELSE 'Night'
            END AS time_of_day
        FROM stg_viewing_events
        WHERE view_id IS NOT NULL
          AND CAST(watch_duration_mins AS INTEGER) > 0
    """,

    'elt_revenue_summary': """
        CREATE TABLE IF NOT EXISTS elt_revenue_summary AS
        SELECT
            SUBSTR(transaction_date, 1, 7)          AS month,
            revenue_type,
            subscription_type,
            COUNT(*)                                 AS transaction_count,
            SUM(CAST(amount AS REAL))                AS total_revenue,
            AVG(CAST(amount AS REAL))                AS avg_revenue,
            SUM(CASE WHEN payment_status='Completed' THEN 1 ELSE 0 END)  AS completed_cnt,
            SUM(CASE WHEN payment_status='Failed'    THEN 1 ELSE 0 END)   AS failed_cnt,
            SUM(CASE WHEN payment_status='Refunded'  THEN 1 ELSE 0 END)   AS refunded_cnt
        FROM stg_revenue
        GROUP BY 1, 2, 3
        ORDER BY 1
    """,

    'elt_genre_popularity': """
        CREATE TABLE IF NOT EXISTS elt_genre_popularity AS
        SELECT
            g.genre_name,
            COUNT(e.view_id)                                AS total_views,
            COUNT(DISTINCT e.user_id)                       AS unique_viewers,
            ROUND(AVG(CAST(e.completion_pct AS REAL)), 1)   AS avg_completion_pct,
            SUM(CAST(e.watch_duration_mins AS INTEGER))     AS total_watch_mins
        FROM elt_clean_events e
        JOIN stg_movies  m ON e.movie_id   = m.movie_id
        JOIN stg_genres  g ON m.genre_id   = g.genre_id
        GROUP BY g.genre_name
        ORDER BY total_views DESC
    """,

    'elt_user_lifetime_value': """
        CREATE TABLE IF NOT EXISTS elt_user_lifetime_value AS
        SELECT
            u.user_id,
            u.username,
            u.subscription_type,
            u.country,
            COUNT(DISTINCT e.view_id)                       AS total_sessions,
            SUM(CAST(e.watch_duration_mins AS INTEGER))     AS total_watch_mins,
            COALESCE(SUM(CAST(r.amount AS REAL)), 0)        AS lifetime_revenue,
            ROUND(AVG(CAST(e.completion_pct AS REAL)), 1)   AS avg_completion_pct,
            MIN(e.start_time)                               AS first_view_date,
            MAX(e.start_time)                               AS last_view_date
        FROM stg_users u
        LEFT JOIN elt_clean_events e ON u.user_id = e.user_id
        LEFT JOIN stg_revenue      r ON u.user_id = r.user_id
                                    AND r.payment_status = 'Completed'
        GROUP BY u.user_id, u.username, u.subscription_type, u.country
    """,
}


def run_sql_transforms(conn: sqlite3.Connection):
    logger.info("[ELT] STEP 2 – Applying SQL transformations ...")
    for table_name, sql in SQL_TRANSFORMS.items():
        try:
            conn.execute(f"DROP TABLE IF EXISTS {table_name}")
            conn.execute(sql)
            conn.commit()
            count = conn.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
            logger.info(f"  ✓ {table_name:35s}: {count:>10,} rows")
        except Exception as e:
            logger.error(f"  ❌ {table_name} failed: {e}")
            raise
    logger.info("[ELT] SQL transforms complete ✅")


# ── Step 3: Validate output ────────────────────────────────────
def validate(conn: sqlite3.Connection):
    logger.info("[ELT] STEP 3 – Validation checks ...")
    checks = [
        ("Users with valid email",
         "SELECT COUNT(*) FROM elt_clean_users WHERE email LIKE '%@%'"),
        ("Events with completion > 90% (completed)",
         "SELECT COUNT(*) FROM elt_clean_events WHERE is_completed = 1"),
        ("Revenue – total completed amount",
         "SELECT ROUND(SUM(total_revenue),2) FROM elt_revenue_summary"),
        ("Top genre by views",
         "SELECT genre_name FROM elt_genre_popularity LIMIT 1"),
        ("Users with lifetime revenue > 0",
         "SELECT COUNT(*) FROM elt_user_lifetime_value WHERE lifetime_revenue > 0"),
    ]
    for label, sql in checks:
        result = conn.execute(sql).fetchone()[0]
        logger.info(f"  ✓ {label}: {result}")
    logger.info("[ELT] Validation complete ✅")


# ── Main ───────────────────────────────────────────────────────
def main():
    start = datetime.now()
    logger.info("═" * 60)
    logger.info("  Movie Streaming Platform – ELT Pipeline")
    logger.info(f"  Run started: {start.strftime('%Y-%m-%d %H:%M:%S')}")
    logger.info(f"  Target DB  : {DB_PATH}")
    logger.info("═" * 60)

    conn = get_conn()
    load_raw(conn)
    run_sql_transforms(conn)
    validate(conn)
    conn.close()

    elapsed = (datetime.now() - start).total_seconds()
    logger.info("═" * 60)
    logger.info(f"  ✅  ELT Pipeline complete in {elapsed:.1f}s")
    logger.info("═" * 60)


if __name__ == '__main__':
    main()
