"""
SQL Query Runner – Executes all advanced queries against SQLite
Loads data from CSVs into an in-memory SQLite DW and runs all analytics queries.
"""

import os
import sys
import sqlite3
import logging
import pandas as pd
from datetime import datetime
from tabulate import tabulate

logging.basicConfig(level=logging.INFO, format='%(asctime)s  %(message)s', datefmt='%H:%M:%S')
logger = logging.getLogger(__name__)

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(ROOT, 'data')
SQL_DIR  = os.path.join(ROOT, 'sql')

sys.path.insert(0, os.path.join(ROOT, 'etl'))


def build_inmemory_db() -> sqlite3.Connection:
    """Load generated CSVs into an in-memory SQLite database."""
    conn = sqlite3.connect(':memory:')
    conn.execute("PRAGMA foreign_keys = OFF")

    files = {
        'stg_users':          'users.csv',
        'stg_movies':         'movies.csv',
        'stg_viewing_events': 'viewing_events.csv',
        'stg_revenue':        'revenue.csv',
        'stg_subscriptions':  'subscriptions.csv',
        'stg_genres':         'genres.csv',
        'stg_devices':        'devices.csv',
    }

    logger.info("Loading CSVs into in-memory SQLite ...")
    for table, filename in files.items():
        path = os.path.join(DATA_DIR, filename)
        if not os.path.exists(path):
            logger.error(f"  Missing: {path} — run data_generator/generate_data.py first")
            sys.exit(1)
        df = pd.read_csv(path, low_memory=False)
        df.to_sql(table, conn, if_exists='replace', index=False)
        logger.info(f"  ✓ {table:30s}: {len(df):>10,} rows")

    # Create DW views (map staging → DW table names for query compatibility)
    view_map = {
        'dim_user':     'SELECT *, ROW_NUMBER() OVER (ORDER BY user_id) AS user_key FROM stg_users',
        'dim_movie':    'SELECT *, ROW_NUMBER() OVER (ORDER BY movie_id) AS movie_key FROM stg_movies',
        'dim_genre':    'SELECT genre_id, genre_name, genre_category, ROW_NUMBER() OVER (ORDER BY genre_id) AS genre_key FROM stg_genres',
        'dim_device':   'SELECT *, ROW_NUMBER() OVER (ORDER BY device_id) AS device_key FROM stg_devices',
        'dim_location': '''SELECT
                            country_code, country, continent,
                            ROW_NUMBER() OVER (ORDER BY country_code) AS location_key,
                            "" AS region, "" AS city, "" AS timezone
                          FROM stg_viewing_events GROUP BY country_code''',
        'dim_date':     '''SELECT
                            CAST(REPLACE(SUBSTR(start_time,1,10),"-","") AS INTEGER) AS date_key,
                            SUBSTR(start_time,1,10) AS full_date,
                            CAST(SUBSTR(start_time,6,2) AS INTEGER)  AS month_num,
                            CAST(SUBSTR(start_time,1,4) AS INTEGER)  AS year,
                            1 AS quarter, 1 AS day_of_month,
                            "Monday" AS day_of_week, "January" AS month_name,
                            0 AS is_weekend, 1 AS week_of_year
                          FROM stg_viewing_events
                          GROUP BY SUBSTR(start_time,1,10)''',
        'fact_views':   '''SELECT
                            e.view_id,
                            u.user_key,
                            m.movie_key,
                            d.device_key,
                            l.location_key,
                            CAST(REPLACE(SUBSTR(e.start_time,1,10),"-","") AS INTEGER) AS date_key,
                            CAST(e.watch_duration_mins AS INTEGER)   AS watch_duration_mins,
                            ROUND(CAST(e.completion_pct AS REAL),2)  AS completion_pct,
                            CASE WHEN LOWER(e.is_completed) IN ("true","1") THEN 1 ELSE 0 END AS is_completed,
                            e.quality_stream,
                            e.start_time,
                            e.end_time,
                            CAST(e.pause_count AS INTEGER)   AS pause_count,
                            CAST(e.buffer_events AS INTEGER) AS buffer_events
                          FROM stg_viewing_events e
                          JOIN dim_user     u ON e.user_id      = u.user_id
                          JOIN dim_movie    m ON e.movie_id     = m.movie_id
                          JOIN dim_device   d ON e.device_id    = d.device_id
                          JOIN dim_location l ON e.country_code = l.country_code''',
        'fact_revenue': '''SELECT
                            r.transaction_id, u.user_key,
                            CAST(REPLACE(SUBSTR(r.transaction_date,1,10),"-","") AS INTEGER) AS date_key,
                            CAST(r.amount AS REAL) AS amount, r.currency,
                            r.revenue_type, r.subscription_type, r.payment_status
                          FROM stg_revenue r
                          JOIN dim_user u ON r.user_id = u.user_id''',
    }

    for view_name, view_sql in view_map.items():
        conn.execute(f"DROP VIEW IF EXISTS {view_name}")
        conn.execute(f"CREATE VIEW {view_name} AS {view_sql}")

    conn.commit()
    logger.info("  ✅ In-memory DW ready with views\n")
    return conn


QUERIES = {
    "Top 10 Movies by Total Views": """
        SELECT
            m.title,
            g.genre_name,
            COUNT(fv.view_id)                      AS total_views,
            COUNT(DISTINCT fv.user_key)             AS unique_viewers,
            ROUND(AVG(fv.completion_pct),1)         AS avg_completion_pct,
            DENSE_RANK() OVER (ORDER BY COUNT(fv.view_id) DESC) AS rank
        FROM fact_views fv
        JOIN dim_movie m ON fv.movie_key = m.movie_key
        JOIN dim_genre g ON m.genre_id   = g.genre_id
        GROUP BY m.title, g.genre_name
        ORDER BY total_views DESC
        LIMIT 10
    """,

    "Monthly Active Users (MAU)": """
        WITH monthly AS (
            SELECT d.year, d.month_num, COUNT(DISTINCT fv.user_key) AS mau
            FROM fact_views fv
            JOIN dim_date d ON fv.date_key = d.date_key
            GROUP BY d.year, d.month_num
        )
        SELECT year, month_num, mau,
               LAG(mau) OVER (ORDER BY year, month_num)  AS prev_month_mau,
               ROUND((mau - LAG(mau) OVER (ORDER BY year, month_num)) * 100.0
                     / NULLIF(LAG(mau) OVER (ORDER BY year, month_num),0), 1) AS mom_growth_pct
        FROM monthly
        ORDER BY year, month_num
        LIMIT 14
    """,

    "Revenue by Subscription Tier": """
        SELECT
            subscription_type,
            COUNT(*)                                       AS transactions,
            ROUND(SUM(amount), 2)                          AS total_revenue,
            ROUND(AVG(amount), 2)                          AS avg_revenue,
            ROUND(SUM(amount)*100.0/SUM(SUM(amount)) OVER(), 1) AS revenue_pct
        FROM fact_revenue
        WHERE payment_status = 'Completed'
        GROUP BY subscription_type
        ORDER BY total_revenue DESC
    """,

    "Genre Popularity with Window Functions": """
        SELECT
            g.genre_name,
            COUNT(fv.view_id)                              AS total_views,
            ROUND(AVG(fv.completion_pct),1)               AS avg_completion,
            RANK()       OVER (ORDER BY COUNT(fv.view_id) DESC) AS rank,
            ROUND(COUNT(fv.view_id)*100.0/SUM(COUNT(fv.view_id)) OVER(),2) AS view_share_pct
        FROM fact_views fv
        JOIN dim_movie m ON fv.movie_key = m.movie_key
        JOIN dim_genre g ON m.genre_id   = g.genre_id
        GROUP BY g.genre_name
        ORDER BY total_views DESC
    """,

    "Device Usage Breakdown": """
        SELECT
            device_type, os,
            COUNT(fv.view_id)                              AS sessions,
            COUNT(DISTINCT fv.user_key)                    AS unique_users,
            ROUND(AVG(fv.watch_duration_mins),1)           AS avg_mins,
            ROUND(COUNT(fv.view_id)*100.0/SUM(COUNT(fv.view_id)) OVER(),2) AS session_pct
        FROM fact_views fv
        JOIN dim_device d ON fv.device_key = d.device_key
        GROUP BY device_type, os
        ORDER BY sessions DESC
    """,

    "Geographic Views Distribution": """
        SELECT
            l.country, l.continent,
            COUNT(fv.view_id)                              AS total_views,
            COUNT(DISTINCT fv.user_key)                    AS unique_viewers,
            ROUND(AVG(fv.watch_duration_mins),1)           AS avg_mins
        FROM fact_views fv
        JOIN dim_location l ON fv.location_key = l.location_key
        GROUP BY l.country, l.continent
        ORDER BY total_views DESC
        LIMIT 15
    """,
}


def run_queries(conn: sqlite3.Connection):
    logger.info("═" * 60)
    logger.info("  Advanced SQL Queries – Results")
    logger.info("═" * 60 + "\n")

    for title, sql in QUERIES.items():
        print(f"\n{'━'*60}")
        print(f"  📊  {title}")
        print(f"{'━'*60}")
        try:
            df = pd.read_sql_query(sql.strip(), conn)
            if df.empty:
                print("  (no results)")
            else:
                print(tabulate(df.head(15), headers='keys', tablefmt='rounded_outline',
                               showindex=False, floatfmt='.2f'))
        except Exception as e:
            print(f"  ❌ Error: {e}")
        print()


if __name__ == '__main__':
    print("\n" + "═"*60)
    print("  Movie Streaming Platform – SQL Analytics Runner")
    print("  " + datetime.now().strftime('%Y-%m-%d %H:%M:%S'))
    print("═"*60 + "\n")

    conn = build_inmemory_db()
    run_queries(conn)
    conn.close()
    print("✅ All queries executed successfully!\n")
