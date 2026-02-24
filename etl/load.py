"""
ETL Pipeline – Load Layer
Loads transformed DataFrames into SQLite (simulating target Data Warehouse).
Supports upsert logic, batch commits, and foreign key references.
"""

import os
import sqlite3
import logging
import pandas as pd
from datetime import datetime

logger = logging.getLogger(__name__)

DB_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'data', 'streaming_dw.db')
BATCH_SIZE = 5000


def get_connection() -> sqlite3.Connection:
    """Create and return a SQLite connection with foreign keys enabled."""
    conn = sqlite3.connect(DB_PATH)
    conn.execute("PRAGMA foreign_keys = ON")
    conn.execute("PRAGMA journal_mode = WAL")
    conn.execute("PRAGMA synchronous = NORMAL")
    return conn


def _run_ddl(conn: sqlite3.Connection, sql_file: str):
    """Execute a SQL DDL file against the connection."""
    sql_path = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'sql', sql_file)
    with open(sql_path, 'r') as f:
        sql = f.read()
    # Strip comment-only lines and execute valid statements
    statements = [s.strip() for s in sql.split(';') if s.strip()]
    for stmt in statements:
        if stmt and not stmt.startswith('--'):
            try:
                conn.execute(stmt)
            except sqlite3.OperationalError as e:
                if 'already exists' not in str(e).lower():
                    logger.debug(f"DDL skip: {e}")
    conn.commit()
    logger.info(f"[LOAD] DDL applied: {sql_file}")


def initialize_schema(conn: sqlite3.Connection):
    """Apply star schema DDL to create tables if not exists."""
    _run_ddl(conn, '01_schema_star.sql')


def _upsert_df(conn: sqlite3.Connection, df: pd.DataFrame, table: str,
               pk_col: str, batch_size: int = BATCH_SIZE):
    """
    Insert or replace rows into a SQLite table in batches.
    Uses INSERT OR REPLACE strategy for simple upsert.
    """
    if df.empty:
        logger.warning(f"[LOAD] {table}: DataFrame is empty, skipping.")
        return 0

    total = 0
    df = df.where(pd.notnull(df), None)   # Convert NaN → None for SQLite

    cols = list(df.columns)
    placeholders = ','.join(['?'] * len(cols))
    sql = f"INSERT OR REPLACE INTO {table} ({','.join(cols)}) VALUES ({placeholders})"

    for i in range(0, len(df), batch_size):
        batch = df.iloc[i:i + batch_size]
        rows = [tuple(r) for r in batch.itertuples(index=False, name=None)]
        try:
            conn.executemany(sql, rows)
            conn.commit()
            total += len(rows)
        except Exception as e:
            logger.error(f"[LOAD] {table} batch {i//batch_size + 1} failed: {e}")
            conn.rollback()
            raise

    logger.info(f"[LOAD] {table}: {total:,} rows loaded")
    return total


def load_dim_date(conn: sqlite3.Connection, df: pd.DataFrame) -> int:
    return _upsert_df(conn, df[['date_key','full_date','day_of_week','day_of_month',
                                 'month_num','month_name','quarter','year',
                                 'is_weekend','week_of_year']],
                      'dim_date', 'date_key')


def load_dim_genre(conn: sqlite3.Connection, df: pd.DataFrame) -> int:
    df = df.rename(columns={'genre_id': 'genre_id'})
    df['genre_key'] = range(1, len(df) + 1)
    return _upsert_df(conn, df[['genre_id', 'genre_name', 'genre_category']],
                      'dim_genre', 'genre_id')


def load_dim_user(conn: sqlite3.Connection, df: pd.DataFrame) -> int:
    cols = ['user_id','username','email','phone','country','city','age','age_group',
            'gender','subscription_type','registration_date','is_active',
            'effective_start','effective_end','is_current']
    return _upsert_df(conn, df[cols], 'dim_user', 'user_id')


def load_dim_movie(conn: sqlite3.Connection, df: pd.DataFrame) -> int:
    cols = ['movie_id','title','genre_id','release_year','director','rating',
            'imdb_score','duration_minutes','language','content_type','production_country']
    return _upsert_df(conn, df[cols], 'dim_movie', 'movie_id')


def load_dim_device(conn: sqlite3.Connection, df: pd.DataFrame) -> int:
    cols = ['device_id','device_type','os','browser','is_mobile']
    return _upsert_df(conn, df[cols], 'dim_device', 'device_id')


def load_dim_location(conn: sqlite3.Connection, events: pd.DataFrame) -> int:
    """Derive dim_location from unique (country_code, country, continent) combos in events."""
    loc = events[['country_code','country','continent']].drop_duplicates().reset_index(drop=True)
    loc.columns = ['country_code', 'country', 'continent']
    loc['region']   = ''
    loc['city']     = ''
    loc['timezone'] = ''
    return _upsert_df(conn, loc, 'dim_location',
                      'country_code',
                      batch_size=500)


def load_fact_views(conn: sqlite3.Connection, events: pd.DataFrame,
                    user_map: dict, movie_map: dict,
                    device_map: dict, location_map: dict) -> int:
    """
    Map source IDs to surrogate keys and load fact_views.
    Maps: user_id→user_key, movie_id→movie_key, device_id→device_key, country_code→location_key
    """
    df = events.copy()
    df['user_key']     = df['user_id'].map(user_map)
    df['movie_key']    = df['movie_id'].map(movie_map)
    df['device_key']   = df['device_id'].map(device_map)
    df['location_key'] = df['country_code'].map(location_map)

    # Drop rows with unmapped foreign keys
    before = len(df)
    df = df.dropna(subset=['user_key', 'movie_key', 'device_key', 'location_key'])
    dropped = before - len(df)
    if dropped:
        logger.warning(f"[LOAD] fact_views: dropped {dropped:,} rows with unmapped FKs")

    df[['user_key','movie_key','device_key','location_key']] = \
        df[['user_key','movie_key','device_key','location_key']].astype(int)

    cols = ['user_key','movie_key','device_key','location_key','date_key',
            'watch_duration_mins','completion_pct','is_completed',
            'quality_stream','start_time','end_time','pause_count','buffer_events']
    df['start_time'] = df['start_time'].astype(str)
    df['end_time']   = df['end_time'].astype(str)
    return _upsert_df(conn, df[cols], 'fact_views', 'view_id')


def load_fact_revenue(conn: sqlite3.Connection, revenue: pd.DataFrame,
                      user_map: dict) -> int:
    df = revenue.copy()
    df['user_key'] = df['user_id'].map(user_map)
    df = df.dropna(subset=['user_key'])
    df['user_key'] = df['user_key'].astype(int)

    cols = ['user_key','date_key','amount','currency','revenue_type',
            'subscription_type','payment_status','transaction_id']
    return _upsert_df(conn, df[cols], 'fact_revenue', 'transaction_id')


def build_id_maps(conn: sqlite3.Connection) -> tuple:
    """
    After loading dimensions, build {source_id → surrogate_key} maps
    by querying the database.
    """
    def _query_map(sql):
        return dict(conn.execute(sql).fetchall())

    user_map     = _query_map("SELECT user_id, user_key FROM dim_user")
    movie_map    = _query_map("SELECT movie_id, movie_key FROM dim_movie")
    device_map   = _query_map("SELECT device_id, device_key FROM dim_device")
    location_map = _query_map("SELECT country_code, location_key FROM dim_location")

    return user_map, movie_map, device_map, location_map


def load_all(transformed: dict) -> dict:
    """Orchestrates all load calls. Returns row-count audit dict."""
    conn = get_connection()
    logger.info("[LOAD] ═══ Starting load phase ═══")
    logger.info(f"[LOAD] Target database: {DB_PATH}")

    initialize_schema(conn)

    counts = {}
    counts['dim_date']     = load_dim_date(conn, transformed['dim_date'])
    counts['dim_genre']    = load_dim_genre(conn, transformed['genres'])
    counts['dim_user']     = load_dim_user(conn, transformed['users'])
    counts['dim_movie']    = load_dim_movie(conn, transformed['movies'])
    counts['dim_device']   = load_dim_device(conn, transformed['devices'])
    counts['dim_location'] = load_dim_location(conn, transformed['viewing_events'])

    # Build surrogate key maps from loaded dimensions
    user_map, movie_map, device_map, location_map = build_id_maps(conn)

    counts['fact_views']   = load_fact_views(
        conn, transformed['viewing_events'],
        user_map, movie_map, device_map, location_map
    )
    counts['fact_revenue'] = load_fact_revenue(conn, transformed['revenue'], user_map)

    conn.close()
    logger.info("[LOAD] ═══ Load phase complete ═══")
    return counts
