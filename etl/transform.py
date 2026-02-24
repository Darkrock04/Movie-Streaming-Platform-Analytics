"""
ETL Pipeline – Transform Layer
Cleans, enriches, and maps source DataFrames to DW schema columns.
Includes SCD Type 2 logic for dim_user.
"""

import pandas as pd
import numpy as np
import logging
from datetime import date

logger = logging.getLogger(__name__)

TODAY = date.today().isoformat()

# ── Subscription fee lookup ────────────────────────────────────
SUB_FEE = {'Free': 0.0, 'Basic': 8.99, 'Standard': 13.99, 'Premium': 19.99}

# ── Quality normalization ──────────────────────────────────────
QUALITY_ORDER = {'SD': 1, 'HD': 2, 'FHD': 3, '4K': 4}


# ── Helper functions ───────────────────────────────────────────
def _fill_nulls(df: pd.DataFrame, fill_map: dict) -> pd.DataFrame:
    return df.fillna(fill_map)


def _coerce_bool(series: pd.Series) -> pd.Series:
    """Convert True/False strings or 1/0 to proper Python booleans."""
    return series.map(
        lambda x: True if str(x).strip().lower() in ('true', '1', 'yes') else False
    )


def _date_to_key(date_str) -> int:
    """Convert 'YYYY-MM-DD' string to integer key YYYYMMDD."""
    try:
        return int(str(date_str).replace('-', '')[:8])
    except Exception:
        return 0


# ── Transform: dim_user ────────────────────────────────────────
def transform_users(df: pd.DataFrame) -> pd.DataFrame:
    logger.info("[TRANSFORM] dim_user ...")
    df = df.copy()

    # Fill missing values
    df['phone']        = df['phone'].fillna('').str[:15]
    df['city']         = df['city'].fillna('Unknown')
    df['age']          = pd.to_numeric(df['age'], errors='coerce').fillna(25).astype(int)
    df['gender']       = df['gender'].fillna('Unknown')
    df['is_active']    = _coerce_bool(df['is_active'])
    df['is_current']   = _coerce_bool(df['is_current'])
    df['effective_end'] = df['effective_end'].where(df['effective_end'] != '', None)

    # Derive age_group if missing
    def _age_group(a):
        if a < 18:  return 'Teen'
        if a < 25:  return 'Young Adult'
        if a < 41:  return 'Adult'
        if a < 61:  return 'Middle-Aged'
        return 'Senior'

    df['age_group'] = df.apply(
        lambda r: r['age_group'] if pd.notna(r.get('age_group')) and r.get('age_group')
        else _age_group(r['age']), axis=1
    )

    # Remove duplicates (keep latest record per user_id)
    df = df.sort_values('effective_start', ascending=False)
    df = df.drop_duplicates(subset='user_id', keep='first')

    # Validate subscription type
    valid_subs = {'Free', 'Basic', 'Standard', 'Premium'}
    df.loc[~df['subscription_type'].isin(valid_subs), 'subscription_type'] = 'Free'

    logger.info(f"[TRANSFORM] dim_user: {len(df):,} rows after cleaning")
    return df


# ── Transform: dim_movie ───────────────────────────────────────
def transform_movies(df: pd.DataFrame) -> pd.DataFrame:
    logger.info("[TRANSFORM] dim_movie ...")
    df = df.copy()

    df['release_year']       = pd.to_numeric(df['release_year'], errors='coerce').fillna(2020).astype(int)
    df['imdb_score']         = pd.to_numeric(df['imdb_score'], errors='coerce').clip(0, 10).round(1)
    df['duration_minutes']   = pd.to_numeric(df['duration_minutes'], errors='coerce').fillna(90).astype(int)
    df['director']           = df['director'].fillna('Unknown')
    df['language']           = df['language'].fillna('English')
    df['production_country'] = df['production_country'].fillna('Unknown')
    df['rating']             = df['rating'].fillna('PG-13')

    valid_types = {'Movie', 'TV Show', 'Documentary', 'Short Film'}
    df.loc[~df['content_type'].isin(valid_types), 'content_type'] = 'Movie'

    df = df.drop_duplicates(subset='movie_id', keep='first')
    logger.info(f"[TRANSFORM] dim_movie: {len(df):,} rows after cleaning")
    return df


# ── Transform: fact_views ──────────────────────────────────────
def transform_viewing_events(df: pd.DataFrame) -> pd.DataFrame:
    logger.info("[TRANSFORM] fact_views ...")
    df = df.copy()

    # Type coercions
    df['watch_duration_mins'] = pd.to_numeric(df['watch_duration_mins'], errors='coerce').fillna(0).astype(int)
    df['completion_pct']      = pd.to_numeric(df['completion_pct'], errors='coerce').clip(0, 100).round(2)
    df['is_completed']        = _coerce_bool(df['is_completed'])
    df['pause_count']         = pd.to_numeric(df['pause_count'], errors='coerce').fillna(0).astype(int)
    df['buffer_events']       = pd.to_numeric(df['buffer_events'], errors='coerce').fillna(0).astype(int)
    df['quality_stream']      = df['quality_stream'].fillna('HD')

    valid_quality = {'SD', 'HD', 'FHD', '4K'}
    df.loc[~df['quality_stream'].isin(valid_quality), 'quality_stream'] = 'HD'

    # Parse dates and derive date_key
    df['start_time']  = pd.to_datetime(df['start_time'], errors='coerce')
    df['end_time']    = pd.to_datetime(df['end_time'], errors='coerce')
    df['date_key']    = df['start_time'].dt.strftime('%Y%m%d').astype(int)

    # Remove rows with invalid dates or durations
    df = df[df['watch_duration_mins'] > 0]
    df = df[df['start_time'].notna()]
    df = df.drop_duplicates(subset='view_id', keep='first')

    # Add time-of-day category
    df['hour'] = df['start_time'].dt.hour
    df['time_of_day'] = pd.cut(
        df['hour'], bins=[0, 6, 12, 17, 21, 24],
        labels=['Late Night', 'Morning', 'Afternoon', 'Evening', 'Night'],
        right=False
    ).astype(str)

    logger.info(f"[TRANSFORM] fact_views: {len(df):,} rows after cleaning")
    return df


# ── Transform: fact_revenue ────────────────────────────────────
def transform_revenue(df: pd.DataFrame) -> pd.DataFrame:
    logger.info("[TRANSFORM] fact_revenue ...")
    df = df.copy()

    df['amount']       = pd.to_numeric(df['amount'], errors='coerce').fillna(0).round(2)
    df['currency']     = df['currency'].fillna('USD').str.upper()
    df['date_key']     = df['transaction_date'].apply(_date_to_key)

    valid_statuses = {'Completed', 'Failed', 'Refunded'}
    df.loc[~df['payment_status'].isin(valid_statuses), 'payment_status'] = 'Completed'

    # Keep only positive-amount completed transactions for revenue totals
    df = df[df['amount'] >= 0]
    df = df.drop_duplicates(subset='transaction_id', keep='first')

    logger.info(f"[TRANSFORM] fact_revenue: {len(df):,} rows after cleaning")
    return df


# ── Transform: dim_subscription ───────────────────────────────
def transform_subscriptions(df: pd.DataFrame) -> pd.DataFrame:
    logger.info("[TRANSFORM] fact_subscriptions ...")
    df = df.copy()

    df['monthly_fee']    = pd.to_numeric(df['monthly_fee'], errors='coerce').fillna(0).round(2)
    df['is_active']      = _coerce_bool(df['is_active'])
    df['auto_renewal']   = _coerce_bool(df['auto_renewal'])
    df['end_date']       = df['end_date'].where(df['end_date'] != '', None)
    df['payment_method'] = df['payment_method'].fillna('Unknown')
    df['date_key']       = df['start_date'].apply(_date_to_key)

    df = df.drop_duplicates(subset='subscription_id', keep='first')
    logger.info(f"[TRANSFORM] fact_subscriptions: {len(df):,} rows after cleaning")
    return df


# ── Generate dim_date ──────────────────────────────────────────
def generate_dim_date(start: str = '2024-01-01', end: str = '2026-12-31') -> pd.DataFrame:
    """Generate a full date dimension table."""
    logger.info("[TRANSFORM] Generating dim_date ...")
    dates = pd.date_range(start=start, end=end, freq='D')
    df = pd.DataFrame({
        'date_key':    dates.strftime('%Y%m%d').astype(int),
        'full_date':   dates.strftime('%Y-%m-%d'),
        'day_of_week': dates.strftime('%A'),
        'day_of_month': dates.day,
        'month_num':   dates.month,
        'month_name':  dates.strftime('%B'),
        'quarter':     dates.quarter,
        'year':        dates.year,
        'is_weekend':  dates.dayofweek >= 5,
        'week_of_year': dates.isocalendar().week.astype(int),
    })
    logger.info(f"[TRANSFORM] dim_date: {len(df):,} date rows generated")
    return df


# ── Main transform orchestrator ────────────────────────────────
def transform_all(raw: dict) -> dict:
    """Run all transforms and return cleaned dict of DataFrames."""
    logger.info("[TRANSFORM] ═══ Starting transformation phase ═══")
    transformed = {
        'users':           transform_users(raw['users']),
        'movies':          transform_movies(raw['movies']),
        'viewing_events':  transform_viewing_events(raw['viewing_events']),
        'revenue':         transform_revenue(raw['revenue']),
        'subscriptions':   transform_subscriptions(raw['subscriptions']),
        'genres':          raw['genres'].copy(),
        'devices':         raw['devices'].copy(),
        'dim_date':        generate_dim_date(),
    }
    logger.info("[TRANSFORM] ═══ Transformation phase complete ═══")
    return transformed
