"""
ETL Pipeline – Extract Layer
Reads CSV files from the data/ directory, validates schemas, and returns pandas DataFrames.
"""

import os
import pandas as pd
import logging
from datetime import datetime

logger = logging.getLogger(__name__)

DATA_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), '..', 'data')

# Expected column schemas for validation
EXPECTED_SCHEMAS = {
    'users': ['user_id', 'username', 'email', 'phone', 'country', 'country_code',
              'city', 'age', 'age_group', 'gender', 'subscription_type',
              'registration_date', 'is_active', 'effective_start', 'effective_end', 'is_current'],
    'movies': ['movie_id', 'title', 'genre_id', 'release_year', 'director',
               'rating', 'imdb_score', 'duration_minutes', 'language',
               'content_type', 'production_country'],
    'viewing_events': ['view_id', 'user_id', 'movie_id', 'device_id',
                       'country_code', 'country', 'continent',
                       'watch_duration_mins', 'completion_pct', 'is_completed',
                       'quality_stream', 'start_time', 'end_time',
                       'pause_count', 'buffer_events'],
    'subscriptions': ['subscription_id', 'user_id', 'subscription_type', 'monthly_fee',
                      'is_active', 'start_date', 'end_date', 'payment_method', 'auto_renewal'],
    'revenue': ['transaction_id', 'user_id', 'amount', 'currency', 'revenue_type',
                'subscription_type', 'payment_status', 'transaction_date'],
    'genres': ['genre_id', 'genre_name', 'genre_category'],
    'devices': ['device_id', 'device_type', 'os', 'browser', 'is_mobile'],
}


def _validate_schema(df: pd.DataFrame, name: str) -> bool:
    """Validate that the DataFrame contains all expected columns."""
    expected = EXPECTED_SCHEMAS.get(name, [])
    missing = set(expected) - set(df.columns)
    if missing:
        logger.warning(f"[EXTRACT] '{name}' missing columns: {missing}")
        return False
    return True


def extract_csv(name: str, filename: str = None, nrows: int = None) -> pd.DataFrame:
    """
    Extract a single CSV file into a DataFrame.
    Args:
        name: Logical dataset name (used for schema validation key)
        filename: File name in DATA_DIR (defaults to name + '.csv')
        nrows: Optional row limit (for testing)
    Returns:
        Validated pandas DataFrame
    """
    filename = filename or f"{name}.csv"
    filepath = os.path.join(DATA_DIR, filename)

    if not os.path.exists(filepath):
        raise FileNotFoundError(f"[EXTRACT] File not found: {filepath}\n"
                                f"  → Run: python data_generator/generate_data.py first")

    logger.info(f"[EXTRACT] Reading {filename} ...")
    df = pd.read_csv(filepath, nrows=nrows, low_memory=False)
    rows = len(df)
    logger.info(f"[EXTRACT] {filename}: {rows:,} rows, {len(df.columns)} columns")

    _validate_schema(df, name)
    return df


def extract_all(nrows: int = None) -> dict:
    """
    Extract all source CSV files. Returns dict of {name: DataFrame}.
    """
    datasets = {}
    start = datetime.now()
    logger.info("[EXTRACT] ═══ Starting extraction phase ═══")

    for name in EXPECTED_SCHEMAS:
        try:
            datasets[name] = extract_csv(name, nrows=nrows)
        except FileNotFoundError as e:
            logger.error(str(e))
            raise

    elapsed = (datetime.now() - start).total_seconds()
    total_rows = sum(len(df) for df in datasets.values())
    logger.info(f"[EXTRACT] ═══ Extraction complete: {total_rows:,} total rows in {elapsed:.1f}s ═══")
    return datasets
