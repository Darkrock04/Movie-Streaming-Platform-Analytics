"""
Apache Spark – Batch Processing
Loads CSV files, runs aggregations and user segmentation, writes Parquet output.
"""

import os
import sys

# ── Spark Session setup ────────────────────────────────────────
try:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window
    from pyspark.sql.types import (
        StructType, StructField, StringType, IntegerType,
        DoubleType, BooleanType, TimestampType
    )
except ImportError:
    print("PySpark not installed. Run: pip install pyspark")
    sys.exit(1)

ROOT       = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR   = os.path.join(ROOT, 'data')
OUTPUT_DIR = os.path.join(ROOT, 'spark_output')
os.makedirs(OUTPUT_DIR, exist_ok=True)


def create_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("MovieStreamingAnalytics_Batch")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.adaptive.enabled", "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
        .config("spark.driver.memory", "2g")
        .config("spark.executor.memory", "2g")
        .getOrCreate()
    )


# ── Schema Definitions ─────────────────────────────────────────
EVENTS_SCHEMA = StructType([
    StructField("view_id",             StringType(),  False),
    StructField("user_id",             StringType(),  False),
    StructField("movie_id",            StringType(),  False),
    StructField("device_id",           StringType(),  False),
    StructField("country_code",        StringType(),  True),
    StructField("country",             StringType(),  True),
    StructField("continent",           StringType(),  True),
    StructField("watch_duration_mins", IntegerType(), True),
    StructField("completion_pct",      DoubleType(),  True),
    StructField("is_completed",        StringType(),  True),
    StructField("quality_stream",      StringType(),  True),
    StructField("start_time",          StringType(),  True),
    StructField("end_time",            StringType(),  True),
    StructField("pause_count",         IntegerType(), True),
    StructField("buffer_events",       IntegerType(), True),
])

USERS_SCHEMA = StructType([
    StructField("user_id",            StringType(),  False),
    StructField("username",           StringType(),  True),
    StructField("email",              StringType(),  True),
    StructField("phone",              StringType(),  True),
    StructField("country",            StringType(),  True),
    StructField("country_code",       StringType(),  True),
    StructField("city",               StringType(),  True),
    StructField("age",                IntegerType(), True),
    StructField("age_group",          StringType(),  True),
    StructField("gender",             StringType(),  True),
    StructField("subscription_type",  StringType(),  True),
    StructField("registration_date",  StringType(),  True),
    StructField("is_active",          StringType(),  True),
    StructField("effective_start",    StringType(),  True),
    StructField("effective_end",      StringType(),  True),
    StructField("is_current",         StringType(),  True),
])

MOVIES_SCHEMA = StructType([
    StructField("movie_id",            StringType(),   False),
    StructField("title",               StringType(),   True),
    StructField("genre_id",            IntegerType(),  True),
    StructField("release_year",        IntegerType(),  True),
    StructField("director",            StringType(),   True),
    StructField("rating",              StringType(),   True),
    StructField("imdb_score",          DoubleType(),   True),
    StructField("duration_minutes",    IntegerType(),  True),
    StructField("language",            StringType(),   True),
    StructField("content_type",        StringType(),   True),
    StructField("production_country",  StringType(),   True),
])


def load_data(spark: SparkSession):
    """Load CSVs into Spark DataFrames."""
    print("\n[SPARK] Loading CSV data ...")
    events = spark.read.csv(os.path.join(DATA_DIR, 'viewing_events.csv'),
                             header=True, schema=EVENTS_SCHEMA)
    users  = spark.read.csv(os.path.join(DATA_DIR, 'users.csv'),
                             header=True, schema=USERS_SCHEMA)
    movies = spark.read.csv(os.path.join(DATA_DIR, 'movies.csv'),
                             header=True, schema=MOVIES_SCHEMA)
    genres = spark.read.csv(os.path.join(DATA_DIR, 'genres.csv'), header=True)
    events = events.cache()
    print(f"  ✓ Events: {events.count():,}")
    print(f"  ✓ Users:  {users.count():,}")
    print(f"  ✓ Movies: {movies.count():,}")
    return events, users, movies, genres


# ── Job 1: Top Movies by Views ─────────────────────────────────
def job_top_movies(events, movies, genres):
    print("\n[JOB 1] Top 20 Movies by Total Views ...")
    result = (
        events
        .groupBy("movie_id")
        .agg(
            F.count("view_id").alias("total_views"),
            F.countDistinct("user_id").alias("unique_viewers"),
            F.avg("completion_pct").alias("avg_completion_pct"),
            F.avg("watch_duration_mins").alias("avg_watch_mins"),
        )
        .join(movies.select("movie_id","title","genre_id","imdb_score"), "movie_id")
        .join(genres.select("genre_id","genre_name"), "genre_id")
        .withColumn("rank", F.dense_rank().over(
            Window.orderBy(F.desc("total_views"))
        ))
        .orderBy("rank")
        .limit(20)
    )
    result.show(20, truncate=40)
    out = os.path.join(OUTPUT_DIR, 'top_movies')
    result.coalesce(1).write.mode("overwrite").parquet(out)
    print(f"  ✓ Written to {out}")
    return result


# ── Job 2: Daily Active Users (DAU) ───────────────────────────
def job_daily_active_users(events):
    print("\n[JOB 2] Daily Active Users (DAU) ...")
    result = (
        events
        .withColumn("event_date", F.to_date("start_time"))
        .groupBy("event_date")
        .agg(
            F.countDistinct("user_id").alias("dau"),
            F.count("view_id").alias("total_sessions"),
            F.avg("watch_duration_mins").alias("avg_watch_mins"),
        )
        .withColumn("rolling_7d_avg_dau",
            F.avg("dau").over(
                Window.orderBy("event_date")
                .rowsBetween(-6, 0)
            )
        )
        .orderBy("event_date")
    )
    result.show(15, truncate=False)
    out = os.path.join(OUTPUT_DIR, 'daily_active_users')
    result.coalesce(1).write.mode("overwrite").parquet(out)
    print(f"  ✓ Written to {out}")


# ── Job 3: Genre Popularity ────────────────────────────────────
def job_genre_popularity(events, movies, genres):
    print("\n[JOB 3] Genre Popularity ...")
    result = (
        events
        .join(movies.select("movie_id","genre_id"), "movie_id")
        .join(genres.select("genre_id","genre_name"), "genre_id")
        .groupBy("genre_name")
        .agg(
            F.count("view_id").alias("total_views"),
            F.countDistinct("user_id").alias("unique_viewers"),
            F.avg("completion_pct").alias("avg_completion_pct"),
            F.sum("watch_duration_mins").alias("total_watch_mins"),
        )
        .withColumn("view_share_pct",
            F.round(
                F.col("total_views") / F.sum("total_views").over(Window.partitionBy()) * 100,
                2
            )
        )
        .orderBy(F.desc("total_views"))
    )
    result.show(15, truncate=False)
    out = os.path.join(OUTPUT_DIR, 'genre_popularity')
    result.coalesce(1).write.mode("overwrite").parquet(out)
    print(f"  ✓ Written to {out}")


# ── Job 4: User Segmentation by Watch Time ────────────────────
def job_user_segmentation(events, users):
    print("\n[JOB 4] User Segmentation by Watch Time (Quartiles) ...")
    user_watch = (
        events
        .groupBy("user_id")
        .agg(
            F.sum("watch_duration_mins").alias("total_watch_mins"),
            F.count("view_id").alias("total_sessions"),
            F.avg("completion_pct").alias("avg_completion_pct"),
        )
    )

    # NTILE-style quartile using percent_rank
    w = Window.orderBy(F.desc("total_watch_mins"))
    user_watch = user_watch.withColumn("watch_quartile",
        F.when(F.percent_rank().over(w) <= 0.25, "Q1 - Heavy Viewer")
         .when(F.percent_rank().over(w) <= 0.50, "Q2 - Regular Viewer")
         .when(F.percent_rank().over(w) <= 0.75, "Q3 - Casual Viewer")
         .otherwise("Q4 - Light Viewer")
    )

    result = (
        user_watch
        .join(users.select("user_id","subscription_type","country","age_group"), "user_id")
        .orderBy(F.desc("total_watch_mins"))
    )
    result.show(15, truncate=False)
    out = os.path.join(OUTPUT_DIR, 'user_segmentation')
    result.coalesce(1).write.mode("overwrite").parquet(out)
    print(f"  ✓ Written to {out}")

    # Segment summary
    segment_summary = (
        result
        .groupBy("watch_quartile", "subscription_type")
        .agg(
            F.count("user_id").alias("user_count"),
            F.avg("total_watch_mins").alias("avg_watch_mins"),
        )
        .orderBy("watch_quartile", "subscription_type")
    )
    print("\n  [Segment Summary]")
    segment_summary.show(20, truncate=False)


# ── Job 5: Geographic Analytics ───────────────────────────────
def job_geographic(events):
    print("\n[JOB 5] Geographic Views Analytics ...")
    result = (
        events
        .groupBy("country", "continent")
        .agg(
            F.count("view_id").alias("total_views"),
            F.countDistinct("user_id").alias("unique_users"),
            F.avg("watch_duration_mins").alias("avg_watch_mins"),
            F.avg("completion_pct").alias("avg_completion_pct"),
        )
        .withColumn("view_rank",
            F.rank().over(Window.orderBy(F.desc("total_views")))
        )
        .orderBy("view_rank")
        .limit(15)
    )
    result.show(15, truncate=False)
    out = os.path.join(OUTPUT_DIR, 'geographic_analytics')
    result.coalesce(1).write.mode("overwrite").parquet(out)
    print(f"  ✓ Written to {out}")


# ── Main ───────────────────────────────────────────────────────
if __name__ == '__main__':
    import time
    t0 = time.time()
    print("═" * 60)
    print("  Movie Streaming Platform – Spark Batch Processing")
    print("═" * 60)

    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")

    events, users, movies, genres = load_data(spark)
    job_top_movies(events, movies, genres)
    job_daily_active_users(events)
    job_genre_popularity(events, movies, genres)
    job_user_segmentation(events, users)
    job_geographic(events)

    elapsed = time.time() - t0
    print(f"\n═" * 60)
    print(f"  ✅ Spark Batch Jobs complete in {elapsed:.1f}s")
    print(f"  Output written to: {OUTPUT_DIR}")
    print("═" * 60)

    spark.stop()
