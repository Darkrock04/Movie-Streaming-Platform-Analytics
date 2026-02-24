"""
Apache Spark – Structured Streaming
Simulates real-time movie viewing event processing using Spark Structured Streaming.
Uses rate source (built-in) to simulate continuous event ingestion.
Demonstrates windowed aggregations, watermarking, and stateful processing.
"""

import os
import sys
import time

try:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import (
        StructType, StructField, StringType, IntegerType, DoubleType, TimestampType
    )
except ImportError:
    print("PySpark not installed. Run: pip install pyspark")
    sys.exit(1)

ROOT       = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
OUTPUT_DIR = os.path.join(ROOT, 'spark_output', 'streaming')
CHECKPOINT = os.path.join(ROOT, 'spark_output', 'streaming_checkpoint')
os.makedirs(OUTPUT_DIR, exist_ok=True)
os.makedirs(CHECKPOINT, exist_ok=True)


def create_spark() -> SparkSession:
    return (
        SparkSession.builder
        .appName("MovieStreamingAnalytics_Streaming")
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.streaming.schemaInference", "true")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )


# ── Simulated Event Schema ─────────────────────────────────────
# We use the Spark rate source + UDFs to generate realistic event data.
EVENT_SCHEMA = StructType([
    StructField("event_time",          TimestampType(), True),
    StructField("user_id",             StringType(),    True),
    StructField("movie_id",            StringType(),    True),
    StructField("country",             StringType(),    True),
    StructField("device_type",         StringType(),    True),
    StructField("watch_duration_mins", IntegerType(),   True),
    StructField("completion_pct",      DoubleType(),    True),
    StructField("genre",               StringType(),    True),
    StructField("subscription_type",   StringType(),    True),
])

GENRES      = ['Action', 'Drama', 'Comedy', 'Thriller', 'Sci-Fi', 'Horror', 'Romance', 'Documentary']
COUNTRIES   = ['US', 'IN', 'GB', 'CA', 'DE', 'BR', 'AU', 'JP', 'FR', 'MX']
DEVICES     = ['Mobile', 'Desktop', 'Smart TV', 'Tablet', 'Console']
SUB_TYPES   = ['Free', 'Basic', 'Standard', 'Premium']


def create_streaming_df(spark: SparkSession):
    """
    Create a streaming DataFrame from rate source with simulated movie events.
    rate source emits (timestamp, value) at a configurable rows-per-second.
    """
    rate_df = (
        spark.readStream
        .format("rate")
        .option("rowsPerSecond", 50)
        .option("numPartitions", 4)
        .load()
    )

    # Transform rate source into realistic viewing events using deterministic UDFs
    enriched = (
        rate_df
        .withColumn("event_time",     F.col("timestamp"))
        .withColumn("user_id",        F.concat(F.lit("U"), (F.col("value") % 10000).cast("string")))
        .withColumn("movie_id",       F.concat(F.lit("M"), (F.col("value") % 2000).cast("string")))
        .withColumn("country",        F.element_at(F.array(*[F.lit(c) for c in COUNTRIES]),
                                                    (F.col("value") % len(COUNTRIES) + 1).cast("int")))
        .withColumn("device_type",    F.element_at(F.array(*[F.lit(d) for d in DEVICES]),
                                                    (F.col("value") % len(DEVICES) + 1).cast("int")))
        .withColumn("genre",          F.element_at(F.array(*[F.lit(g) for g in GENRES]),
                                                    (F.col("value") % len(GENRES) + 1).cast("int")))
        .withColumn("subscription_type", F.element_at(F.array(*[F.lit(s) for s in SUB_TYPES]),
                                                       (F.col("value") % len(SUB_TYPES) + 1).cast("int")))
        .withColumn("watch_duration_mins", ((F.col("value") % 120) + 5).cast("int"))
        .withColumn("completion_pct",  F.round((F.rand() * 80 + 20), 1))
        .drop("timestamp", "value")
    )
    return enriched


# ── Stream Query 1: Tumbling Window – Events per 30-second window ──
def query_tumbling_window(streaming_df):
    """Count events per device type in 30-second tumbling windows."""
    print("\n[STREAM Q1] Tumbling Window – Events per Device (30s windows)")
    return (
        streaming_df
        .withWatermark("event_time", "1 minute")
        .groupBy(
            F.window("event_time", "30 seconds"),
            "device_type"
        )
        .agg(
            F.count("*").alias("event_count"),
            F.avg("watch_duration_mins").alias("avg_watch_mins"),
            F.avg("completion_pct").alias("avg_completion_pct"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "device_type", "event_count",
            F.round("avg_watch_mins", 1).alias("avg_watch_mins"),
            F.round("avg_completion_pct", 1).alias("avg_completion_pct"),
        )
        .writeStream
        .outputMode("append")
        .format("console")
        .option("truncate", False)
        .option("numRows", 20)
        .queryName("tumbling_window_by_device")
        .start()
    )


# ── Stream Query 2: Sliding Window – Genre Popularity ─────────
def query_sliding_window(streaming_df):
    """Genre view counts in sliding 1-minute windows, sliding every 30 seconds."""
    print("\n[STREAM Q2] Sliding Window – Genre Popularity (1min window, 30s slide)")
    return (
        streaming_df
        .withWatermark("event_time", "2 minutes")
        .groupBy(
            F.window("event_time", "1 minute", "30 seconds"),
            "genre"
        )
        .agg(
            F.count("*").alias("view_count"),
            F.countDistinct("user_id").alias("unique_users"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            "genre", "view_count", "unique_users"
        )
        .writeStream
        .outputMode("append")
        .format("console")
        .option("truncate", False)
        .option("numRows", 16)
        .queryName("sliding_genre_window")
        .start()
    )


# ── Stream Query 3: Running Country Aggregation ────────────────
def query_country_agg(streaming_df):
    """Running total views and avg completion by country (complete mode)."""
    print("\n[STREAM Q3] Running Aggregation – Views by Country")
    return (
        streaming_df
        .groupBy("country", "subscription_type")
        .agg(
            F.count("*").alias("total_events"),
            F.avg("completion_pct").alias("avg_completion"),
        )
        .writeStream
        .outputMode("complete")
        .format("console")
        .option("truncate", False)
        .option("numRows", 15)
        .queryName("country_subscription_agg")
        .start()
    )


# ── Main ───────────────────────────────────────────────────────
if __name__ == '__main__':
    STREAM_DURATION_SECS = 45   # Run streaming for 45 seconds then stop

    print("═" * 60)
    print("  Movie Streaming Platform – Spark Structured Streaming")
    print(f"  Running for {STREAM_DURATION_SECS} seconds ...")
    print("═" * 60)

    spark = create_spark()
    spark.sparkContext.setLogLevel("WARN")

    streaming_df = create_streaming_df(spark)

    # Start streaming queries
    q1 = query_tumbling_window(streaming_df)
    q2 = query_sliding_window(streaming_df)
    q3 = query_country_agg(streaming_df)

    print(f"\n  Streaming queries active: {[q.name for q in spark.streams.active]}")
    print(f"  Will auto-stop after {STREAM_DURATION_SECS}s ...\n")

    time.sleep(STREAM_DURATION_SECS)

    for q in spark.streams.active:
        q.stop()

    spark.stop()
    print("\n  ✅ Streaming queries stopped cleanly.")
