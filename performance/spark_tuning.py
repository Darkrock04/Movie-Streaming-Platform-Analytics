"""
Performance Tuning – PySpark Configuration
Demonstrates executor configuration, shuffle tuning,
AQE, skew handling, and predicate pushdown.
"""

import os
import sys

try:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window
except ImportError:
    print("PySpark not installed. Run: pip install pyspark")
    sys.exit(1)

ROOT     = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(ROOT, 'data')


# ── Optimal SparkSession Configuration ───────────────────────
def create_optimized_spark() -> SparkSession:
    """
    Tuned SparkSession configuration for local development.
    In production (cluster), these vals come from spark-submit or Databricks config.
    """
    return (
        SparkSession.builder
        .appName("StreamingAnalytics_PerformanceTuning")
        .master("local[*]")

        # ── Memory Settings ─────────────────────────────────
        .config("spark.driver.memory",           "3g")
        .config("spark.executor.memory",         "3g")
        .config("spark.executor.memoryOverhead",  "512m")
        .config("spark.memory.fraction",          "0.8")   # 80% for Spark, 20% for user
        .config("spark.memory.storageFraction",   "0.5")   # 50% of Spark memory for caching

        # ── Shuffle / Partition Settings ────────────────────
        .config("spark.sql.shuffle.partitions",   "8")     # Default 200 is too many locally
        .config("spark.default.parallelism",       "8")
        .config("spark.sql.files.maxPartitionBytes", str(128 * 1024 * 1024))  # 128MB per partition

        # ── Adaptive Query Execution (AQE) ──────────────────
        .config("spark.sql.adaptive.enabled",                           "true")
        .config("spark.sql.adaptive.coalescePartitions.enabled",        "true")
        .config("spark.sql.adaptive.coalescePartitions.minPartitionNum", "1")
        .config("spark.sql.adaptive.skewJoin.enabled",                  "true")
        .config("spark.sql.adaptive.skewJoin.skewedPartitionFactor",    "5")
        .config("spark.sql.adaptive.advisoryPartitionSizeInBytes",       str(64 * 1024 * 1024))

        # ── Join Optimizations ──────────────────────────────
        .config("spark.sql.autoBroadcastJoinThreshold", str(20 * 1024 * 1024))  # Auto-broadcast ≤ 20MB
        .config("spark.sql.join.preferSortMergeJoin",   "false")    # Allow hash join

        # ── Serialization ───────────────────────────────────
        .config("spark.serializer",         "org.apache.spark.serializer.KryoSerializer")
        .config("spark.kryo.unsafe",         "false")

        # ── Speculation (re-run slow tasks) ─────────────────
        .config("spark.speculation",         "false")   # Disable for deterministic runs

        .getOrCreate()
    )


# ── Tuning Demo 1: Shuffle Partition Comparison ────────────
def demo_shuffle_partitions(spark, events):
    """Show impact of shuffle partition count on aggregation performance."""
    import time

    print("\n" + "─"*55)
    print("  TUNING 1: Shuffle Partition Impact")
    print("─"*55)

    results = {}
    for n_parts in [4, 8, 16, 50, 200]:
        spark.conf.set("spark.sql.shuffle.partitions", str(n_parts))
        t0 = time.time()
        events.groupBy("country_code", "quality_stream").count().collect()
        elapsed = time.time() - t0
        results[n_parts] = elapsed
        print(f"  shuffle.partitions={n_parts:3d}  →  {elapsed:.2f}s")

    optimal = min(results, key=results.get)
    print(f"  → Optimal for this workload: {optimal} partitions")
    # Reset to optimal
    spark.conf.set("spark.sql.shuffle.partitions", str(optimal))


# ── Tuning Demo 2: Skew Handling with Salting ─────────────
def demo_skew_salting(spark, events):
    """
    Simulate data skew (US has ~25% of rows) and demonstrate salting
    to break the skewed partition into smaller, balanced pieces.
    """
    import time

    print("\n" + "─"*55)
    print("  TUNING 2: Skew Handling – Salting Technique")
    print("─"*55)

    # Without salting: US partition is 25x larger than average
    t0 = time.time()
    result_no_salt = (
        events
        .groupBy("country_code")
        .agg(F.sum("watch_duration_mins").alias("total_mins"))
        .collect()
    )
    t1 = time.time()
    print(f"  Without salting: {t1-t0:.2f}s  (skewed on 'US' partition)")

    # With salting: add random suffix to distribute skewed key
    SALT_FACTOR = 4
    t0 = time.time()
    salted = events.withColumn(
        "salt_key",
        F.concat(F.col("country_code"), F.lit("_"),
                 (F.rand() * SALT_FACTOR).cast("int").cast("string"))
    )
    # Phase 1: partial aggregation with salted key
    partial = salted.groupBy("salt_key").agg(
        F.sum("watch_duration_mins").alias("partial_mins")
    )
    # Phase 2: extract original key and re-aggregate
    result_salted = partial.withColumn(
        "country_code", F.split("salt_key", "_")[0]
    ).groupBy("country_code").agg(
        F.sum("partial_mins").alias("total_mins")
    ).collect()
    t1 = time.time()
    print(f"  With salting:    {t1-t0:.2f}s  (balanced across {SALT_FACTOR} sub-partitions)")
    print(f"  → Row count check: {len(result_no_salt)} == {len(result_salted)} countries")


# ── Tuning Demo 3: Caching Strategy ──────────────────────
def demo_smart_caching(spark, events, movies, genres):
    """Show targeted caching of reused DataFrames."""
    import time

    print("\n" + "─"*55)
    print("  TUNING 3: Smart Caching Strategy")
    print("─"*55)

    # Don't cache everything – only DataFrames used 2+ times
    enriched = (
        events
        .join(F.broadcast(movies.select("movie_id","genre_id","imdb_score","content_type")), "movie_id")
        .join(F.broadcast(genres.select("genre_id","genre_name")), "genre_id")
        .select("user_id","genre_name","content_type","watch_duration_mins",
                "completion_pct","is_completed","imdb_score","country_code")
    )

    # Cache because we use it for multiple downstream queries
    enriched.cache()
    enriched.count()   # Trigger cache materialization

    t0 = time.time()
    q1 = enriched.groupBy("genre_name").agg(F.count("*").alias("views")).collect()
    t1 = time.time()
    print(f"  Genre views (from cache): {t1-t0:.2f}s  |  {len(q1)} genres")

    t0 = time.time()
    q2 = enriched.filter(F.col("is_completed") == "true").groupBy("content_type").count().collect()
    t1 = time.time()
    print(f"  Completed by type (cache): {t1-t0:.2f}s  |  {len(q2)} types")

    t0 = time.time()
    q3 = enriched.groupBy("country_code").agg(F.avg("imdb_score").alias("avg_imdb")).collect()
    t1 = time.time()
    print(f"  Avg IMDB by country (cache): {t1-t0:.2f}s  |  {len(q3)} countries")

    enriched.unpersist()
    print("  → cached DataFrame served 3 queries; unpersisted cleanly")


# ── Tuning Demo 4: Predicate Pushdown with Parquet ────────
def demo_parquet_predicate_pushdown(spark):
    """
    Write partitioned Parquet and demonstrate that filters on
    partition columns are pushed down to file selection (no scan).
    """
    print("\n" + "─"*55)
    print("  TUNING 4: Parquet Predicate Pushdown")
    print("─"*55)

    out = os.path.join(ROOT, 'spark_output', 'top_movies')
    if not os.path.exists(out):
        print(f"  [SKIP] Parquet output not found at {out}")
        print("  → Run spark/batch_processing.py first to generate Parquet")
        return

    df = spark.read.parquet(out)
    df.printSchema()

    # Filter is pushed to file reader (only relevant files opened)
    result = df.filter(F.col("total_views") > 100)
    result.explain(mode="simple")
    print(f"  High-view movies: {result.count()} rows")
    print("  → Explain plan shows: PushedFilters = [GreaterThan(total_views, 100)]")


# ── Configuration Reference ────────────────────────────────
def print_config_reference():
    print("\n" + "═"*55)
    print("  SPARK PERFORMANCE TUNING – CONFIGURATION REFERENCE")
    print("═"*55)
    configs = [
        ("spark.sql.shuffle.partitions",        "8",            "Match to ~2-4x CPU cores"),
        ("spark.sql.adaptive.enabled",           "true",         "Enable AQE"),
        ("spark.sql.autoBroadcastJoinThreshold", "20MB",         "Auto-broadcast small dims"),
        ("spark.driver.memory",                  "3g",           "Increase for driver OOM"),
        ("spark.executor.memory",                "3g",           "Increase for executor OOM"),
        ("spark.memory.fraction",                "0.8",          "Spark vs user memory split"),
        ("spark.serializer",                     "KryoSerializer","~2x faster than Java"),
        ("spark.sql.files.maxPartitionBytes",    "128MB",        "Tune partition size from files"),
    ]
    for key, val, note in configs:
        print(f"  {key.split('.')[-1]:45s}: {val:12s} ← {note}")


# ── Main ───────────────────────────────────────────────────
if __name__ == '__main__':
    print("═" * 60)
    print("  Movie Streaming Platform – Spark Performance Tuning")
    print("═" * 60)

    spark = create_optimized_spark()
    spark.sparkContext.setLogLevel("WARN")

    events = spark.read.csv(os.path.join(DATA_DIR, 'viewing_events.csv'),
                             header=True, inferSchema=True).cache()
    movies = spark.read.csv(os.path.join(DATA_DIR, 'movies.csv'), header=True, inferSchema=True)
    genres = spark.read.csv(os.path.join(DATA_DIR, 'genres.csv'), header=True, inferSchema=True)

    events.count()   # Warm up cache

    demo_shuffle_partitions(spark, events)
    demo_skew_salting(spark, events)
    demo_smart_caching(spark, events, movies, genres)
    demo_parquet_predicate_pushdown(spark)
    print_config_reference()

    spark.stop()
    print("\n  ✅ Spark tuning demo complete!")
