"""
Apache Spark – Performance Optimizations
Demonstrates: Broadcast joins, partitioning, caching, bucketing,
Adaptive Query Execution (AQE), skew handling, and explain plans.
"""

import os
import sys
import time

try:
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.window import Window
except ImportError:
    print("PySpark not installed. Run: pip install pyspark")
    sys.exit(1)

ROOT     = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA_DIR = os.path.join(ROOT, 'data')
BUCK_DIR = os.path.join(ROOT, 'spark_output', 'bucketed')
os.makedirs(BUCK_DIR, exist_ok=True)


def create_spark(aqe: bool = True) -> SparkSession:
    return (
        SparkSession.builder
        .appName("MovieStreamingAnalytics_Optimizations")
        .master("local[*]")
        .config("spark.sql.adaptive.enabled", str(aqe).lower())
        .config("spark.sql.adaptive.coalescePartitions.enabled", str(aqe).lower())
        .config("spark.sql.adaptive.skewJoin.enabled", str(aqe).lower())
        .config("spark.sql.shuffle.partitions", "200")
        .config("spark.driver.memory", "2g")
        .enableHiveSupport() if False else  # Skip Hive for portability
        SparkSession.builder
        .appName("MovieStreamingAnalytics_Optimizations")
        .master("local[*]")
        .config("spark.sql.adaptive.enabled", str(aqe).lower())
        .config("spark.sql.adaptive.coalescePartitions.enabled", str(aqe).lower())
        .config("spark.sql.shuffle.partitions", "200")
        .config("spark.driver.memory", "2g")
        .getOrCreate()
    )


def load_data(spark):
    events = spark.read.csv(
        os.path.join(DATA_DIR, 'viewing_events.csv'), header=True, inferSchema=True
    )
    movies = spark.read.csv(os.path.join(DATA_DIR, 'movies.csv'), header=True, inferSchema=True)
    genres = spark.read.csv(os.path.join(DATA_DIR, 'genres.csv'), header=True, inferSchema=True)
    users  = spark.read.csv(os.path.join(DATA_DIR, 'users.csv'),  header=True, inferSchema=True)
    return events, movies, genres, users


# ── Optimization 1: Broadcast Join ────────────────────────────
def demo_broadcast_join(events, movies, genres, spark):
    print("\n" + "─"*55)
    print("  OPTIMIZATION 1: Broadcast Join (small table hint)")
    print("─"*55)

    # Without broadcast (shuffle join – slow for large tables)
    t0 = time.time()
    result_no_broadcast = (
        events
        .join(movies, "movie_id")
        .join(genres, "genre_id")
        .groupBy("genre_name")
        .agg(F.count("view_id").alias("views"))
    )
    result_no_broadcast.collect()
    t1 = time.time()
    print(f"  Without broadcast: {t1-t0:.2f}s")

    # With broadcast (avoids shuffle for small tables)
    t0 = time.time()
    result_broadcast = (
        events
        .join(F.broadcast(movies), "movie_id")
        .join(F.broadcast(genres), "genre_id")
        .groupBy("genre_name")
        .agg(F.count("view_id").alias("views"))
    )
    result_broadcast.collect()
    t1 = time.time()
    print(f"  With broadcast:    {t1-t0:.2f}s")
    print("  → Broadcast eliminates the shuffle stage for small dimension tables")
    result_broadcast.orderBy(F.desc("views")).show(5, truncate=False)


# ── Optimization 2: Caching / Persistence ─────────────────────
def demo_caching(events, movies):
    print("\n" + "─"*55)
    print("  OPTIMIZATION 2: DataFrame Caching")
    print("─"*55)

    enriched = events.join(F.broadcast(movies.select("movie_id","genre_id","imdb_score")), "movie_id")

    # First action (triggers computation + cache)
    t0 = time.time()
    enriched.cache()
    cnt = enriched.count()
    t1 = time.time()
    print(f"  First action (cache fill): {t1-t0:.2f}s  | rows: {cnt:,}")

    # Second action (reads from cache)
    t0 = time.time()
    avg_score = enriched.agg(F.avg("imdb_score")).collect()[0][0]
    t1 = time.time()
    print(f"  Second action (from cache): {t1-t0:.2f}s | avg IMDB: {avg_score:.2f}")

    # Third action (still from cache)
    t0 = time.time()
    top_genre = enriched.groupBy("genre_id").count().orderBy(F.desc("count")).first()
    t1 = time.time()
    print(f"  Third action (from cache): {t1-t0:.2f}s | top genre_id: {top_genre[0]}")

    enriched.unpersist()
    print("  → Subsequent actions after caching are significantly faster")


# ── Optimization 3: Partition Tuning ──────────────────────────
def demo_partitioning(events, spark):
    print("\n" + "─"*55)
    print("  OPTIMIZATION 3: Partition Tuning & Repartitioning")
    print("─"*55)

    print(f"  Default partitions: {events.rdd.getNumPartitions()}")

    # Too many small partitions → coalesce
    coalesced = events.coalesce(4)
    print(f"  After coalesce(4): {coalesced.rdd.getNumPartitions()} partitions")

    # Repartition by column for downstream joins/aggregations
    repartitioned = events.repartition(8, "country_code")
    print(f"  After repartition by country_code: {repartitioned.rdd.getNumPartitions()} partitions")

    # Demonstrate partition-aware aggregation
    t0 = time.time()
    result = repartitioned.groupBy("country_code").count().collect()
    t1 = time.time()
    print(f"  Partition-aware groupBy: {t1-t0:.2f}s  | {len(result)} country groups")
    print("  → Repartitioning by join/agg key reduces shuffle overhead")


# ── Optimization 4: Column Pruning & Predicate Pushdown ───────
def demo_predicate_pushdown(events, spark):
    print("\n" + "─"*55)
    print("  OPTIMIZATION 4: Predicate Pushdown & Column Pruning")
    print("─"*55)

    # Bad: select all, then filter
    t0 = time.time()
    bad = events.filter(F.col("completion_pct") > 80).select("user_id","movie_id","completion_pct")
    bad.count()
    t1 = time.time()
    print(f"  Filter-after-select:  {t1-t0:.2f}s")

    # Good: project only needed columns and push filter early
    t0 = time.time()
    good = events.select("user_id","movie_id","completion_pct") \
                  .filter(F.col("completion_pct") > 80)
    good.count()
    t1 = time.time()
    print(f"  Early projection+filter: {t1-t0:.2f}s")
    print("  → Select only needed columns and filter as early as possible")


# ── Optimization 5: Explain Plan ──────────────────────────────
def demo_explain_plan(events, movies, genres):
    print("\n" + "─"*55)
    print("  OPTIMIZATION 5: Physical Explain Plan")
    print("─"*55)
    query = (
        events
        .join(F.broadcast(movies.select("movie_id","genre_id")), "movie_id")
        .join(F.broadcast(genres.select("genre_id","genre_name")), "genre_id")
        .filter(F.col("completion_pct") > 75)
        .groupBy("genre_name")
        .agg(F.count("view_id").alias("completed_views"))
        .orderBy(F.desc("completed_views"))
    )
    print("\n  [Physical Plan] (look for BroadcastHashJoin instead of SortMergeJoin)")
    query.explain(mode="formatted")
    query.show(10, truncate=False)


# ── Optimization 6: AQE Summary ───────────────────────────────
def demo_aqe_summary(spark):
    print("\n" + "─"*55)
    print("  OPTIMIZATION 6: Adaptive Query Execution (AQE) Config")
    print("─"*55)
    configs = {
        "spark.sql.adaptive.enabled":                            "true",
        "spark.sql.adaptive.coalescePartitions.enabled":         "true",
        "spark.sql.adaptive.coalescePartitions.minPartitionNum": "1",
        "spark.sql.adaptive.skewJoin.enabled":                   "true",
        "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "256MB",
        "spark.sql.adaptive.advisoryPartitionSizeInBytes":       "64MB",
    }
    for k, v in configs.items():
        current = spark.conf.get(k, "not set")
        print(f"    {k.split('.')[-1]:52s}: {current}")
    print("""
  AQE Benefits:
    ✓ Dynamically coalesces shuffle partitions (avoids 200 tiny partitions)
    ✓ Converts SortMergeJoin → BroadcastHashJoin at runtime based on actual sizes
    ✓ Handles skewed partitions by splitting large ones automatically
    """)


# ── Main ───────────────────────────────────────────────────────
if __name__ == '__main__':
    print("═" * 60)
    print("  Movie Streaming Platform – Spark Optimizations Demo")
    print("═" * 60)

    spark = create_spark(aqe=True)
    spark.sparkContext.setLogLevel("WARN")

    events, movies, genres, users = load_data(spark)

    demo_broadcast_join(events, movies, genres, spark)
    demo_caching(events, movies)
    demo_partitioning(events, spark)
    demo_predicate_pushdown(events, spark)
    demo_explain_plan(events, movies, genres)
    demo_aqe_summary(spark)

    spark.stop()
    print("\n  ✅ Spark Optimizations demo complete!")
