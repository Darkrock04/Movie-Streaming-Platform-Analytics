# Final Presentation – Movie Streaming Platform Analytics

> **Data Engineering Portfolio Project** | Wipro Training

---

## Slide 1 – Problem Statement

### Business Context
A hypothetical movie streaming company (like Netflix/Amazon Prime) needs a scalable, secure data platform to:

- Track **500,000+** streaming events per day across 10,000+ users
- Understand **content performance**: which movies drive engagement and revenue
- Analyze **user behavior**: watch time, completion rates, churn signals
- Power **real-time dashboards** for business stakeholders
- Protect **PII data** and comply with GDPR/CCPA

### Goals
1. Design a robust **Data Warehouse** (Star + Snowflake Schema)
2. Build **Python ETL/ELT** pipelines with audit logging
3. Scale with **Apache Spark** (Batch + Streaming)
4. Leverage **Snowflake** cloud DW features
5. Implement enterprise **Security** (RBAC + Masking + RLS)
6. Deliver an interactive **Analytics Dashboard**

---

## Slide 2 – Architecture

```
CSV/Stream Sources → ETL/ELT (Python) → SQLite/Snowflake DW
                                               ↓
                                      Apache Spark (Parquet)
                                               ↓
                                   RBAC + Security Layer
                                               ↓
                              Interactive Dashboard (Chart.js)
```

| Layer | Technology |
|---|---|
| Data Generation | Python + Faker (500K events) |
| ETL | Python: pandas, sqlite3 |
| ELT | SQL transforms in-DB |
| Batch/Streaming | PySpark 3.5 |
| Cloud DW | Snowflake + SQLite (local) |
| Security | Snowflake RBAC + Dynamic Masking |
| Visualization | HTML5 + Chart.js |

---

## Slide 3 – Data Warehouse Design

### Star Schema (Optimized for Query Speed)
- **3 Fact Tables**: `fact_views`, `fact_revenue`, `fact_subscriptions`
- **6 Dimension Tables**: `dim_user`, `dim_movie`, `dim_date`, `dim_genre`, `dim_device`, `dim_location`
- All fact→dimension joins via **surrogate integer keys**

### Snowflake Schema Extension (Normalized)
- `dim_genre` → `dim_genre_category` (normalized genre categories)
- `dim_location` → `dim_country` → `dim_city` (geographic hierarchy)
- `dim_content_type` + `dim_subscription_plan` (normalized lookup tables)

### Key Design Decisions
- **SCD Type 2** on `dim_user` (tracks subscription upgrades over time)
- **Date Key** as YYYYMMDD integer → efficient range queries + partition pruning
- **Performance Indexes**: composite, covering, partial (filtered) indexes

---

## Slide 4 – Advanced SQL Capabilities

### Common Table Expressions (CTEs)
| Query | Purpose |
|---|---|
| Monthly Active Users | Window over month + LAG for MoM growth |
| Churn Analysis | Classify users by days-since-last-view |
| Retention Cohorts | Group users by first-view month |
| Top Content by Genre | ROW_NUMBER within genre partitions |

### Window Functions Demonstrated
- `RANK()`, `DENSE_RANK()`, `ROW_NUMBER()` – leaderboards
- `LAG()` / `LEAD()` – month-over-month comparisons
- `NTILE(4)` – user watch-time quartiles
- `PERCENT_RANK()` – distribution percentiles
- `FIRST_VALUE()` / `LAST_VALUE()` – first and latest content per user
- Running totals + **7-day rolling average**

### Partitioning Strategy
- Range partitioning by year on `fact_views`
- List partitioning by subscription type on `fact_revenue`
- Hash partitioning for even distribution

---

## Slide 5 – ETL Pipeline

### Python ETL Flow
```
extract.py   →   transform.py   →   load.py
   ↑                  ↑                ↑
 Schema           Clean, Enrich    Upsert to DW
 Validation       SCD2 Users       Batch Commits
 7 CSV Files      dim_date Gen.    FK Resolution
                  Type Casting     WAL Mode
```

### ELT Pattern (SQL-First)
```
Raw CSVs → stg_* tables → SQL Transforms → Curated Tables
           (in-DB load)    (5 transforms)   (genre_popularity,
                                             user_lifetime_value,
                                             revenue_summary)
```

### Pipeline Features
- **Retry logic** (3 attempts with exponential backoff)
- **JSON audit log** (`etl_audit.json`) capturing row counts and elapsed time
- **Structured logging** to both console and rotating log files
- **Validation checks** after ELT to verify data quality

---

## Slide 6 – Apache Spark Processing

### Batch Jobs (`batch_processing.py`)
| Job | Output |
|---|---|
| Top 20 Movies by Views | Movie rank with DENSE_RANK window |
| Daily Active Users (DAU) | 7-day rolling avg window |
| Genre Popularity | View share % per genre |
| User Segmentation | Watch-time quartile classification |
| Geographic Analytics | View rank by country + continent |

All outputs written as **Parquet** files to `spark_output/`.

### Structured Streaming (`streaming_processing.py`)
- **Rate source** at 50 events/second
- **Tumbling window** (30s) – device type event counts
- **Sliding window** (1min/30s slide) – genre popularity
- **Running aggregation** (complete mode) – country + subscription counts
- **Watermarking**: 1–2 minute watermark on event_time

### Optimizations (`spark_optimizations.py`)
- Broadcast joins vs shuffle joins (with timing comparison)
- Smart caching for multi-query reuse
- Salting technique for skewed partitions (US = 25% of data)
- AQE: auto-coalesces 200 → 8 partitions based on actual data sizes

---

## Slide 7 – Snowflake Features

| Feature | Implementation |
|---|---|
| **Clustering Keys** | `fact_views` clustered on `(date_key, location_key)` |
| **Time Travel** | 7-day retention on fact_views; AT TIMESTAMP / BEFORE OFFSET |
| **Zero-Copy Clone** | `CREATE TABLE fact_views_dev CLONE fact_views` |
| **UNDROP** | Recover accidentally dropped tables |
| **Transient Tables** | Staging tables with 0-day Time Travel overhead |
| **VARIANT Columns** | Raw JSON event landing + FLATTEN for nested arrays |
| **Materialized Views** | Pre-computed `mv_monthly_genre_views` for instant dashboard queries |
| **Result Cache** | Identical queries return in milliseconds (24-hour cache) |
| **Resource Monitors** | 75%/90%/100% credit quota alerts |
| **Search Optimization** | Point-lookup acceleration on UUID columns |

---

## Slide 8 – Security & Governance

### RBAC Hierarchy
```
SYSADMIN
   └── DATA_ENGINEER  (full DML access, ETL ownership)
           └── DATA_ANALYST  (read-only + masked PII)
                   └── DASHBOARD_VIEWER  (views + summaries only)
DATA_SCIENTIST  (read all + ML feature tables)
```

### Dynamic Data Masking
| Column | Analyst Sees | Viewer Sees |
|---|---|---|
| `email` | `j***@gmail.com` | `***@***.***` |
| `phone` | `***-***-XXXX` | `***-***-XXXX` |
| `age` | `30` (decade) | `-1` |
| `amount` | `$80` (rounded $10) | `NULL` |

### Row-Level Security
- Country-based policy (viewer sees only their region)
- Subscription-tier policy (marketing vs finance teams)
- Date-range policy (analysts: last 12 months only)

### Data Governance
- **PII classification**: PUBLIC → INTERNAL → CONFIDENTIAL → RESTRICTED
- **GDPR compliance**: right-to-erasure SQL, data minimization, purpose limitation
- **Lineage tracking**: Snowflake ACCESS_HISTORY + ETL audit logs
- **DQ rules**: 7 defined quality checks on null, range, and referential integrity

---

## Slide 9 – Dashboard Highlights

### StreamVision Analytics Dashboard (`dashboard/index.html`)

**KPI Cards** (animated counters on load):
- Total Users: **10,000** | Monthly Revenue: **$842K** | Total Views: **500K**
- Avg Watch Time: **68 mins** | Churn Rate: **3.2%**

**9 Interactive Charts**:
1. Monthly Viewing Trends (line + rolling avg)
2. Genre Distribution (doughnut)
3. Device Breakdown (pie)
4. Revenue by Subscription Tier (stacked bar)
5. User Growth (area chart)
6. Top Markets by Views (horizontal bar)
7. Completion Rate Distribution (histogram)
8. Stream Quality Distribution (bar)
9. Age Group Demographics (bar)

**Top 10 Movies Table** with completion progress bars and view trend bars.

---

## Slide 10 – Performance Results & Key Takeaways

### Performance Gains Demonstrated
| Optimization | Technique | Result |
|---|---|---|
| Broadcast Join | Small dim tables | ~2–5x faster than shuffle join |
| Smart Caching | Reused DataFrames | 2nd/3rd queries ~10x faster |
| Shuffle Partitions | Tuned 200 → 8 | Avoids 192 empty partitions |
| Predicate Pushdown | Filter early | Scans fewer micro-partitions |
| Covering Index | Include projected cols | Index-only scan, zero table reads |
| Materialized View | Pre-aggregated | Dashboard queries: ms vs seconds |

### Project Deliverables (30 files across 10 modules)
- ✅ Star + Snowflake Schema DDL
- ✅ 500K-row synthetic dataset
- ✅ Advanced SQL (CTEs + 7 Window Functions)
- ✅ Python ETL pipeline with retry + audit
- ✅ ELT pipeline with 5 in-DB transforms
- ✅ PySpark batch (5 jobs) + streaming (3 queries)
- ✅ Snowflake optimization suite (4 SQL files)
- ✅ Security suite (RBAC + masking + RLS + governance)
- ✅ Performance tuning (SQL + Spark, before/after comparisons)
- ✅ Premium interactive dashboard (9 charts + KPI cards)
- ✅ Architecture diagram + this presentation

---

*Project created for Wipro Data Engineering Training Program | February 2026*
