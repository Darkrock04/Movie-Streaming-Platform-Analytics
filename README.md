# 🎬 Movie Streaming Platform Analytics

A comprehensive, end-to-end **Data Engineering & Analytics** portfolio project simulating a Netflix/Amazon Prime–style movie streaming service.

---

## 🏗️ Architecture Overview

```
Raw Data Sources
  └─ CSV / JSON / Streaming Events
         │
         ▼
 Python ETL/ELT Pipelines  ──►  SQLite (local DW simulation)
         │
         ▼
   Apache Spark (Batch + Streaming)
         │
         ▼
  Snowflake (Cloud DW - scripts/DDL)
         │
         ├─► Security Layer (RBAC, Data Masking, Governance)
         │
         └─► Interactive Dashboard (HTML + Chart.js)
```

---

## 📁 Project Structure

```
wipro_project/
├── data/                        # Generated synthetic datasets
├── data_generator/
│   └── generate_data.py         # Synthetic data generator (Faker)
├── sql/
│   ├── 01_schema_star.sql       # Star schema DDL
│   ├── 02_schema_snowflake.sql  # Snowflake schema DDL
│   ├── 03_advanced_queries.sql  # CTE, Window Functions, Indexing
│   └── run_queries.py           # SQLite query runner
├── etl/
│   ├── extract.py               # Extraction layer
│   ├── transform.py             # Transformation layer
│   ├── load.py                  # Loading layer
│   └── pipeline.py              # ETL orchestrator
├── elt/
│   └── elt_pipeline.py          # ELT pipeline variant
├── spark/
│   ├── batch_processing.py      # PySpark batch jobs
│   ├── streaming_processing.py  # PySpark structured streaming
│   └── spark_optimizations.py  # Spark performance techniques
├── snowflake/
│   ├── snowflake_ddl.sql        # Clustering, transient tables
│   ├── time_travel.sql          # Time Travel & cloning
│   ├── semi_structured.sql      # VARIANT / JSON handling
│   └── optimization.sql        # Performance tuning
├── security/
│   ├── rbac.sql                 # Role hierarchy & grants
│   ├── data_masking.sql         # Dynamic data masking
│   ├── row_level_security.sql   # Row access policies
│   └── governance.md            # Data governance framework
├── performance/
│   ├── query_optimization.sql   # Before/after query tuning
│   ├── indexing_strategy.sql    # Composite & covering indexes
│   └── spark_tuning.py         # Spark executor tuning
├── dashboard/
│   └── index.html               # Interactive HTML dashboard
├── docs/
│   ├── architecture.md          # Architecture diagram (Mermaid)
│   └── final_presentation.md   # Slide-by-slide presentation
├── requirements.txt
└── README.md
```

---

## 🚀 Quick Start

### 1. Install Dependencies
```bash
pip install -r requirements.txt
```

### 2. Generate Synthetic Data
```bash
python data_generator/generate_data.py
```
Generates ~500,000 viewing events, 10,000 users, 2,000 movies into `data/`.

### 3. Run SQL Analytics (SQLite)
```bash
python sql/run_queries.py
```

### 4. Run ETL Pipeline
```bash
python etl/pipeline.py
```

### 5. Run ELT Pipeline
```bash
python elt/elt_pipeline.py
```

### 6. Run Spark Batch Processing
```bash
python spark/batch_processing.py
```

### 7. Open Dashboard
Open `dashboard/index.html` in any modern browser.

---

## 🛠️ Tech Stack

| Layer | Technology |
|---|---|
| Data Generation | Python, Faker |
| Data Warehouse | SQLite (local), Snowflake (cloud scripts) |
| Schema Design | Star Schema, Snowflake Schema |
| SQL | CTEs, Window Functions, Indexing, Partitioning |
| ETL/ELT | Python (pandas, sqlite3) |
| Batch Processing | Apache Spark (PySpark) |
| Streaming | PySpark Structured Streaming |
| Cloud DW | Snowflake (DDL + optimization scripts) |
| Security | RBAC, Dynamic Data Masking, Row-Level Security |
| Visualization | Chart.js, HTML5, CSS3 |

---

## 📊 Key Analytics Delivered

- Top 10 movies by views (monthly/all-time)
- User engagement: watch time, session frequency
- Churn analysis with retention cohorts
- Revenue trends by subscription tier
- Genre popularity over time
- Geographic distribution of viewers
- Device usage breakdown
- Real-time streaming event aggregations

---

## 🔐 Security Features

- **RBAC**: 4-tier role hierarchy (Sysadmin → Engineer → Analyst → Viewer)
- **Data Masking**: PII fields (email, phone, card) masked dynamically by role
- **Row-Level Security**: Users see only their region's data
- **Governance**: Data catalog, lineage, PII classification, GDPR alignment

---

## ⚡ Performance Optimizations

- Clustering keys on Snowflake fact tables
- Query predicate pushdown
- PySpark broadcast joins and AQE
- Partition pruning and bucketing
- Materialized views for common aggregations

---

*Project by A VISHAL KUMAR , GROUP NO 25 , REGISTRATION NO: 2241011075 , CSE(IOT)*
