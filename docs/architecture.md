# Architecture Diagram – Movie Streaming Platform Analytics

## System Architecture Overview

```mermaid
flowchart TD
    subgraph SOURCES["📦 Data Sources"]
        A1[("CSV Files\n(Users, Movies,\nEvents)")]
        A2[("Kafka / Rate\nStream Events")]
        A3[("REST API /\nJSON Webhooks")]
    end

    subgraph INGEST["⚙️ Ingestion & Generation"]
        B1["generate_data.py\n(Faker • 500K events)"]
        B2["Kafka Consumer\n(Structured Streaming)"]
    end

    subgraph ETL["🔄 ETL / ELT Pipelines"]
        C1["extract.py\nSchema Validation"]
        C2["transform.py\n(Clean • Enrich • SCD2)"]
        C3["load.py\n(Upsert • Batch)"]
        C4["elt_pipeline.py\n(Raw Load → SQL Transforms)"]
        C5["pipeline.py\nOrchestrator + Audit Log"]
    end

    subgraph DW["🏛️ Data Warehouse"]
        D1[("SQLite\nStar Schema DW\n(Local Dev)")]
        D2[("Snowflake\nCloud DW\n(Production)")]
        D3["dim_user · dim_movie\ndim_date · dim_genre\ndim_device · dim_location"]
        D4["fact_views\nfact_revenue\nfact_subscriptions"]
    end

    subgraph SPARK["⚡ Apache Spark"]
        E1["batch_processing.py\n5 Batch Jobs\n(Top Movies, DAU, Genre,\nSegmentation, Geo)"]
        E2["streaming_processing.py\n3 Stream Queries\n(Tumbling • Sliding Windows)"]
        E3["spark_optimizations.py\n(Broadcast • AQE • Cache)"]
    end

    subgraph SNOWFLAKE["❄️ Snowflake Optimization"]
        F1["Clustering Keys\n(date_key, location_key)"]
        F2["Time Travel\n(7–30 day retention)"]
        F3["Semi-Structured\n(VARIANT • FLATTEN)"]
        F4["Materialized Views\nResult Caching"]
    end

    subgraph SECURITY["🔐 Security Layer"]
        G1["RBAC\n4-tier Role Hierarchy"]
        G2["Dynamic Data Masking\n(Email • Phone • Amount)"]
        G3["Row-Level Security\n(Country • Date Policies)"]
        G4["Data Governance\n(PII Classes • GDPR)"]
    end

    subgraph PERF["📈 Performance"]
        H1["Query Optimization\n(CTE • Pushdown • EXISTS)"]
        H2["Indexing Strategy\n(Composite • Partial • Covering)"]
        H3["Spark Tuning\n(AQE • Salting • Partitions)"]
    end

    subgraph ANALYTICS["📊 Analytics & Visualization"]
        I1["Advanced SQL\n(CTEs • Window Functions\nPartitioning • Indexing)"]
        I2["run_queries.py\nSQLite Analytics Runner"]
        I3["Dashboard\ndashboard/index.html\nChart.js • 9 Charts"]
    end

    A1 --> B1 --> C1 --> C2 --> C3 --> D1
    A1 --> C4
    A2 --> B2 --> E2
    A3 --> C1

    C5 --> C1
    C5 --> C2
    C5 --> C3

    D1 --> D3
    D1 --> D4
    D4 --> D2
    D3 --> D2

    D1 --> E1
    D1 --> I2
    E1 --> |Parquet Output| I3
    D2 --> SNOWFLAKE
    D2 --> SECURITY

    E1 --> H3
    E3 --> H3

    D2 --> F1 & F2 & F3 & F4
    D2 --> G1 & G2 & G3 & G4
    D2 --> H1 & H2

    D1 --> I1
    I1 --> I2
    I2 --> I3

    classDef source    fill:#1a2540,stroke:#5b8dee,stroke-width:2px,color:#e8edf8
    classDef pipeline  fill:#1a1a35,stroke:#a259ff,stroke-width:2px,color:#e8edf8
    classDef dw        fill:#0d2030,stroke:#00c9a7,stroke-width:2px,color:#e8edf8
    classDef spark     fill:#2a1818,stroke:#ff6b6b,stroke-width:2px,color:#e8edf8
    classDef snowflake fill:#102040,stroke:#5b8dee,stroke-width:2px,color:#e8edf8
    classDef security  fill:#1a1040,stroke:#a259ff,stroke-width:2px,color:#e8edf8
    classDef analytics fill:#0d2518,stroke:#00c9a7,stroke-width:2px,color:#e8edf8

    class A1,A2,A3 source
    class C1,C2,C3,C4,C5,B1,B2 pipeline
    class D1,D2,D3,D4 dw
    class E1,E2,E3 spark
    class F1,F2,F3,F4 snowflake
    class G1,G2,G3,G4 security
    class I1,I2,I3 analytics
```

---

## Technology Decision Matrix

| Component | Tool | Rationale |
|---|---|---|
| Data Generation | Python + Faker | Realistic synthetic data, reproducible seeds |
| Local DW | SQLite | Zero-install, portable, compatible with pandas |
| Cloud DW | Snowflake | Industry-standard, clustering, Time Travel, RBAC |
| Schema | Star + Snowflake | Star for query simplicity; Snowflake for storage efficiency |
| ETL | Python (pandas) | Flexible, readable, battle-tested for batch processing |
| ELT | SQL-in-DB | Push transform logic to database engine for performance |
| Batch Processing | PySpark | Scalable, handles 500K+ rows; Parquet output |
| Streaming | PySpark Structured Streaming | Exactly-once semantics, windowed aggregations |
| Security | Snowflake native | Dynamic masking + row policies integrated with RBAC |
| Visualization | Chart.js + Vanilla JS | Standalone, zero-dependency, runs in any browser |

---

## Data Flow

```
1. GENERATE   → generate_data.py creates 7 CSV files (500K+ rows total)
2. EXTRACT    → extract.py validates schema, loads DataFrames
3. TRANSFORM  → transform.py cleans, enriches, generates dim_date
4. LOAD       → load.py upserts to SQLite with surrogate key mapping
5. ELT        → elt_pipeline.py demonstrates in-DB SQL transforms
6. SPARK      → batch jobs aggregate and write Parquet; streaming runs windows
7. SNOWFLAKE  → DDL, clustering, Time Travel, VARIANT all demonstrated in SQL
8. SECURITY   → RBAC, masking, RLS policies applied on Snowflake tier
9. ANALYZE    → run_queries.py executes advanced SQL, shows results
10. VISUALIZE → dashboard/index.html renders 9 interactive Chart.js charts
```
