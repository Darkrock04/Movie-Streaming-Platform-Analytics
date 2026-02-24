# Data Governance Framework
## Movie Streaming Platform Analytics

---

## 1. Overview

This document defines the **Data Governance Framework** for the Movie Streaming Platform Analytics project. It establishes policies for data classification, access control, data quality, lineage, retention, and compliance with privacy regulations (GDPR, CCPA).

---

## 2. Data Classification

| Classification | Definition | Examples | Access |
|---|---|---|---|
| **PUBLIC** | Non-sensitive, shareable | Genre names, movie titles | All roles |
| **INTERNAL** | Business-use only | Viewing counts, revenue totals | DATA_ANALYST+ |
| **CONFIDENTIAL** | PII or sensitive business data | Email, age, subscription fees | DATA_ENGINEER only (masked for others) |
| **RESTRICTED** | Highly sensitive / regulated | Phone, transaction IDs, payment methods | SYSADMIN + encrypted |

---

## 3. PII Inventory

| Table | Column | Classification | Masking Applied |
|---|---|---|---|
| `dim_user` | `email` | CONFIDENTIAL | Dynamic masking (domain-only for analysts) |
| `dim_user` | `phone` | RESTRICTED | Masked last-4 digits |
| `dim_user` | `age` | CONFIDENTIAL | Decade bucketing for non-engineers |
| `fact_revenue` | `amount` | CONFIDENTIAL | Rounded by role tier |
| `fact_revenue` | `transaction_id` | RESTRICTED | Last-6 chars visible to analysts |
| `dim_user` | `username` | INTERNAL | Visible to DATA_ANALYST+ |

---

## 4. Data Lineage

```
Raw Sources (CSV / Kafka)
       │
       ▼
[Staging Tables – stg_*]   (Snowflake transient, 0-day retention)
       │
       ├──► Python ETL → [Transformed DataFrames]
       │                          │
       │                          ▼
       │              [SQLite DW / Snowflake Prod]
       │
       └──► PySpark Batch/Stream → [Parquet Output]
                                          │
                                          ▼
                               [Aggregated Summary Tables]
                                          │
                                          ▼
                                [Dashboard / Reports]
```

**Lineage tracking tools:**
- **Snowflake**: Access History view (`ACCOUNT_USAGE.ACCESS_HISTORY`) tracks every column read and written
- **ETL**: `etl_audit.json` captures run ID, timestamps, row counts per table
- **Spark**: Spark UI lineage DAG shows inter-stage dependencies

---

## 5. Data Quality Rules

| Rule | Table | Check | Action on Failure |
|---|---|---|---|
| Not-null user_id | `dim_user`, `fact_views` | `COUNT(*) WHERE user_id IS NULL = 0` | Reject row |
| Valid completion_pct | `fact_views` | `0 ≤ completion_pct ≤ 100` | Clamp to [0, 100] |
| Positive watch duration | `fact_views` | `watch_duration_mins > 0` | Drop row |
| Valid subscription type | `dim_user` | `IN ('Free','Basic','Standard','Premium')` | Default to 'Free' |
| Positive revenue amount | `fact_revenue` | `amount >= 0` | Drop row |
| Referential integrity | `fact_views → dim_user` | All user_key exist in `dim_user` | Log + skip |
| No duplicate view events | `fact_views` | `COUNT(*) GROUP BY view_id HAVING COUNT > 1 = 0` | Deduplicate |

---

## 6. Retention Policies

| Table | Retention Period | Reason |
|---|---|---|
| `stg_raw_events` | 0 days (transient) | Staging only, processed immediately |
| `fact_views` | 7 days Time Travel | GDPR right-to-erasure baseline |
| `fact_revenue` | 14 days Time Travel + 7 years archive | Financial compliance |
| `dim_user` | 30 days Time Travel | Account change audit |
| Raw Kafka events | 7 days (Kafka retention) | Source recovery window |
| ETL audit logs | 2 years | Operational auditing |

---

## 7. GDPR / CCPA Alignment

| Requirement | Implementation |
|---|---|
| **Right to Access** | Per-user data extract query available for support tickets |
| **Right to Erasure** | `DELETE FROM dim_user WHERE user_id = ?` + cascade to facts |
| **Data Minimization** | Only collect fields needed for analytics; no raw passwords stored |
| **Purpose Limitation** | Data used only for streaming analytics; separate consent for marketing |
| **Cross-border Transfer** | Snowflake region pinned to user's geography; EU users → EU region |
| **Breach Notification** | Snowflake audit logs + alerting pipeline within 72-hour SLA |

---

## 8. Data Catalog

| Entity | Owner | Steward | Update Frequency | SLA |
|---|---|---|---|---|
| `fact_views` | Data Engineering | Analytics | Near real-time (Kafka) | 15 min lag |
| `fact_revenue` | Finance | Data Engineering | Daily batch | T+1 |
| `dim_user` | Product | Data Engineering | Near real-time (SCD2) | 1 hour lag |
| `dim_movie` | Content | Data Engineering | Weekly | T+7 |
| Spark Parquet output | Data Engineering | Data Science | Daily | T+4h |

---

## 9. Access Request Workflow

```
1. User raises access request via IT Service Desk
2. Data Steward reviews classification of requested tables
3. Manager approval required for CONFIDENTIAL and above
4. Data Governance Committee approval for RESTRICTED
5. SYSADMIN creates/updates Snowflake role assignment
6. Access granted with expiry date (max 12 months)
7. Quarterly access review and re-certification
```

---

## 10. Monitoring & Alerting

- **Failed logins**: Alert if > 5 failed login attempts in 10 minutes
- **Data exfiltration**: Alert if any user queries > 1M rows in a session
- **Schema changes**: Alert on any DDL changes to production tables
- **Cost anomalies**: Resource Monitor alerts at 75% / 90% / 100% of credit quota
- **DQ failures**: ETL pipeline fails and writes to `etl_audit.json` with status = FAILED
