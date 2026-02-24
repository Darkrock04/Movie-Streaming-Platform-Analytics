-- ============================================================
-- Security – RBAC (Role-Based Access Control)
-- 4-tier role hierarchy for the streaming analytics platform
-- ============================================================

-- ── 1. Create Role Hierarchy ───────────────────────────────
-- Tier 1: Sysadmin (manages infrastructure)
-- Tier 2: DATA_ENGINEER (full DW access, ETL ownership)
-- Tier 3: DATA_ANALYST (read-only DW + aggregations)
-- Tier 4: DASHBOARD_VIEWER (read-only on summary views only)

CREATE ROLE IF NOT EXISTS DATA_ENGINEER;
CREATE ROLE IF NOT EXISTS DATA_ANALYST;
CREATE ROLE IF NOT EXISTS DASHBOARD_VIEWER;
CREATE ROLE IF NOT EXISTS DATA_SCIENTIST;

-- Grant hierarchy: each role inherits the one below it
GRANT ROLE DATA_ANALYST    TO ROLE DATA_ENGINEER;
GRANT ROLE DASHBOARD_VIEWER TO ROLE DATA_ANALYST;

-- Grant roles to SYSADMIN for management
GRANT ROLE DATA_ENGINEER   TO ROLE SYSADMIN;
GRANT ROLE DATA_ANALYST    TO ROLE SYSADMIN;
GRANT ROLE DATA_SCIENTIST  TO ROLE SYSADMIN;

-- ── 2. Warehouse Access ────────────────────────────────────
GRANT USAGE ON WAREHOUSE ETL_WH       TO ROLE DATA_ENGINEER;
GRANT USAGE ON WAREHOUSE ANALYTICS_WH TO ROLE DATA_ANALYST;
GRANT USAGE ON WAREHOUSE ANALYTICS_WH TO ROLE DATA_SCIENTIST;
GRANT USAGE ON WAREHOUSE ANALYTICS_WH TO ROLE DASHBOARD_VIEWER;

-- ── 3. Database & Schema Access ───────────────────────────
GRANT USAGE ON DATABASE STREAMING_ANALYTICS   TO ROLE DATA_ENGINEER;
GRANT USAGE ON DATABASE STREAMING_ANALYTICS   TO ROLE DATA_ANALYST;
GRANT USAGE ON DATABASE STREAMING_ANALYTICS   TO ROLE DATA_SCIENTIST;
GRANT USAGE ON DATABASE STREAMING_ANALYTICS   TO ROLE DASHBOARD_VIEWER;

GRANT USAGE ON SCHEMA STREAMING_ANALYTICS.PROD TO ROLE DATA_ENGINEER;
GRANT USAGE ON SCHEMA STREAMING_ANALYTICS.PROD TO ROLE DATA_ANALYST;
GRANT USAGE ON SCHEMA STREAMING_ANALYTICS.PROD TO ROLE DATA_SCIENTIST;
GRANT USAGE ON SCHEMA STREAMING_ANALYTICS.PROD TO ROLE DASHBOARD_VIEWER;

-- ── 4. Table-Level Grants ──────────────────────────────────

-- DATA_ENGINEER: Full DML access to all tables
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA STREAMING_ANALYTICS.PROD
    TO ROLE DATA_ENGINEER;

-- DATA_ANALYST: SELECT on all tables (PII columns masked via policies)
GRANT SELECT ON TABLE fact_views        TO ROLE DATA_ANALYST;
GRANT SELECT ON TABLE fact_revenue      TO ROLE DATA_ANALYST;
GRANT SELECT ON TABLE dim_user          TO ROLE DATA_ANALYST;
GRANT SELECT ON TABLE dim_movie         TO ROLE DATA_ANALYST;
GRANT SELECT ON TABLE dim_genre         TO ROLE DATA_ANALYST;
GRANT SELECT ON TABLE dim_date          TO ROLE DATA_ANALYST;
GRANT SELECT ON TABLE dim_device        TO ROLE DATA_ANALYST;
GRANT SELECT ON TABLE dim_location      TO ROLE DATA_ANALYST;

-- DATA_SCIENTIST: SELECT on all + INSERT into ML feature tables
GRANT SELECT ON ALL TABLES IN SCHEMA STREAMING_ANALYTICS.PROD TO ROLE DATA_SCIENTIST;

-- DASHBOARD_VIEWER: SELECT only on summary views (no raw PII tables)
CREATE VIEW IF NOT EXISTS vw_genre_summary AS
SELECT g.genre_name, COUNT(fv.view_id) AS total_views, AVG(fv.completion_pct) AS avg_completion
FROM fact_views fv JOIN dim_movie m ON fv.movie_key = m.movie_key
JOIN dim_genre g ON m.genre_id = g.genre_id
GROUP BY g.genre_name;

CREATE VIEW IF NOT EXISTS vw_monthly_revenue AS
SELECT d.year, d.month_name, fr.revenue_type, SUM(fr.amount) AS total_revenue
FROM fact_revenue fr JOIN dim_date d ON fr.date_key = d.date_key
WHERE fr.payment_status = 'Completed'
GROUP BY d.year, d.month_name, fr.revenue_type;

GRANT SELECT ON VIEW vw_genre_summary    TO ROLE DASHBOARD_VIEWER;
GRANT SELECT ON VIEW vw_monthly_revenue  TO ROLE DASHBOARD_VIEWER;
GRANT SELECT ON TABLE mv_monthly_genre_views TO ROLE DASHBOARD_VIEWER;

-- ── 5. Create Users and Assign Roles ──────────────────────
CREATE USER IF NOT EXISTS etl_service_user
    PASSWORD = 'Str0ng!Pass2026'
    DEFAULT_ROLE = DATA_ENGINEER
    MUST_CHANGE_PASSWORD = FALSE;
GRANT ROLE DATA_ENGINEER   TO USER etl_service_user;

CREATE USER IF NOT EXISTS analyst_user
    PASSWORD = 'An@lyst2026!'
    DEFAULT_ROLE = DATA_ANALYST
    MUST_CHANGE_PASSWORD = TRUE;
GRANT ROLE DATA_ANALYST    TO USER analyst_user;

CREATE USER IF NOT EXISTS viewer_user
    PASSWORD = 'V1ewer2026!'
    DEFAULT_ROLE = DASHBOARD_VIEWER
    MUST_CHANGE_PASSWORD = TRUE;
GRANT ROLE DASHBOARD_VIEWER TO USER viewer_user;

-- ── 6. Object Ownership ────────────────────────────────────
-- Transfer fact table ownership to DATA_ENGINEER role
GRANT OWNERSHIP ON TABLE fact_views   TO ROLE DATA_ENGINEER COPY CURRENT GRANTS;
GRANT OWNERSHIP ON TABLE fact_revenue TO ROLE DATA_ENGINEER COPY CURRENT GRANTS;

-- ── 7. Future Grant (auto-apply to new tables) ────────────
GRANT SELECT ON FUTURE TABLES IN SCHEMA STREAMING_ANALYTICS.PROD TO ROLE DATA_ANALYST;
GRANT SELECT ON FUTURE VIEWS  IN SCHEMA STREAMING_ANALYTICS.PROD TO ROLE DASHBOARD_VIEWER;

-- ── 8. Audit: Show Role Grants ────────────────────────────
SHOW GRANTS TO ROLE DATA_ANALYST;
SHOW GRANTS TO ROLE DATA_ENGINEER;
SHOW GRANTS ON TABLE fact_views;
