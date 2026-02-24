-- ============================================================
-- Security – Row-Level Security (Row Access Policies)
-- Restricts which rows a user can query based on session context
-- ============================================================

-- ── 1. Country-Based Row Policy ────────────────────────────
-- DATA_ENGINEER and SYSADMIN: see all countries
-- DATA_ANALYST: sees all countries (for analysis)
-- DASHBOARD_VIEWER: sees only their assigned country
-- (country_assignment stored in a mapping table)

-- Mapping table: role → allowed countries
CREATE TABLE IF NOT EXISTS rls_country_access (
    role_name   VARCHAR(100) NOT NULL,
    country     VARCHAR(100) NOT NULL
);

INSERT INTO rls_country_access VALUES
    ('DASHBOARD_VIEWER_US', 'United States'),
    ('DASHBOARD_VIEWER_IN', 'India'),
    ('DASHBOARD_VIEWER_EU', 'Germany'),
    ('DASHBOARD_VIEWER_EU', 'France'),
    ('DASHBOARD_VIEWER_EU', 'United Kingdom');

-- Row Access Policy on fact_views (via dim_location join)
CREATE ROW ACCESS POLICY IF NOT EXISTS location_row_policy
AS (location_key NUMBER) RETURNS BOOLEAN ->
    CASE
        -- Admins and engineers see everything
        WHEN CURRENT_ROLE() IN ('DATA_ENGINEER', 'SYSADMIN', 'DATA_SCIENTIST') THEN TRUE
        -- Analysts see everything (aggregate, not per-user restricted)
        WHEN CURRENT_ROLE() = 'DATA_ANALYST' THEN TRUE
        -- Viewers: only see rows matching their country assignment
        WHEN EXISTS (
            SELECT 1
            FROM rls_country_access rca
            JOIN dim_location dl ON rca.country = dl.country
            WHERE rca.role_name = CURRENT_ROLE()
              AND dl.location_key = location_key
        ) THEN TRUE
        ELSE FALSE
    END;

ALTER TABLE fact_views ADD ROW ACCESS POLICY location_row_policy ON (location_key);

-- ── 2. Subscription-Tier Row Policy ───────────────────────
-- Marketing team only sees Free/Basic user data
-- Finance team sees Premium/Standard data only
CREATE ROW ACCESS POLICY IF NOT EXISTS subscription_row_policy
AS (subscription_type VARCHAR) RETURNS BOOLEAN ->
    CASE
        WHEN CURRENT_ROLE() IN ('DATA_ENGINEER', 'SYSADMIN', 'DATA_ANALYST') THEN TRUE
        WHEN CURRENT_ROLE() = 'MARKETING_ANALYST'
            THEN subscription_type IN ('Free', 'Basic')
        WHEN CURRENT_ROLE() = 'FINANCE_ANALYST'
            THEN subscription_type IN ('Standard', 'Premium')
        ELSE FALSE
    END;

-- Apply policy to dim_user on subscription_type column
ALTER TABLE dim_user
    ADD ROW ACCESS POLICY subscription_row_policy ON (subscription_type);

-- ── 3. Revenue Row Policy (date-based access) ─────────────
-- Only allow analysts to see revenue from the last 12 months
-- Prevents access to historical data beyond retention window
CREATE ROW ACCESS POLICY IF NOT EXISTS revenue_date_policy
AS (date_key NUMBER) RETURNS BOOLEAN ->
    CASE
        WHEN CURRENT_ROLE() IN ('DATA_ENGINEER', 'SYSADMIN') THEN TRUE
        WHEN CURRENT_ROLE() IN ('DATA_ANALYST', 'DATA_SCIENTIST')
            THEN date_key >= TO_NUMBER(TO_CHAR(DATEADD(YEAR, -1, CURRENT_DATE()), 'YYYYMMDD'))
        ELSE FALSE
    END;

ALTER TABLE fact_revenue ADD ROW ACCESS POLICY revenue_date_policy ON (date_key);

-- ── 4. Inspect Active Row Access Policies ─────────────────
SHOW ROW ACCESS POLICIES IN SCHEMA STREAMING_ANALYTICS.PROD;
SELECT * FROM INFORMATION_SCHEMA.POLICY_REFERENCES
WHERE POLICY_KIND = 'ROW_ACCESS_POLICY';

-- ── 5. Test Row Policy Enforcement ────────────────────────
-- As DASHBOARD_VIEWER_US, only US rows should be returned:
-- USE ROLE DASHBOARD_VIEWER_US;
-- SELECT COUNT(*), country FROM fact_views fv
-- JOIN dim_location l ON fv.location_key = l.location_key
-- GROUP BY country;
-- → Should return only "United States" rows

-- ── 6. Remove a Policy ────────────────────────────────────
-- ALTER TABLE fact_views DROP ROW ACCESS POLICY location_row_policy;
