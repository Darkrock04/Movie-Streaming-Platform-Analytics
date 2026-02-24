-- ============================================================
-- Security – Dynamic Data Masking Policies
-- Mask PII fields based on current role at query time
-- ============================================================

-- ── 1. Email Masking Policy ────────────────────────────────
-- DATA_ENGINEER and DATA_SCIENTIST: see real email
-- DATA_ANALYST: see domain only (e.g. j***@gmail.com)
-- DASHBOARD_VIEWER: see fully masked
CREATE MASKING POLICY IF NOT EXISTS email_mask AS (val STRING) RETURNS STRING ->
    CASE
        WHEN CURRENT_ROLE() IN ('DATA_ENGINEER', 'SYSADMIN', 'DATA_SCIENTIST') THEN val
        WHEN CURRENT_ROLE() = 'DATA_ANALYST'
            THEN REGEXP_REPLACE(val, '(^[^@]{1,2})[^@]*(@.*)', '\\1***\\2')
        ELSE '***@***.***'
    END;

-- Apply email mask to dim_user
ALTER TABLE dim_user MODIFY COLUMN email
    SET MASKING POLICY email_mask;

-- ── 2. Phone Number Masking ────────────────────────────────
CREATE MASKING POLICY IF NOT EXISTS phone_mask AS (val STRING) RETURNS STRING ->
    CASE
        WHEN CURRENT_ROLE() IN ('DATA_ENGINEER', 'SYSADMIN') THEN val
        WHEN CURRENT_ROLE() = 'DATA_SCIENTIST'
            THEN REGEXP_REPLACE(val, '\\d{4}$', 'XXXX')   -- Mask last 4 digits
        ELSE '***-***-XXXX'
    END;

ALTER TABLE dim_user MODIFY COLUMN phone
    SET MASKING POLICY phone_mask;

-- ── 3. Age Masking (range bucketing) ──────────────────────
CREATE MASKING POLICY IF NOT EXISTS age_mask AS (val NUMBER) RETURNS NUMBER ->
    CASE
        WHEN CURRENT_ROLE() IN ('DATA_ENGINEER', 'SYSADMIN', 'DATA_SCIENTIST') THEN val
        -- Analysts see age bucketed to decade (30 instead of 34)
        WHEN CURRENT_ROLE() = 'DATA_ANALYST' THEN FLOOR(val / 10) * 10
        ELSE -1  -- Viewers get -1 (unknown)
    END;

ALTER TABLE dim_user MODIFY COLUMN age
    SET MASKING POLICY age_mask;

-- ── 4. Revenue Amount Masking ────────────────────────────
-- Non-engineers see amounts rounded to nearest $10
CREATE MASKING POLICY IF NOT EXISTS amount_mask AS (val FLOAT) RETURNS FLOAT ->
    CASE
        WHEN CURRENT_ROLE() IN ('DATA_ENGINEER', 'SYSADMIN') THEN val
        WHEN CURRENT_ROLE() = 'DATA_SCIENTIST'  THEN ROUND(val)     -- Round to $1
        WHEN CURRENT_ROLE() = 'DATA_ANALYST'    THEN ROUND(val, -1) -- Round to $10
        ELSE NULL   -- Viewers see NULL
    END;

ALTER TABLE fact_revenue MODIFY COLUMN amount
    SET MASKING POLICY amount_mask;

-- ── 5. Transaction ID Masking ─────────────────────────────
CREATE MASKING POLICY IF NOT EXISTS txn_id_mask AS (val STRING) RETURNS STRING ->
    CASE
        WHEN CURRENT_ROLE() IN ('DATA_ENGINEER', 'SYSADMIN') THEN val
        ELSE CONCAT('TXN-', RIGHT(val, 6))   -- Show only last 6 chars
    END;

ALTER TABLE fact_revenue MODIFY COLUMN transaction_id
    SET MASKING POLICY txn_id_mask;

-- ── 6. Verify Masking Is Active ───────────────────────────
-- As DATA_ANALYST:
-- USE ROLE DATA_ANALYST;
-- SELECT user_id, email, phone, age FROM dim_user LIMIT 5;
-- → email shows j***@gmail.com, phone shows ***-***-XXXX, age shows decade

-- As DATA_ENGINEER:
-- USE ROLE DATA_ENGINEER;
-- SELECT user_id, email, phone, age FROM dim_user LIMIT 5;
-- → Full unmasked values visible

-- ── 7. Inspect Masking Policies ───────────────────────────
SHOW MASKING POLICIES IN SCHEMA STREAMING_ANALYTICS.PROD;
SELECT * FROM INFORMATION_SCHEMA.POLICY_REFERENCES
    WHERE POLICY_KIND = 'MASKING_POLICY';

-- ── 8. Column-Level Encryption (Enterprise) ───────────────
-- Tokenize credit card numbers
-- CREATE MASKING POLICY IF NOT EXISTS card_mask AS (val STRING) RETURNS STRING ->
--     CASE
--         WHEN CURRENT_ROLE() = 'SYSADMIN' THEN val
--         ELSE CONCAT('****-****-****-', RIGHT(val, 4))
--     END;
