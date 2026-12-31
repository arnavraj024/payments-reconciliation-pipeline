-- =============================================================================
-- 01_staging_dedup.sql
-- Cleans raw payment ledger and bank settlement feeds, enforces strict types
-- (DECIMAL(14, 2) for INR amounts to prevent floating-point drift), and
-- deduplicates webhook events using ROW_NUMBER().
-- =============================================================================

CREATE OR REPLACE TABLE stg_transactions_ranked AS
SELECT
    TRIM(txn_id) AS txn_id,
    TRIM(event_id) AS event_id,
    UPPER(TRIM(merchant_id)) AS merchant_id,
    UPPER(TRIM(customer_id)) AS customer_id,
    UPPER(TRIM(bank_code)) AS bank_code,
    UPPER(TRIM(payment_rail)) AS payment_rail,
    TRY_CAST(amount_inr AS DECIMAL(14, 2)) AS amount_inr,
    UPPER(TRIM(currency)) AS currency,
    UPPER(TRIM(status)) AS status,
    CASE
        WHEN UPPER(TRIM(status)) = 'SUCCESS' THEN NULL
        ELSE NULLIF(UPPER(TRIM(error_code)), '')
    END AS error_code,
    TRY_CAST(created_at AS TIMESTAMP) AS created_at,
    TRY_CAST(updated_at AS TIMESTAMP) AS updated_at,
    CAST(TRY_CAST(created_at AS TIMESTAMP) AS DATE) AS txn_date,
    DATE_TRUNC('hour', TRY_CAST(created_at AS TIMESTAMP)) AS txn_hour,
    ROW_NUMBER() OVER (
        PARTITION BY TRIM(txn_id)
        ORDER BY TRY_CAST(updated_at AS TIMESTAMP) DESC, TRIM(event_id) DESC
    ) AS rn
FROM raw_transactions
WHERE txn_id IS NOT NULL
  AND TRIM(txn_id) <> '';

-- Canonical deduplicated transaction ledger (1 row per txn_id).
CREATE OR REPLACE TABLE stg_transactions AS
SELECT
    txn_id,
    event_id,
    merchant_id,
    customer_id,
    bank_code,
    payment_rail,
    amount_inr,
    currency,
    status,
    error_code,
    created_at,
    updated_at,
    txn_date,
    txn_hour
FROM stg_transactions_ranked
WHERE rn = 1;

-- Retained duplicate webhook rows for auditability and DQ metrics.
CREATE OR REPLACE TABLE stg_transactions_dupes AS
SELECT
    txn_id,
    event_id,
    merchant_id,
    customer_id,
    bank_code,
    payment_rail,
    amount_inr,
    currency,
    status,
    error_code,
    created_at,
    updated_at,
    txn_date,
    txn_hour,
    rn
FROM stg_transactions_ranked
WHERE rn > 1;

DROP TABLE IF EXISTS stg_transactions_ranked;

-- Clean and defensively deduplicate bank settlements (1 row per txn_id).
CREATE OR REPLACE TABLE stg_settlements_ranked AS
SELECT
    TRIM(settlement_id) AS settlement_id,
    TRIM(txn_id) AS txn_id,
    UPPER(TRIM(settlement_batch_id)) AS settlement_batch_id,
    UPPER(TRIM(bank_code)) AS bank_code,
    TRY_CAST(settled_amount_inr AS DECIMAL(14, 2)) AS settled_amount_inr,
    UPPER(TRIM(currency)) AS currency,
    UPPER(TRIM(settlement_status)) AS settlement_status,
    TRY_CAST(settled_at AS TIMESTAMP) AS settled_at,
    CAST(TRY_CAST(settled_at AS TIMESTAMP) AS DATE) AS settlement_date,
    UPPER(TRIM(utr_number)) AS utr_number,
    ROW_NUMBER() OVER (
        PARTITION BY TRIM(txn_id)
        ORDER BY TRY_CAST(settled_at AS TIMESTAMP) DESC, TRIM(settlement_id) DESC
    ) AS rn
FROM raw_settlements
WHERE settlement_id IS NOT NULL
  AND TRIM(settlement_id) <> ''
  AND txn_id IS NOT NULL
  AND TRIM(txn_id) <> '';

CREATE OR REPLACE TABLE stg_settlements AS
SELECT
    settlement_id,
    txn_id,
    settlement_batch_id,
    bank_code,
    settled_amount_inr,
    currency,
    settlement_status,
    settled_at,
    settlement_date,
    utr_number
FROM stg_settlements_ranked
WHERE rn = 1;

CREATE OR REPLACE TABLE stg_settlements_dupes AS
SELECT
    settlement_id,
    txn_id,
    settlement_batch_id,
    bank_code,
    settled_amount_inr,
    currency,
    settlement_status,
    settled_at,
    settlement_date,
    utr_number,
    rn
FROM stg_settlements_ranked
WHERE rn > 1;

DROP TABLE IF EXISTS stg_settlements_ranked;
