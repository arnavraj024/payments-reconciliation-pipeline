-- =============================================================================
-- 02_reconciliation.sql
-- Reconciles canonical SUCCESS transactions against bank settlements using a
-- FULL OUTER JOIN and classifies every record into exactly one status:
--   - MATCHED
--   - MISSING_SETTLEMENT
--   - AMOUNT_MISMATCH
--   - ORPHAN_SETTLEMENT (covering both non-existent and FAILED txn_ids)
--
-- Sign convention:
--   amount_diff_inr = ledger_amount_inr - settled_amount_inr
--     + positive => bank owes us (MISSING_SETTLEMENT or under-settlement)
--     - negative => over-settlement or ORPHAN_SETTLEMENT
--   exposure_inr = ABS(amount_diff_inr) (gross unreconciled INR exposure)
-- =============================================================================

CREATE OR REPLACE TABLE fct_reconciliation AS
WITH ledger_success AS (
    SELECT *
    FROM stg_transactions
    WHERE status = 'SUCCESS'
),
ledger_failed AS (
    SELECT
        txn_id,
        merchant_id,
        bank_code,
        payment_rail,
        status,
        error_code,
        amount_inr,
        created_at,
        txn_date,
        txn_hour
    FROM stg_transactions
    WHERE status = 'FAILED'
),
reconciled AS (
    SELECT
        COALESCE(t.txn_id, s.txn_id) AS txn_id,
        s.settlement_id,
        s.utr_number,
        s.settlement_batch_id,
        COALESCE(t.txn_date, f.txn_date, s.settlement_date) AS txn_date,
        COALESCE(t.txn_hour, f.txn_hour, DATE_TRUNC('hour', s.settled_at)) AS txn_hour,
        COALESCE(t.bank_code, s.bank_code, f.bank_code, 'UNKNOWN') AS bank_code,
        COALESCE(t.payment_rail, f.payment_rail, 'UNKNOWN') AS payment_rail,
        COALESCE(t.merchant_id, f.merchant_id, 'EXTERNAL') AS merchant_id,
        COALESCE(t.status, f.status, 'NOT_IN_LEDGER') AS ledger_status,
        f.error_code AS failed_error_code,
        CAST(t.amount_inr AS DECIMAL(14, 2)) AS ledger_amount_inr,
        CAST(s.settled_amount_inr AS DECIMAL(14, 2)) AS settled_amount_inr,
        CAST(COALESCE(t.amount_inr, 0) - COALESCE(s.settled_amount_inr, 0) AS DECIMAL(14, 2)) AS amount_diff_inr,
        CAST(ABS(COALESCE(t.amount_inr, 0) - COALESCE(s.settled_amount_inr, 0)) AS DECIMAL(14, 2)) AS exposure_inr,
        CASE
            WHEN t.txn_id IS NOT NULL AND s.settlement_id IS NULL THEN 'MISSING_SETTLEMENT'
            WHEN t.txn_id IS NULL AND s.settlement_id IS NOT NULL THEN 'ORPHAN_SETTLEMENT'
            WHEN t.amount_inr = s.settled_amount_inr THEN 'MATCHED'
            ELSE 'AMOUNT_MISMATCH'
        END AS recon_status,
        CASE
            WHEN t.txn_id IS NULL AND s.settlement_id IS NOT NULL AND f.txn_id IS NOT NULL THEN 'SETTLED_FAILED_TXN'
            WHEN t.txn_id IS NULL AND s.settlement_id IS NOT NULL AND f.txn_id IS NULL THEN 'NON_EXISTENT_TXN'
            ELSE NULL
        END AS orphan_reason,
        COALESCE(t.created_at, f.created_at) AS txn_created_at,
        s.settled_at,
        CASE
            WHEN COALESCE(t.created_at, f.created_at) IS NOT NULL AND s.settled_at IS NOT NULL
                THEN ROUND(EXTRACT(EPOCH FROM (s.settled_at - COALESCE(t.created_at, f.created_at))) / 3600.0, 2)
            ELSE NULL
        END AS settlement_lag_hours
    FROM ledger_success AS t
    FULL OUTER JOIN stg_settlements AS s
        ON t.txn_id = s.txn_id
    LEFT JOIN ledger_failed AS f
        ON t.txn_id IS NULL
       AND s.txn_id = f.txn_id
)
SELECT *
FROM reconciled
ORDER BY txn_date ASC, recon_status ASC, txn_id ASC;

-- Exception-only mart ready for BI export and operational triage.
CREATE OR REPLACE TABLE mart_reconciliation_exceptions AS
SELECT
    txn_id,
    settlement_id,
    utr_number,
    settlement_batch_id,
    txn_date,
    txn_hour,
    bank_code,
    payment_rail,
    merchant_id,
    ledger_status,
    failed_error_code,
    recon_status,
    orphan_reason,
    ledger_amount_inr,
    settled_amount_inr,
    amount_diff_inr,
    exposure_inr,
    txn_created_at,
    settled_at,
    settlement_lag_hours
FROM fct_reconciliation
WHERE recon_status <> 'MATCHED'
ORDER BY exposure_inr DESC, txn_date ASC, txn_id ASC;
