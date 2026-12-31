-- =============================================================================
-- 03_kpi_marts.sql
-- Builds analytical marts for:
--   (a) Hourly and daily success rates by bank, payment rail, and error code.
--   (b) Rolling 3-hour failure-rate anomaly detection via SQL window functions.
--   (c) Daily reconciliation control summary with INR exception exposure.
-- =============================================================================

-- (a) + (b) Hourly success rate mart with rolling 3-hour anomaly detection.
CREATE OR REPLACE TABLE mart_kpi_hourly_sr AS
WITH hourly_base AS (
    SELECT
        t.txn_hour,
        t.txn_date,
        t.bank_code,
        t.payment_rail,
        COUNT(*) AS total_txns,
        COUNT(*) FILTER (WHERE t.status = 'SUCCESS') AS success_txns,
        COUNT(*) FILTER (WHERE t.status = 'FAILED') AS failed_txns,
        CAST(SUM(t.amount_inr) AS DECIMAL(16, 2)) AS gross_volume_inr,
        CAST(COALESCE(SUM(r.settled_amount_inr), 0) AS DECIMAL(16, 2)) AS settled_volume_inr,
        COUNT(*) FILTER (WHERE t.error_code = 'GW_TIMEOUT') AS gw_timeout_count
    FROM stg_transactions AS t
    LEFT JOIN fct_reconciliation AS r
        ON t.txn_id = r.txn_id
       AND r.recon_status IN ('MATCHED', 'AMOUNT_MISMATCH')
    GROUP BY t.txn_hour, t.txn_date, t.bank_code, t.payment_rail
),
top_error AS (
    SELECT
        txn_hour,
        bank_code,
        payment_rail,
        error_code AS top_error_code
    FROM (
        SELECT
            txn_hour,
            bank_code,
            payment_rail,
            error_code,
            COUNT(*) AS err_cnt,
            ROW_NUMBER() OVER (
                PARTITION BY txn_hour, bank_code, payment_rail
                ORDER BY COUNT(*) DESC, error_code ASC
            ) AS rn
        FROM stg_transactions
        WHERE status = 'FAILED'
          AND error_code IS NOT NULL
        GROUP BY txn_hour, bank_code, payment_rail, error_code
    )
    WHERE rn = 1
),
windowed AS (
    SELECT
        h.txn_hour,
        h.txn_date,
        h.bank_code,
        h.payment_rail,
        h.total_txns,
        h.success_txns,
        h.failed_txns,
        ROUND(100.0 * h.success_txns / NULLIF(h.total_txns, 0), 2) AS success_rate_pct,
        ROUND(100.0 * h.failed_txns / NULLIF(h.total_txns, 0), 2) AS failure_rate_pct,
        h.gross_volume_inr,
        h.settled_volume_inr,
        h.gw_timeout_count,
        e.top_error_code,
        -- True calendar 3-hour rolling window (resilient to sparse overnight hours).
        SUM(h.total_txns) OVER (
            PARTITION BY h.bank_code, h.payment_rail
            ORDER BY h.txn_hour
            RANGE BETWEEN INTERVAL 2 HOURS PRECEDING AND CURRENT ROW
        ) AS rolling_3h_txns,
        SUM(h.failed_txns) OVER (
            PARTITION BY h.bank_code, h.payment_rail
            ORDER BY h.txn_hour
            RANGE BETWEEN INTERVAL 2 HOURS PRECEDING AND CURRENT ROW
        ) AS rolling_3h_failed,
        -- Weighted overall baseline failure rate for the bank + rail pair.
        ROUND(
            100.0 * SUM(h.failed_txns) OVER (PARTITION BY h.bank_code, h.payment_rail)
            / NULLIF(SUM(h.total_txns) OVER (PARTITION BY h.bank_code, h.payment_rail), 0),
            2
        ) AS baseline_failure_rate_pct
    FROM hourly_base AS h
    LEFT JOIN top_error AS e
        ON h.txn_hour = e.txn_hour
       AND h.bank_code = e.bank_code
       AND h.payment_rail = e.payment_rail
),
scored AS (
    SELECT
        *,
        ROUND(100.0 * rolling_3h_failed / NULLIF(rolling_3h_txns, 0), 2) AS rolling_3h_failure_rate_pct,
        ROUND(
            (100.0 * rolling_3h_failed / NULLIF(rolling_3h_txns, 0)) - baseline_failure_rate_pct,
            2
        ) AS failure_rate_delta_pp,
        ROUND(
            CASE
                WHEN rolling_3h_txns > 0 AND baseline_failure_rate_pct > 0 AND baseline_failure_rate_pct < 100 THEN
                    (
                        (100.0 * rolling_3h_failed / rolling_3h_txns) - baseline_failure_rate_pct
                    ) / SQRT(
                        baseline_failure_rate_pct * (100.0 - baseline_failure_rate_pct) / rolling_3h_txns
                    )
                ELSE 0.0
            END,
            2
        ) AS rolling_3h_z_score
    FROM windowed
)
SELECT
    txn_hour,
    txn_date,
    bank_code,
    payment_rail,
    total_txns,
    success_txns,
    failed_txns,
    success_rate_pct,
    failure_rate_pct,
    gross_volume_inr,
    settled_volume_inr,
    gw_timeout_count,
    top_error_code,
    rolling_3h_txns,
    rolling_3h_failed,
    rolling_3h_failure_rate_pct,
    baseline_failure_rate_pct,
    failure_rate_delta_pp,
    rolling_3h_z_score,
    -- Use a >= 4.5 sigma threshold to control false positives across ~8,600
    -- hourly bank-rail buckets (multiple-testing hygiene).
    CASE
        WHEN rolling_3h_txns >= 30
         AND failure_rate_delta_pp >= 10.0
         AND rolling_3h_z_score >= 4.5
         AND rolling_3h_failure_rate_pct >= 14.0
            THEN TRUE
        ELSE FALSE
    END AS is_anomaly,
    CASE
        WHEN rolling_3h_txns >= 30
         AND rolling_3h_failure_rate_pct >= 20.0
         AND failure_rate_delta_pp >= 12.0
         AND rolling_3h_z_score >= 5.0
            THEN 'HIGH'
        WHEN rolling_3h_txns >= 30
         AND failure_rate_delta_pp >= 10.0
         AND rolling_3h_z_score >= 4.5
         AND rolling_3h_failure_rate_pct >= 14.0
            THEN 'MEDIUM'
        ELSE 'NORMAL'
    END AS anomaly_severity
FROM scored
ORDER BY txn_hour ASC, bank_code ASC, payment_rail ASC;

-- Convenience table containing only flagged anomaly hours.
CREATE OR REPLACE TABLE mart_anomaly_alerts AS
SELECT *
FROM mart_kpi_hourly_sr
WHERE is_anomaly = TRUE
ORDER BY txn_hour ASC, bank_code ASC, payment_rail ASC;

-- (a) Daily success rate mart by bank and payment rail.
CREATE OR REPLACE TABLE mart_kpi_daily_sr AS
SELECT
    txn_date,
    bank_code,
    payment_rail,
    COUNT(*) AS total_txns,
    COUNT(*) FILTER (WHERE status = 'SUCCESS') AS success_txns,
    COUNT(*) FILTER (WHERE status = 'FAILED') AS failed_txns,
    ROUND(100.0 * COUNT(*) FILTER (WHERE status = 'SUCCESS') / NULLIF(COUNT(*), 0), 2) AS success_rate_pct,
    ROUND(100.0 * COUNT(*) FILTER (WHERE status = 'FAILED') / NULLIF(COUNT(*), 0), 2) AS failure_rate_pct,
    CAST(SUM(amount_inr) AS DECIMAL(16, 2)) AS gross_volume_inr,
    CAST(COALESCE(SUM(amount_inr) FILTER (WHERE status = 'SUCCESS'), 0) AS DECIMAL(16, 2)) AS success_volume_inr,
    CAST(COALESCE(SUM(amount_inr) FILTER (WHERE status = 'FAILED'), 0) AS DECIMAL(16, 2)) AS failed_volume_inr
FROM stg_transactions
GROUP BY txn_date, bank_code, payment_rail
ORDER BY txn_date ASC, bank_code ASC, payment_rail ASC;

-- (a) Daily error-code root-cause breakdown.
CREATE OR REPLACE TABLE mart_kpi_error_breakdown AS
WITH errs AS (
    SELECT
        txn_date,
        bank_code,
        payment_rail,
        COALESCE(error_code, 'UNKNOWN') AS error_code,
        COUNT(*) AS failed_txns,
        CAST(SUM(amount_inr) AS DECIMAL(16, 2)) AS failed_volume_inr
    FROM stg_transactions
    WHERE status = 'FAILED'
    GROUP BY txn_date, bank_code, payment_rail, COALESCE(error_code, 'UNKNOWN')
)
SELECT
    txn_date,
    bank_code,
    payment_rail,
    error_code,
    failed_txns,
    failed_volume_inr,
    ROUND(
        100.0 * failed_txns / NULLIF(SUM(failed_txns) OVER (PARTITION BY txn_date, bank_code, payment_rail), 0),
        2
    ) AS pct_of_bank_rail_failures
FROM errs
ORDER BY txn_date ASC, failed_txns DESC, bank_code ASC, payment_rail ASC;

-- (c) Daily financial operations control summary with INR exposure.
CREATE OR REPLACE TABLE mart_daily_control_summary AS
WITH daily_ledger AS (
    SELECT
        txn_date AS control_date,
        COUNT(*) AS total_ledger_txns,
        COUNT(*) FILTER (WHERE status = 'SUCCESS') AS total_success_txns,
        COUNT(*) FILTER (WHERE status = 'FAILED') AS total_failed_txns,
        CAST(SUM(amount_inr) AS DECIMAL(16, 2)) AS gross_ledger_volume_inr
    FROM stg_transactions
    GROUP BY txn_date
),
daily_recon AS (
    SELECT
        txn_date AS control_date,
        CAST(COALESCE(SUM(settled_amount_inr), 0) AS DECIMAL(16, 2)) AS settled_volume_inr,
        COUNT(*) FILTER (WHERE recon_status = 'MATCHED') AS matched_count,
        COUNT(*) FILTER (WHERE recon_status = 'MISSING_SETTLEMENT') AS missing_settlement_count,
        COUNT(*) FILTER (WHERE recon_status = 'AMOUNT_MISMATCH') AS amount_mismatch_count,
        COUNT(*) FILTER (WHERE recon_status = 'ORPHAN_SETTLEMENT') AS orphan_settlement_count,
        CAST(COALESCE(SUM(exposure_inr) FILTER (WHERE recon_status = 'MISSING_SETTLEMENT'), 0) AS DECIMAL(16, 2)) AS missing_exposure_inr,
        CAST(COALESCE(SUM(exposure_inr) FILTER (WHERE recon_status = 'AMOUNT_MISMATCH'), 0) AS DECIMAL(16, 2)) AS mismatch_exposure_inr,
        CAST(COALESCE(SUM(exposure_inr) FILTER (WHERE recon_status = 'ORPHAN_SETTLEMENT'), 0) AS DECIMAL(16, 2)) AS orphan_exposure_inr,
        CAST(COALESCE(SUM(exposure_inr), 0) AS DECIMAL(16, 2)) AS total_exposure_inr,
        CAST(COALESCE(SUM(amount_diff_inr), 0) AS DECIMAL(16, 2)) AS net_variance_inr
    FROM fct_reconciliation
    GROUP BY txn_date
)
SELECT
    COALESCE(l.control_date, r.control_date) AS control_date,
    COALESCE(l.total_ledger_txns, 0) AS total_ledger_txns,
    COALESCE(l.total_success_txns, 0) AS total_success_txns,
    COALESCE(l.total_failed_txns, 0) AS total_failed_txns,
    CAST(COALESCE(l.gross_ledger_volume_inr, 0) AS DECIMAL(16, 2)) AS gross_ledger_volume_inr,
    CAST(COALESCE(r.settled_volume_inr, 0) AS DECIMAL(16, 2)) AS settled_volume_inr,
    COALESCE(r.matched_count, 0) AS matched_count,
    COALESCE(r.missing_settlement_count, 0) AS missing_settlement_count,
    COALESCE(r.amount_mismatch_count, 0) AS amount_mismatch_count,
    COALESCE(r.orphan_settlement_count, 0) AS orphan_settlement_count,
    CAST(COALESCE(r.missing_exposure_inr, 0) AS DECIMAL(16, 2)) AS missing_exposure_inr,
    CAST(COALESCE(r.mismatch_exposure_inr, 0) AS DECIMAL(16, 2)) AS mismatch_exposure_inr,
    CAST(COALESCE(r.orphan_exposure_inr, 0) AS DECIMAL(16, 2)) AS orphan_exposure_inr,
    CAST(COALESCE(r.total_exposure_inr, 0) AS DECIMAL(16, 2)) AS total_exposure_inr,
    CAST(COALESCE(r.net_variance_inr, 0) AS DECIMAL(16, 2)) AS net_variance_inr,
    ROUND(
        100.0 * COALESCE(r.matched_count, 0)
        / NULLIF(
            COALESCE(r.matched_count, 0)
            + COALESCE(r.missing_settlement_count, 0)
            + COALESCE(r.amount_mismatch_count, 0)
            + COALESCE(r.orphan_settlement_count, 0),
            0
        ),
        2
    ) AS recon_match_rate_pct
FROM daily_ledger AS l
FULL OUTER JOIN daily_recon AS r
    ON l.control_date = r.control_date
ORDER BY control_date ASC;
