# Payments & Financial Operations Reconciliation Pipeline

A 100% local, production-style reconciliation and payment-observability pipeline built with **Python**, **DuckDB**, **pure SQL transformations**, **Streamlit**, and **pytest**.

It simulates 30 days of Indian **UPI / IMPS / CARD** payment ledger events and bank settlement clearing files (~50,000 logical payments), deduplicates out-of-order webhooks, runs a `FULL OUTER JOIN` financial reconciliation with exact `DECIMAL(14, 2)` INR arithmetic, detects rolling 3-hour bank outage spikes via SQL window functions, exports BI-ready CSV marts, and serves an interactive 1-page operations dashboard.

---

## Dashboard Preview

![Payments Reconciliation Dashboard](assets/dashboard_preview.png)

---

## Architecture

```mermaid
flowchart LR
    Gen["src/generate_data.py<br/>(seed=42, 5 anomalies)"] --> RawTxn["data/raw/transactions.csv"]
    Gen --> RawStl["data/raw/settlements.csv"]
    RawTxn --> Orch["src/run_pipeline.py<br/>(idempotent orchestrator + DQ)"]
    RawStl --> Orch
    Orch --> S1["sql/01_staging_dedup.sql<br/>ROW_NUMBER() dedup"]
    S1 --> S2["sql/02_reconciliation.sql<br/>FULL OUTER JOIN recon"]
    S2 --> S3["sql/03_kpi_marts.sql<br/>SR marts + 3h anomaly flag"]
    S3 --> DB[("data/warehouse.duckdb")]
    DB --> Exp["data/exports/*.csv<br/>(Tableau / Power BI)"]
    DB --> UI["app/dashboard.py<br/>(Streamlit 1-page UI)"]
    DB --> Tests["tests/test_pipeline.py<br/>(pytest)"]
```

---

## Repository Layout

```text
.
├── requirements.txt               # duckdb, pandas, numpy, pytest, streamlit
├── README.md
├── src/
│   ├── __init__.py
│   ├── generate_data.py           # Reproducible 30-day ledger & settlement generator
│   └── run_pipeline.py            # End-to-end idempotent DuckDB orchestrator & DQ runner
├── sql/
│   ├── 01_staging_dedup.sql       # Strict typing (DECIMAL(14,2)) & webhook dedup
│   ├── 02_reconciliation.sql      # FULL OUTER JOIN recon, 4-way status, exposure_inr
│   └── 03_kpi_marts.sql           # Hourly/daily SR, error breakdown, rolling 3h anomaly, control mart
├── app/
│   └── dashboard.py               # Read-only Streamlit dashboard with INR formatting
├── tests/
│   └── test_pipeline.py           # Automated pytest suite
└── data/                          # Generated at runtime (gitignored)
    ├── raw/                       # transactions.csv, settlements.csv
    ├── warehouse.duckdb
    └── exports/                   # kpi_hourly_sr.csv, reconciliation_exceptions.csv, daily_control_summary.csv
```

---

## Deliberately Injected Anomalies (`ANOMALY_CONFIG`)

| # | Anomaly | Rate / Window | Purpose |
|---|---------|---------------|---------|
| 1 | `HDFC_BANK` `UPI` gateway timeout spike | `2026-11-18 14:00–16:59` (~25 pp SR drop, `GW_TIMEOUT`) | Exercises rolling 3-hour SQL window anomaly detection & root-cause drilldown |
| 2 | Duplicate webhook rows | `1.5%` of logical txns (earlier `updated_at`; ~30% stale `FAILED`) | Proves `ROW_NUMBER() OVER (PARTITION BY txn_id ORDER BY updated_at DESC)` is load-bearing |
| 3 | `MISSING_SETTLEMENT` | `2.0%` of canonical `SUCCESS` txns | Detects uncollected funds owed by clearing bank |
| 4 | `AMOUNT_MISMATCH` | `1.0%` of canonical `SUCCESS` txns (±₹1 to ±₹150 delta) | Detects MDR/rounding discrepancies with exact `DECIMAL(14, 2)` precision |
| 5 | `ORPHAN_SETTLEMENT` | `0.5%` of logical txns (split 50/50: non-existent & `FAILED` `txn_id`s) | Detects erroneous/late settlements with `orphan_reason` attribution |

---

## Data Dictionary

### Raw & Staging Tables
- **`raw_transactions` / `raw_settlements`**: Ingested with `all_varchar=true` so SQL owns all type coercion.
- **`stg_transactions`**: Canonical deduplicated ledger (1 row per `txn_id`, latest `updated_at DESC, event_id DESC`). Key columns: `txn_id`, `event_id`, `merchant_id`, `customer_id`, `bank_code`, `payment_rail` (`UPI`/`IMPS`/`CARD`), `amount_inr` (`DECIMAL(14,2)`), `status` (`SUCCESS`/`FAILED`), `error_code` (`NULL` on `SUCCESS`), `created_at`, `updated_at`, `txn_date`, `txn_hour`.
- **`stg_transactions_dupes`**: Retained duplicate webhook rows (`rn > 1`) for auditability.
- **`stg_settlements`**: Cleaned bank clearing feed (1 row per `txn_id`). Key columns: `settlement_id`, `txn_id`, `settlement_batch_id`, `bank_code`, `settled_amount_inr` (`DECIMAL(14,2)`), `settlement_status`, `settled_at`, `utr_number`.

### Reconciliation Fact & BI Exports (`data/exports/`)
**Sign convention**:
- `amount_diff_inr = ledger_amount_inr - settled_amount_inr`
  - Positive (`+`): bank owes funds (`MISSING_SETTLEMENT` or under-settlement)
  - Negative (`-`): over-settlement or `ORPHAN_SETTLEMENT`
- `exposure_inr = ABS(amount_diff_inr)` (gross unreconciled INR exposure)

| Export File | Source Mart | Grain | Key Columns |
|-------------|-------------|-------|-------------|
| `kpi_hourly_sr.csv` | `mart_kpi_hourly_sr` | `(txn_hour, bank_code, payment_rail)` | `total_txns`, `success_rate_pct`, `failure_rate_pct`, `gross_volume_inr`, `gw_timeout_count`, `top_error_code`, `rolling_3h_failure_rate_pct`, `baseline_failure_rate_pct`, `rolling_3h_z_score`, `is_anomaly`, `anomaly_severity` |
| `reconciliation_exceptions.csv` | `mart_reconciliation_exceptions` | 1 row per non-`MATCHED` record | `txn_id`, `settlement_id`, `utr_number`, `bank_code`, `payment_rail`, `recon_status`, `orphan_reason` (`NON_EXISTENT_TXN` / `SETTLED_FAILED_TXN`), `ledger_amount_inr`, `settled_amount_inr`, `amount_diff_inr`, `exposure_inr`, `settlement_lag_hours` |
| `daily_control_summary.csv` | `mart_daily_control_summary` | `control_date` | `total_ledger_txns`, `gross_ledger_volume_inr`, `settled_volume_inr`, `matched_count`, `missing_settlement_count`, `amount_mismatch_count`, `orphan_settlement_count`, `total_exposure_inr`, `net_variance_inr`, `recon_match_rate_pct` |

Additional DuckDB marts available for ad-hoc queries: `fct_reconciliation`, `mart_kpi_daily_sr`, `mart_kpi_error_breakdown`, and `mart_anomaly_alerts`.

---

## Sample DuckDB SQL Insights

Run via `.venv/bin/python -c "import duckdb; print(duckdb.connect('data/warehouse.duckdb', read_only=True).execute('''...''').df())"`:

```sql
-- 1. Outage window root-cause drilldown
SELECT
    txn_hour,
    bank_code,
    payment_rail,
    total_txns,
    success_rate_pct,
    rolling_3h_failure_rate_pct,
    gw_timeout_count,
    anomaly_severity
FROM mart_anomaly_alerts
ORDER BY txn_hour;

-- 2. Top 10 merchants by gross unreconciled INR exposure
SELECT
    merchant_id,
    COUNT(*) AS exception_count,
    SUM(exposure_inr) AS total_exposure_inr,
    SUM(amount_diff_inr) AS net_variance_inr
FROM mart_reconciliation_exceptions
WHERE merchant_id <> 'EXTERNAL'
GROUP BY merchant_id
ORDER BY total_exposure_inr DESC
LIMIT 10;

-- 3. Orphan settlements split by root cause
SELECT
    orphan_reason,
    COUNT(*) AS orphan_count,
    SUM(settled_amount_inr) AS orphan_value_inr
FROM fct_reconciliation
WHERE recon_status = 'ORPHAN_SETTLEMENT'
GROUP BY orphan_reason;

-- 4. Proof that deduplication prevented false FAILED status overwrites
SELECT
    d.error_code AS stale_error_code,
    COUNT(*) AS stale_rows_overridden_by_latest_success
FROM stg_transactions_dupes AS d
INNER JOIN stg_transactions AS s
    ON d.txn_id = s.txn_id
WHERE d.status = 'FAILED'
  AND s.status = 'SUCCESS'
GROUP BY d.error_code;
```

---

## Local Setup & Commands

Requires **Python 3.11+**.

```bash
# 1. Create virtual environment and install dependencies
python3.11 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

# 2. Run the pipeline (generates raw CSVs on first run; idempotent on re-runs)
python src/run_pipeline.py
python src/run_pipeline.py   # second run produces identical counts & export hashes

# Optional: force fresh synthetic generation
python src/run_pipeline.py --regenerate

# 3. Run the automated pytest suite
pytest -v

# 4. Launch the Streamlit dashboard
streamlit run app/dashboard.py
```
