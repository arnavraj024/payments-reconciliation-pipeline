"""Automated pytest suite verifying deduplication, reconciliation, anomaly
detection, exported BI schemas, and end-to-end pipeline idempotency.
"""

from __future__ import annotations

import hashlib
from pathlib import Path
import sys
from typing import Any, Dict

import duckdb
import pandas as pd
import pytest

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from src.generate_data import ANOMALY_CONFIG
from src.run_pipeline import run_pipeline


def _sha256(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


@pytest.fixture(scope="module")
def pipeline_workspace(tmp_path_factory: pytest.TempPathFactory) -> Dict[str, Any]:
    """Run the full pipeline once inside an isolated temporary workspace."""
    tmp_dir = tmp_path_factory.mktemp("recon_pipeline")
    result = run_pipeline(base_dir=tmp_dir, regenerate=True)
    return {"base_dir": tmp_dir, "result": result}


def test_zero_duplicate_txn_ids(pipeline_workspace: Dict[str, Any]) -> None:
    """Staging tables must have zero duplicate txn_ids after removing ~1.5% dupes."""
    db_path: Path = pipeline_workspace["result"]["db_path"]
    with duckdb.connect(str(db_path), read_only=True) as conn:
        raw_count = conn.execute("SELECT COUNT(*) FROM raw_transactions").fetchone()[0]
        stg_count = conn.execute("SELECT COUNT(*) FROM stg_transactions").fetchone()[0]
        dupes_removed = conn.execute("SELECT COUNT(*) FROM stg_transactions_dupes").fetchone()[0]
        stg_dup_ids = conn.execute(
            "SELECT COUNT(*) FROM (SELECT txn_id FROM stg_transactions GROUP BY txn_id HAVING COUNT(*) > 1)"
        ).fetchone()[0]
        stl_dup_ids = conn.execute(
            "SELECT COUNT(*) FROM (SELECT txn_id FROM stg_settlements GROUP BY txn_id HAVING COUNT(*) > 1)"
        ).fetchone()[0]

    assert stg_dup_ids == 0, "stg_transactions contains duplicate txn_ids"
    assert stl_dup_ids == 0, "stg_settlements contains duplicate txn_ids"
    assert raw_count - stg_count == dupes_removed
    dup_rate = dupes_removed / stg_count
    assert 0.012 <= dup_rate <= 0.018, f"Expected ~1.5% duplicate webhooks, got {dup_rate:.4%}"


def test_reconciliation_categories_and_math(pipeline_workspace: Dict[str, Any]) -> None:
    """All 4 reconciliation statuses must be detected accurately with exact INR math."""
    db_path: Path = pipeline_workspace["result"]["db_path"]
    with duckdb.connect(str(db_path), read_only=True) as conn:
        counts = dict(
            conn.execute(
                "SELECT recon_status, COUNT(*) FROM fct_reconciliation GROUP BY recon_status"
            ).fetchall()
        )
        orphan_reasons = dict(
            conn.execute(
                """
                SELECT orphan_reason, COUNT(*)
                FROM fct_reconciliation
                WHERE recon_status = 'ORPHAN_SETTLEMENT'
                GROUP BY orphan_reason
                """
            ).fetchall()
        )
        total_txns = conn.execute("SELECT COUNT(*) FROM stg_transactions").fetchone()[0]
        success_txns = conn.execute(
            "SELECT COUNT(*) FROM stg_transactions WHERE status = 'SUCCESS'"
        ).fetchone()[0]
        settlements = conn.execute("SELECT COUNT(*) FROM stg_settlements").fetchone()[0]
        math_errors = conn.execute(
            """
            SELECT COUNT(*)
            FROM fct_reconciliation
            WHERE amount_diff_inr <> CAST(COALESCE(ledger_amount_inr, 0) - COALESCE(settled_amount_inr, 0) AS DECIMAL(14, 2))
               OR exposure_inr <> ABS(amount_diff_inr)
               OR (recon_status = 'MATCHED' AND exposure_inr <> 0)
               OR (recon_status <> 'MATCHED' AND exposure_inr <= 0)
            """
        ).fetchone()[0]

    assert set(counts.keys()) == {
        "MATCHED",
        "MISSING_SETTLEMENT",
        "AMOUNT_MISMATCH",
        "ORPHAN_SETTLEMENT",
    }
    assert math_errors == 0, "Found inconsistent amount_diff_inr or exposure_inr math"

    # Exact accounting completeness identities.
    assert counts["MATCHED"] + counts["MISSING_SETTLEMENT"] + counts["AMOUNT_MISMATCH"] == success_txns
    assert counts["MATCHED"] + counts["AMOUNT_MISMATCH"] + counts["ORPHAN_SETTLEMENT"] == settlements

    # Verify injected anomaly rates match expectations.
    assert 0.017 <= counts["MISSING_SETTLEMENT"] / success_txns <= 0.023
    assert 0.008 <= counts["AMOUNT_MISMATCH"] / success_txns <= 0.012
    assert 0.004 <= counts["ORPHAN_SETTLEMENT"] / total_txns <= 0.006

    # Both orphan sub-types must be present.
    assert orphan_reasons.get("NON_EXISTENT_TXN", 0) > 0
    assert orphan_reasons.get("SETTLED_FAILED_TXN", 0) > 0


def test_outage_window_detected(pipeline_workspace: Dict[str, Any]) -> None:
    """Injected 3-hour HDFC_BANK UPI outage must show ~25pp drop and fire anomaly alerts."""
    db_path: Path = pipeline_workspace["result"]["db_path"]
    with duckdb.connect(str(db_path), read_only=True) as conn:
        outage_stats = conn.execute(
            f"""
            SELECT
                SUM(total_txns) AS txns,
                SUM(success_txns) AS ok_txns,
                SUM(failed_txns) AS fail_txns,
                SUM(gw_timeout_count) AS gw_timeouts
            FROM mart_kpi_hourly_sr
            WHERE bank_code = '{ANOMALY_CONFIG.outage_bank}'
              AND payment_rail = '{ANOMALY_CONFIG.outage_rail}'
              AND txn_hour >= TIMESTAMP '{ANOMALY_CONFIG.outage_start}'
              AND txn_hour <= TIMESTAMP '{ANOMALY_CONFIG.outage_end}'
            """
        ).fetchone()
        baseline_stats = conn.execute(
            f"""
            SELECT
                SUM(total_txns) AS txns,
                SUM(success_txns) AS ok_txns
            FROM mart_kpi_hourly_sr
            WHERE bank_code = '{ANOMALY_CONFIG.outage_bank}'
              AND payment_rail = '{ANOMALY_CONFIG.outage_rail}'
              AND NOT (
                  txn_hour >= TIMESTAMP '{ANOMALY_CONFIG.outage_start}'
                  AND txn_hour <= TIMESTAMP '{ANOMALY_CONFIG.outage_end}'
              )
            """
        ).fetchone()
        alerts = conn.execute(
            """
            SELECT txn_hour, bank_code, payment_rail, rolling_3h_failure_rate_pct, anomaly_severity
            FROM mart_anomaly_alerts
            ORDER BY txn_hour
            """
        ).fetchall()

    outage_txns, outage_ok, outage_fail, gw_timeouts = outage_stats
    base_txns, base_ok = baseline_stats
    outage_sr = 100.0 * outage_ok / outage_txns
    baseline_sr = 100.0 * base_ok / base_txns
    sr_drop_pp = baseline_sr - outage_sr

    assert outage_txns >= 60, f"Expected statistically stable outage sample, got {outage_txns}"
    assert 15.0 <= sr_drop_pp <= 35.0, f"Expected ~25pp SR drop during outage, got {sr_drop_pp:.2f}pp"
    assert gw_timeouts / outage_fail >= 0.50, "Expected GW_TIMEOUT to dominate outage failures"

    # Anomaly alerts must flag the HDFC_BANK UPI outage window with HIGH severity.
    hdfc_upi_alerts = [
        row for row in alerts if row[1] == ANOMALY_CONFIG.outage_bank and row[2] == ANOMALY_CONFIG.outage_rail
    ]
    assert len(hdfc_upi_alerts) >= 2, f"Expected multiple flagged outage hours, got {hdfc_upi_alerts}"
    assert any(row[4] == "HIGH" for row in hdfc_upi_alerts), "Expected at least one HIGH severity alert"

    outage_day_alerts = [
        row for row in hdfc_upi_alerts if row[0].strftime("%Y-%m-%d") == ANOMALY_CONFIG.outage_start[:10]
    ]
    assert len(outage_day_alerts) == len(hdfc_upi_alerts), (
        f"Unexpected HDFC_BANK UPI alerts outside outage date: {hdfc_upi_alerts}"
    )


def test_exported_csvs_schema_and_nonempty(pipeline_workspace: Dict[str, Any]) -> None:
    """BI-ready CSV exports must exist, be non-empty, and contain required columns."""
    exports_dir: Path = pipeline_workspace["base_dir"] / "data" / "exports"

    expected_schemas = {
        "kpi_hourly_sr.csv": {
            "txn_hour",
            "bank_code",
            "payment_rail",
            "success_rate_pct",
            "rolling_3h_failure_rate_pct",
            "is_anomaly",
            "anomaly_severity",
        },
        "reconciliation_exceptions.csv": {
            "txn_id",
            "recon_status",
            "orphan_reason",
            "ledger_amount_inr",
            "settled_amount_inr",
            "amount_diff_inr",
            "exposure_inr",
        },
        "daily_control_summary.csv": {
            "control_date",
            "total_ledger_txns",
            "matched_count",
            "missing_settlement_count",
            "amount_mismatch_count",
            "orphan_settlement_count",
            "total_exposure_inr",
            "net_variance_inr",
            "recon_match_rate_pct",
        },
    }

    for filename, required_cols in expected_schemas.items():
        path = exports_dir / filename
        assert path.exists(), f"Missing exported CSV: {filename}"
        df = pd.read_csv(path)
        assert not df.empty, f"Exported CSV is empty: {filename}"
        missing = required_cols - set(df.columns)
        assert not missing, f"{filename} missing columns: {missing}"


def test_pipeline_idempotency(tmp_path: Path) -> None:
    """Running run_pipeline() twice consecutively yields identical row counts and export bytes."""
    first = run_pipeline(base_dir=tmp_path)
    first_hashes = {path.name: _sha256(path) for path in first["exports"]}

    second = run_pipeline(base_dir=tmp_path)
    second_hashes = {path.name: _sha256(path) for path in second["exports"]}

    assert first["row_counts"] == second["row_counts"], (
        f"Row counts drifted between runs: {first['row_counts']} vs {second['row_counts']}"
    )
    assert first["dq"]["recon_counts"] == second["dq"]["recon_counts"]
    assert first_hashes == second_hashes, (
        f"Export CSV hashes drifted between runs: {first_hashes} vs {second_hashes}"
    )
