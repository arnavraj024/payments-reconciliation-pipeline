"""End-to-end idempotent Payments & Financial Operations Reconciliation orchestrator.

Workflow:
1. Generates synthetic raw CSVs into ``data/raw/`` if missing (or when
   ``--regenerate`` is passed).
2. Loads raw CSVs into ``data/warehouse.duckdb`` using ``CREATE OR REPLACE TABLE``
   and ``all_varchar=true`` so downstream SQL owns all type casting.
3. Executes SQL transformation scripts in strict order:
   - ``sql/01_staging_dedup.sql``
   - ``sql/02_reconciliation.sql``
   - ``sql/03_kpi_marts.sql``
4. Runs automated data quality checks and logs row counts + financial KPIs.
5. Exports BI-ready CSV marts to ``data/exports/``.
"""

from __future__ import annotations

import argparse
import logging
from pathlib import Path
import sys
from typing import Any, Dict, List, Tuple

import duckdb

if __package__ in (None, ""):
    sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src.generate_data import (
    DEFAULT_DAYS,
    DEFAULT_NUM_TXNS,
    DEFAULT_SEED,
    generate_transactions_and_settlements,
)

LOGGER = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_SQL_DIR = PROJECT_ROOT / "sql"

SQL_SCRIPTS: Tuple[str, ...] = (
    "01_staging_dedup.sql",
    "02_reconciliation.sql",
    "03_kpi_marts.sql",
)

TRACKED_TABLES: Tuple[str, ...] = (
    "raw_transactions",
    "raw_settlements",
    "stg_transactions",
    "stg_transactions_dupes",
    "stg_settlements",
    "stg_settlements_dupes",
    "fct_reconciliation",
    "mart_reconciliation_exceptions",
    "mart_kpi_hourly_sr",
    "mart_kpi_daily_sr",
    "mart_kpi_error_breakdown",
    "mart_anomaly_alerts",
    "mart_daily_control_summary",
)

EXPORT_QUERIES: Tuple[Tuple[str, str], ...] = (
    (
        "kpi_hourly_sr.csv",
        """
        SELECT *
        FROM mart_kpi_hourly_sr
        ORDER BY txn_hour ASC, bank_code ASC, payment_rail ASC
        """,
    ),
    (
        "reconciliation_exceptions.csv",
        """
        SELECT *
        FROM mart_reconciliation_exceptions
        ORDER BY exposure_inr DESC, txn_date ASC, txn_id ASC
        """,
    ),
    (
        "daily_control_summary.csv",
        """
        SELECT *
        FROM mart_daily_control_summary
        ORDER BY control_date ASC
        """,
    ),
)

VALID_RECON_STATUSES = frozenset(
    {"MATCHED", "MISSING_SETTLEMENT", "AMOUNT_MISMATCH", "ORPHAN_SETTLEMENT"}
)


def format_inr(amount: float) -> str:
    """Format a monetary amount using the Indian numbering system (e.g., ₹12,34,567.89)."""
    sign = "-" if amount < 0 else ""
    abs_val = abs(float(amount))
    int_part, dec_part = f"{abs_val:.2f}".split(".")
    if len(int_part) > 3:
        last_three = int_part[-3:]
        leading = int_part[:-3]
        groups: List[str] = []
        while len(leading) > 2:
            groups.insert(0, leading[-2:])
            leading = leading[:-2]
        if leading:
            groups.insert(0, leading)
        int_formatted = ",".join(groups) + "," + last_three
    else:
        int_formatted = int_part
    return f"{sign}₹{int_formatted}.{dec_part}"


def _sql_quote_path(path: Path) -> str:
    """Escape a filesystem path for safe embedding inside a DuckDB SQL string."""
    return path.resolve().as_posix().replace("'", "''")


def load_raw_tables(conn: duckdb.DuckDBPyConnection, raw_dir: Path) -> None:
    """Load raw CSV feeds idempotently as all-VARCHAR tables for strict SQL casting."""
    txns_path = raw_dir / "transactions.csv"
    stls_path = raw_dir / "settlements.csv"
    if not txns_path.exists() or not stls_path.exists():
        raise FileNotFoundError(f"Expected raw CSVs in {raw_dir} (transactions.csv, settlements.csv).")

    LOGGER.info("Loading raw CSV feeds into DuckDB from %s", raw_dir)
    conn.execute(
        f"""
        CREATE OR REPLACE TABLE raw_transactions AS
        SELECT *
        FROM read_csv_auto('{_sql_quote_path(txns_path)}', header=true, all_varchar=true)
        """
    )
    conn.execute(
        f"""
        CREATE OR REPLACE TABLE raw_settlements AS
        SELECT *
        FROM read_csv_auto('{_sql_quote_path(stls_path)}', header=true, all_varchar=true)
        """
    )


def execute_sql_script(conn: duckdb.DuckDBPyConnection, sql_path: Path) -> None:
    """Execute a multi-statement SQL script against DuckDB."""
    if not sql_path.exists():
        raise FileNotFoundError(f"SQL script not found: {sql_path}")
    LOGGER.info("Executing SQL script: %s", sql_path.name)
    sql_text = sql_path.read_text(encoding="utf-8")
    conn.execute(sql_text)


def collect_row_counts(conn: duckdb.DuckDBPyConnection) -> Dict[str, int]:
    """Return row counts for every tracked warehouse table."""
    counts: Dict[str, int] = {}
    for table_name in TRACKED_TABLES:
        row = conn.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()
        counts[table_name] = int(row[0]) if row is not None else 0
    return counts


def run_data_quality_checks(conn: duckdb.DuckDBPyConnection) -> Dict[str, Any]:
    """Validate staging uniqueness, monetary validity, and reconciliation completeness."""
    checks: Dict[str, Any] = {}

    txn_dupes = conn.execute(
        "SELECT COUNT(*) FROM (SELECT txn_id FROM stg_transactions GROUP BY txn_id HAVING COUNT(*) > 1)"
    ).fetchone()[0]
    if txn_dupes != 0:
        raise AssertionError(f"DQ FAIL: found {txn_dupes} duplicate txn_id(s) in stg_transactions.")
    checks["stg_transactions_duplicate_ids"] = int(txn_dupes)

    stl_dupes = conn.execute(
        "SELECT COUNT(*) FROM (SELECT txn_id FROM stg_settlements GROUP BY txn_id HAVING COUNT(*) > 1)"
    ).fetchone()[0]
    if stl_dupes != 0:
        raise AssertionError(f"DQ FAIL: found {stl_dupes} duplicate txn_id(s) in stg_settlements.")
    checks["stg_settlements_duplicate_ids"] = int(stl_dupes)

    null_pks = conn.execute(
        """
        SELECT
            (SELECT COUNT(*) FROM stg_transactions WHERE txn_id IS NULL OR amount_inr IS NULL)
            + (SELECT COUNT(*) FROM stg_settlements WHERE settlement_id IS NULL OR txn_id IS NULL OR settled_amount_inr IS NULL)
        """
    ).fetchone()[0]
    if null_pks != 0:
        raise AssertionError(f"DQ FAIL: found {null_pks} NULL primary key or amount row(s) in staging.")
    checks["null_pk_or_amount_rows"] = int(null_pks)

    non_positive_amounts = conn.execute(
        """
        SELECT
            (SELECT COUNT(*) FROM stg_transactions WHERE amount_inr <= 0)
            + (SELECT COUNT(*) FROM stg_settlements WHERE settled_amount_inr <= 0)
        """
    ).fetchone()[0]
    if non_positive_amounts != 0:
        raise AssertionError(f"DQ FAIL: found {non_positive_amounts} non-positive INR amount(s).")
    checks["non_positive_amount_rows"] = int(non_positive_amounts)

    status_rows = conn.execute(
        """
        SELECT recon_status, COUNT(*), COALESCE(SUM(exposure_inr), 0)
        FROM fct_reconciliation
        GROUP BY recon_status
        """
    ).fetchall()
    recon_counts: Dict[str, int] = {status: 0 for status in VALID_RECON_STATUSES}
    recon_exposure: Dict[str, float] = {status: 0.0 for status in VALID_RECON_STATUSES}
    for status, cnt, exp in status_rows:
        if status not in VALID_RECON_STATUSES:
            raise AssertionError(f"DQ FAIL: unexpected recon_status '{status}'.")
        recon_counts[status] = int(cnt)
        recon_exposure[status] = float(exp)

    success_txn_count = int(
        conn.execute("SELECT COUNT(*) FROM stg_transactions WHERE status = 'SUCCESS'").fetchone()[0]
    )
    settlement_count = int(conn.execute("SELECT COUNT(*) FROM stg_settlements").fetchone()[0])

    ledger_side_total = (
        recon_counts["MATCHED"]
        + recon_counts["MISSING_SETTLEMENT"]
        + recon_counts["AMOUNT_MISMATCH"]
    )
    if ledger_side_total != success_txn_count:
        raise AssertionError(
            f"DQ FAIL: ledger recon completeness mismatch "
            f"({ledger_side_total} != {success_txn_count} SUCCESS txns)."
        )

    settlement_side_total = (
        recon_counts["MATCHED"]
        + recon_counts["AMOUNT_MISMATCH"]
        + recon_counts["ORPHAN_SETTLEMENT"]
    )
    if settlement_side_total != settlement_count:
        raise AssertionError(
            f"DQ FAIL: settlement recon completeness mismatch "
            f"({settlement_side_total} != {settlement_count} settlements)."
        )

    bad_exposure = int(
        conn.execute(
            """
            SELECT COUNT(*)
            FROM fct_reconciliation
            WHERE (recon_status = 'MATCHED' AND exposure_inr <> 0)
               OR (recon_status <> 'MATCHED' AND exposure_inr <= 0)
            """
        ).fetchone()[0]
    )
    if bad_exposure != 0:
        raise AssertionError(f"DQ FAIL: found {bad_exposure} row(s) with inconsistent exposure_inr.")

    checks["recon_counts"] = recon_counts
    checks["recon_exposure_inr"] = recon_exposure
    checks["total_exposure_inr"] = round(sum(recon_exposure.values()), 2)
    checks["anomaly_alert_hours"] = int(
        conn.execute("SELECT COUNT(*) FROM mart_anomaly_alerts").fetchone()[0]
    )

    LOGGER.info("All data quality checks passed.")
    return checks


def export_marts(conn: duckdb.DuckDBPyConnection, exports_dir: Path) -> List[Path]:
    """Export BI-ready CSV marts deterministically to ``data/exports/``."""
    exports_dir.mkdir(parents=True, exist_ok=True)
    exported_paths: List[Path] = []
    for filename, query in EXPORT_QUERIES:
        target_path = exports_dir / filename
        conn.execute(
            f"""
            COPY ({query})
            TO '{_sql_quote_path(target_path)}'
            (HEADER, DELIMITER ',')
            """
        )
        exported_paths.append(target_path)
        LOGGER.info("Exported BI CSV: %s", target_path)
    return exported_paths


def run_pipeline(
    base_dir: Path = PROJECT_ROOT,
    sql_dir: Path = DEFAULT_SQL_DIR,
    regenerate: bool = False,
    seed: int = DEFAULT_SEED,
    num_txns: int = DEFAULT_NUM_TXNS,
    days: int = DEFAULT_DAYS,
) -> Dict[str, Any]:
    """Execute the full idempotent reconciliation pipeline.

    Args:
        base_dir: Project root containing (or creating) ``data/``.
        sql_dir: Directory containing the ordered SQL scripts.
        regenerate: Force regeneration of raw CSV files even if present.
        seed: Random seed passed to synthetic data generation.
        num_txns: Logical transaction count when generating raw data.
        days: Calendar window length in days when generating raw data.

    Returns:
        Summary dictionary with table row counts, DQ results, and exported paths.
    """
    data_dir = base_dir / "data"
    raw_dir = data_dir / "raw"
    exports_dir = data_dir / "exports"
    db_path = data_dir / "warehouse.duckdb"

    raw_dir.mkdir(parents=True, exist_ok=True)
    exports_dir.mkdir(parents=True, exist_ok=True)

    txns_csv = raw_dir / "transactions.csv"
    stls_csv = raw_dir / "settlements.csv"
    if regenerate or not txns_csv.exists() or not stls_csv.exists():
        LOGGER.info("Generating raw synthetic CSVs (regenerate=%s).", regenerate)
        generate_transactions_and_settlements(
            output_dir=raw_dir,
            seed=seed,
            num_txns=num_txns,
            days=days,
        )
    else:
        LOGGER.info("Raw CSVs already exist in %s; skipping generation.", raw_dir)

    with duckdb.connect(str(db_path)) as conn:
        load_raw_tables(conn, raw_dir)
        for script_name in SQL_SCRIPTS:
            execute_sql_script(conn, sql_dir / script_name)

        row_counts = collect_row_counts(conn)
        dq_summary = run_data_quality_checks(conn)
        exported_paths = export_marts(conn, exports_dir)

    LOGGER.info("Warehouse table row counts:")
    for table_name, count in row_counts.items():
        LOGGER.info("  %-32s %8d", table_name, count)

    LOGGER.info(
        "Dedup summary: %d duplicate webhook row(s) removed from raw_transactions (%d -> %d).",
        row_counts["stg_transactions_dupes"],
        row_counts["raw_transactions"],
        row_counts["stg_transactions"],
    )
    LOGGER.info("Reconciliation breakdown:")
    for status in ("MATCHED", "MISSING_SETTLEMENT", "AMOUNT_MISMATCH", "ORPHAN_SETTLEMENT"):
        cnt = dq_summary["recon_counts"][status]
        exp = dq_summary["recon_exposure_inr"][status]
        LOGGER.info("  %-20s %8d | exposure=%s", status, cnt, format_inr(exp))
    LOGGER.info("Total gross unreconciled exposure: %s", format_inr(dq_summary["total_exposure_inr"]))
    LOGGER.info("Flagged rolling 3h anomaly hours : %d", dq_summary["anomaly_alert_hours"])

    return {
        "db_path": db_path,
        "row_counts": row_counts,
        "dq": dq_summary,
        "exports": exported_paths,
    }


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run the idempotent Payments & Financial Operations Reconciliation Pipeline."
    )
    parser.add_argument(
        "--regenerate",
        action="store_true",
        help="Force regeneration of data/raw/*.csv before loading into DuckDB.",
    )
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED, help="Seed for synthetic data generation.")
    parser.add_argument("--txns", type=int, default=DEFAULT_NUM_TXNS, help="Number of logical transactions.")
    parser.add_argument("--days", type=int, default=DEFAULT_DAYS, help="Window length in days.")
    return parser.parse_args()


def main() -> None:
    """CLI entry point."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )
    args = _parse_args()
    run_pipeline(
        base_dir=PROJECT_ROOT,
        sql_dir=DEFAULT_SQL_DIR,
        regenerate=args.regenerate,
        seed=args.seed,
        num_txns=args.txns,
        days=args.days,
    )


if __name__ == "__main__":
    main()
