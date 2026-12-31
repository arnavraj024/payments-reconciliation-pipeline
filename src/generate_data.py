"""Synthetic UPI/IMPS/CARD payment ledger and bank settlement generator.

Generates 30 days of reproducible payment transactions and bank settlements
into CSV files under ``data/raw/``, intentionally injecting five realistic
operational anomalies for reconciliation and root-cause analytics testing:

1. A 3-hour UPI gateway timeout spike for ``HDFC_BANK`` (~25 pp SR drop).
2. ~1.5% duplicate webhook events in ``transactions.csv`` (same ``txn_id``,
   different ``updated_at``, including stale transient ``FAILED`` rows).
3. ~2.0% ``SUCCESS`` transactions missing from ``settlements.csv``.
4. ~1.0% amount discrepancies between ledger and bank settlement.
5. ~0.5% orphan settlements referencing non-existent or ``FAILED`` ``txn_id``s.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timedelta
import logging
from pathlib import Path
from typing import Dict, List, Tuple

import numpy as np
import pandas as pd

LOGGER = logging.getLogger(__name__)

DEFAULT_SEED = 42
DEFAULT_NUM_TXNS = 50_000
DEFAULT_DAYS = 30
BASE_START_DATE = datetime(2026, 11, 1, 0, 0, 0)

BANKS: Tuple[str, ...] = ("HDFC_BANK", "ICICI_BANK", "SBI", "AXIS_BANK", "KOTAK_BANK")
BANK_PROBS: Tuple[float, ...] = (0.30, 0.22, 0.20, 0.16, 0.12)

RAILS: Tuple[str, ...] = ("UPI", "IMPS", "CARD")
RAIL_PROBS: Tuple[float, ...] = (0.65, 0.20, 0.15)

BASELINE_FAILURE_BY_RAIL: Dict[str, float] = {
    "UPI": 0.038,
    "IMPS": 0.030,
    "CARD": 0.028,
}

# Realistic Indian payment error codes and relative weights for baseline failures.
ERROR_CODES: Tuple[str, ...] = (
    "U30_DEBIT_FAILED",
    "INSUFFICIENT_FUNDS",
    "ZM_INVALID_PIN",
    "BT_BANK_TIMEOUT",
    "GW_TIMEOUT",
    "ISSUER_DOWN",
)
ERROR_PROBS: Tuple[float, ...] = (0.28, 0.26, 0.18, 0.12, 0.10, 0.06)

# Hour-of-day weights (IST) giving heavier afternoon volume so the 3-hour
# outage window has statistically reliable sample counts per hour.
HOURLY_TRAFFIC_WEIGHTS = np.array(
    [
        0.25, 0.15, 0.12, 0.12, 0.18, 0.35,  # 00–05
        0.65, 1.00, 1.30, 1.50, 1.60, 1.70,  # 06–11
        1.80, 1.75, 2.80, 2.80, 2.80, 1.85,  # 12–17 (peak afternoon)
        2.00, 2.10, 1.80, 1.20, 0.80, 0.45,  # 18–23
    ],
    dtype=np.float64,
)

NUM_MERCHANTS = 25
NUM_CUSTOMERS = 10_000


@dataclass(frozen=True)
class AnomalyConfig:
    """Single source of truth for all deliberately injected anomalies."""

    outage_bank: str = "HDFC_BANK"
    outage_rail: str = "UPI"
    outage_start: str = "2026-11-18 14:00:00"
    outage_end: str = "2026-11-18 16:59:59"
    outage_sr_drop: float = 0.25
    outage_error_code: str = "GW_TIMEOUT"
    duplicate_rate: float = 0.015
    missing_settlement_rate: float = 0.020
    amount_mismatch_rate: float = 0.010
    orphan_settlement_rate: float = 0.005


ANOMALY_CONFIG = AnomalyConfig()


def _sample_amounts(rng: np.random.Generator, rails: np.ndarray) -> np.ndarray:
    """Generate realistic right-skewed INR transaction amounts by payment rail."""
    n = len(rails)
    amounts = np.empty(n, dtype=np.float64)

    upi_mask = rails == "UPI"
    imps_mask = rails == "IMPS"
    card_mask = rails == "CARD"

    amounts[upi_mask] = np.clip(rng.lognormal(mean=6.1, sigma=1.05, size=upi_mask.sum()), 20.0, 25_000.0)
    amounts[imps_mask] = np.clip(rng.lognormal(mean=8.0, sigma=0.95, size=imps_mask.sum()), 200.0, 50_000.0)
    amounts[card_mask] = np.clip(rng.lognormal(mean=7.3, sigma=1.00, size=card_mask.sum()), 100.0, 45_000.0)

    return np.round(amounts, 2)


def _sample_timestamps(
    rng: np.random.Generator,
    num_txns: int,
    start_date: datetime,
    days: int,
) -> np.ndarray:
    """Generate transaction timestamps weighted by realistic hour-of-day demand."""
    hour_probs = HOURLY_TRAFFIC_WEIGHTS / HOURLY_TRAFFIC_WEIGHTS.sum()
    day_offsets = rng.integers(0, days, size=num_txns)
    hours = rng.choice(24, size=num_txns, p=hour_probs)
    minutes = rng.integers(0, 60, size=num_txns)
    seconds = rng.integers(0, 60, size=num_txns)

    total_seconds = day_offsets * 86_400 + hours * 3_600 + minutes * 60 + seconds
    base_np = np.datetime64(start_date, "s")
    return base_np + total_seconds.astype("timedelta64[s]")


def _format_ts(arr: np.ndarray) -> np.ndarray:
    """Format numpy datetime64[s] values as ISO-8601 strings without 'T'."""
    return pd.DatetimeIndex(arr).strftime("%Y-%m-%d %H:%M:%S").to_numpy()


def generate_transactions_and_settlements(
    output_dir: Path,
    seed: int = DEFAULT_SEED,
    num_txns: int = DEFAULT_NUM_TXNS,
    days: int = DEFAULT_DAYS,
    start_date: datetime = BASE_START_DATE,
    config: AnomalyConfig = ANOMALY_CONFIG,
) -> Dict[str, int]:
    """Generate synthetic raw CSV files and return summary counts.

    Args:
        output_dir: Directory where ``transactions.csv`` and ``settlements.csv``
            will be written.
        seed: Fixed random seed for reproducible output.
        num_txns: Number of unique logical transactions to generate (before
            duplicate webhook injection).
        days: Length of the simulated window in calendar days.
        start_date: Start timestamp (inclusive) of the simulated window.
        config: Anomaly injection configuration.

    Returns:
        Dictionary of key row and anomaly counts for logging/verification.
    """
    output_dir.mkdir(parents=True, exist_ok=True)
    rng = np.random.default_rng(seed)
    end_date = start_date + timedelta(days=days) - timedelta(seconds=1)
    end_np = np.datetime64(end_date, "s")

    LOGGER.info(
        "Generating %d base transactions across %d days (seed=%d) into %s",
        num_txns,
        days,
        seed,
        output_dir,
    )

    # 1. Base canonical transactions (one row per logical payment).
    txn_ids = np.array([f"TXN{idx:08d}" for idx in range(1, num_txns + 1)])
    event_ids = np.array([f"EVT{idx:08d}" for idx in range(1, num_txns + 1)])
    merchant_ids = np.array([f"MER_{m:03d}" for m in rng.integers(1, NUM_MERCHANTS + 1, size=num_txns)])
    customer_ids = np.array([f"CUST_{c:05d}" for c in rng.integers(1, NUM_CUSTOMERS + 1, size=num_txns)])
    bank_codes = rng.choice(BANKS, size=num_txns, p=BANK_PROBS)
    payment_rails = rng.choice(RAILS, size=num_txns, p=RAIL_PROBS)
    amounts = _sample_amounts(rng, payment_rails)
    created_at_dt = _sample_timestamps(rng, num_txns, start_date, days)

    # Final webhook update occurs shortly after creation (1–120 seconds).
    update_lag_s = rng.integers(1, 121, size=num_txns)
    updated_at_dt = np.minimum(created_at_dt + update_lag_s.astype("timedelta64[s]"), end_np)

    # Baseline failure probability per payment rail.
    fail_probs = np.array([BASELINE_FAILURE_BY_RAIL[rail] for rail in payment_rails], dtype=np.float64)
    rand_u = rng.random(num_txns)
    baseline_failed = rand_u < fail_probs

    # Anomaly #1: 3-hour UPI gateway timeout spike for HDFC_BANK (~25 pp SR drop).
    # Sample exact target failures per outage hour so each hour reliably reflects
    # the ~25 pp outage without small-sample binomial drift.
    outage_start_np = np.datetime64(config.outage_start, "s")
    outage_end_np = np.datetime64(config.outage_end, "s")
    in_outage_window = (
        (bank_codes == config.outage_bank)
        & (payment_rails == config.outage_rail)
        & (created_at_dt >= outage_start_np)
        & (created_at_dt <= outage_end_np)
    )
    outage_extra_failed = np.zeros(num_txns, dtype=bool)
    outage_start_dt = datetime.strptime(config.outage_start, "%Y-%m-%d %H:%M:%S")
    outage_end_dt = datetime.strptime(config.outage_end, "%Y-%m-%d %H:%M:%S")
    hour_cursor = outage_start_dt
    while hour_cursor <= outage_end_dt:
        h_start = np.datetime64(hour_cursor, "s")
        h_end = np.datetime64(hour_cursor + timedelta(hours=1) - timedelta(seconds=1), "s")
        eligible_idx = np.flatnonzero(
            in_outage_window & (~baseline_failed) & (created_at_dt >= h_start) & (created_at_dt <= h_end)
        )
        if len(eligible_idx) > 0:
            target_failures = min(len(eligible_idx), max(1, int(round(len(eligible_idx) * config.outage_sr_drop))))
            chosen = rng.choice(eligible_idx, size=target_failures, replace=False)
            outage_extra_failed[chosen] = True
        hour_cursor += timedelta(hours=1)
    is_failed = baseline_failed | outage_extra_failed

    status = np.where(is_failed, "FAILED", "SUCCESS")
    error_code = np.full(num_txns, "", dtype=object)
    if baseline_failed.any():
        error_code[baseline_failed] = rng.choice(ERROR_CODES, size=int(baseline_failed.sum()), p=ERROR_PROBS)
    if outage_extra_failed.any():
        error_code[outage_extra_failed] = config.outage_error_code

    canonical_df = pd.DataFrame(
        {
            "txn_id": txn_ids,
            "event_id": event_ids,
            "merchant_id": merchant_ids,
            "customer_id": customer_ids,
            "bank_code": bank_codes,
            "payment_rail": payment_rails,
            "amount_inr": amounts,
            "currency": "INR",
            "status": status,
            "error_code": error_code,
            "created_at": _format_ts(created_at_dt),
            "updated_at": _format_ts(updated_at_dt),
        }
    )

    # Anomaly #2: ~1.5% duplicate webhook rows (same txn_id, earlier updated_at).
    num_dupes = int(round(num_txns * config.duplicate_rate))
    dupe_idx = rng.choice(num_txns, size=num_dupes, replace=False)
    dupes_df = canonical_df.iloc[dupe_idx].copy().reset_index(drop=True)
    dupes_df["event_id"] = [f"EVT{num_txns + i:08d}" for i in range(1, num_dupes + 1)]

    # Place duplicate webhook strictly earlier than canonical updated_at so
    # ORDER BY updated_at DESC deterministically selects the latest truth.
    dupe_backstep_s = rng.integers(5, 301, size=num_dupes)
    canonical_dupe_upd = updated_at_dt[dupe_idx]
    canonical_dupe_crt = created_at_dt[dupe_idx]
    stale_upd = np.maximum(
        canonical_dupe_crt,
        canonical_dupe_upd - dupe_backstep_s.astype("timedelta64[s]"),
    )
    # Guarantee strictly different updated_at even when lag was minimal.
    same_ts_mask = stale_upd == canonical_dupe_upd
    if same_ts_mask.any():
        # Bump canonical updated_at forward by 10s (bounded by end_np) or step stale back 1s.
        bumped = np.minimum(canonical_dupe_upd[same_ts_mask] + np.timedelta64(10, "s"), end_np)
        canonical_df.loc[dupe_idx[same_ts_mask], "updated_at"] = _format_ts(bumped)
        still_same = bumped == stale_upd[same_ts_mask]
        stale_upd[same_ts_mask] = stale_upd[same_ts_mask] - still_same.astype("timedelta64[s]")

    dupes_df["updated_at"] = _format_ts(stale_upd)

    # For ~30% of duplicated SUCCESS rows, emit a stale transient FAILED webhook
    # to prove why ordering deduplication by updated_at DESC matters.
    stale_transient_mask = (dupes_df["status"].to_numpy() == "SUCCESS") & (rng.random(num_dupes) < 0.30)
    dupes_df.loc[stale_transient_mask, "status"] = "FAILED"
    dupes_df.loc[stale_transient_mask, "error_code"] = "RETRY_TRANSIENT"

    raw_txns_df = pd.concat([canonical_df, dupes_df], ignore_index=True)
    raw_txns_df = raw_txns_df.sort_values(["updated_at", "event_id"], kind="mergesort").reset_index(drop=True)

    # 2. Settlements derived strictly from canonical (latest) transaction state.
    success_positions = np.flatnonzero(~is_failed)
    failed_positions = np.flatnonzero(is_failed)

    # Anomaly #3 (~2.0% missing) and Anomaly #4 (~1.0% mismatch), mutually exclusive.
    num_missing = int(round(len(success_positions) * config.missing_settlement_rate))
    num_mismatch = int(round(len(success_positions) * config.amount_mismatch_rate))
    shuffled_success = rng.permutation(success_positions)
    missing_pos = shuffled_success[:num_missing]
    mismatch_pos = shuffled_success[num_missing : num_missing + num_mismatch]
    settled_pos = shuffled_success[num_missing:]

    mismatch_pos_set = set(mismatch_pos.tolist())
    is_mismatch_flag = np.array([pos in mismatch_pos_set for pos in settled_pos], dtype=bool)

    settled_amounts = amounts[settled_pos].copy()
    if is_mismatch_flag.any():
        m_count = int(is_mismatch_flag.sum())
        # Realistic MDR/rounding deltas: 60% under-settled, 40% over-settled.
        signs = np.where(rng.random(m_count) < 0.60, -1.0, 1.0)
        deltas = np.round(rng.uniform(1.00, 150.00, size=m_count), 2)
        adjusted = np.round(settled_amounts[is_mismatch_flag] + signs * deltas, 2)
        # Ensure settled amount stays strictly positive and genuinely differs.
        too_low = adjusted < 0.01
        if too_low.any():
            adjusted[too_low] = np.round(settled_amounts[is_mismatch_flag][too_low] + deltas[too_low], 2)
        settled_amounts[is_mismatch_flag] = adjusted

    # Settlement timestamp: realistic T+0 to T+1 lag (capped within window end).
    stl_lag_s = rng.integers(120, 86_400, size=len(settled_pos))
    settled_at_dt = np.minimum(created_at_dt[settled_pos] + stl_lag_s.astype("timedelta64[s]"), end_np)
    # Guarantee settled_at >= created_at even near window boundary.
    settled_at_dt = np.maximum(settled_at_dt, created_at_dt[settled_pos])

    normal_stl_df = pd.DataFrame(
        {
            "txn_id": txn_ids[settled_pos],
            "bank_code": bank_codes[settled_pos],
            "settled_amount_inr": settled_amounts,
            "currency": "INR",
            "settlement_status": "SETTLED",
            "settled_at_dt": settled_at_dt,
        }
    )

    # Anomaly #5: ~0.5% orphan settlements (split 50/50 between FAILED txns and non-existent txns).
    num_orphans = int(round(num_txns * config.orphan_settlement_rate))
    num_orphan_failed = min(num_orphans // 2, len(failed_positions))
    num_orphan_external = num_orphans - num_orphan_failed

    orphan_frames: List[pd.DataFrame] = []
    if num_orphan_failed > 0:
        of_pos = rng.choice(failed_positions, size=num_orphan_failed, replace=False)
        of_lag_s = rng.integers(300, 86_400, size=num_orphan_failed)
        of_settled_dt = np.minimum(created_at_dt[of_pos] + of_lag_s.astype("timedelta64[s]"), end_np)
        of_settled_dt = np.maximum(of_settled_dt, created_at_dt[of_pos])
        orphan_frames.append(
            pd.DataFrame(
                {
                    "txn_id": txn_ids[of_pos],
                    "bank_code": bank_codes[of_pos],
                    "settled_amount_inr": amounts[of_pos],
                    "currency": "INR",
                    "settlement_status": "SETTLED",
                    "settled_at_dt": of_settled_dt,
                }
            )
        )

    if num_orphan_external > 0:
        ext_txn_ids = np.array([f"TXN_EXT_{i:08d}" for i in range(1, num_orphan_external + 1)])
        ext_banks = rng.choice(BANKS, size=num_orphan_external, p=BANK_PROBS)
        ext_amounts = np.round(
            np.clip(rng.lognormal(mean=6.8, sigma=1.0, size=num_orphan_external), 50.0, 25_000.0),
            2,
        )
        ext_dt = _sample_timestamps(rng, num_orphan_external, start_date, days)
        orphan_frames.append(
            pd.DataFrame(
                {
                    "txn_id": ext_txn_ids,
                    "bank_code": ext_banks,
                    "settled_amount_inr": ext_amounts,
                    "currency": "INR",
                    "settlement_status": "SETTLED",
                    "settled_at_dt": ext_dt,
                }
            )
        )

    settlements_df = pd.concat([normal_stl_df, *orphan_frames], ignore_index=True)
    settlements_df = settlements_df.sort_values(["settled_at_dt", "txn_id"], kind="mergesort").reset_index(drop=True)

    # Assign sequential settlement_id, batch_id, and UTR references after sorting.
    num_stl = len(settlements_df)
    settled_dates = pd.DatetimeIndex(settlements_df["settled_at_dt"])
    batch_slot = np.where(settled_dates.hour < 12, "01", "02")
    date_compact = settled_dates.strftime("%Y%m%d")

    settlements_df.insert(0, "settlement_id", [f"STL{i:08d}" for i in range(1, num_stl + 1)])
    settlements_df.insert(2, "settlement_batch_id", [f"BATCH_{d}_{b}" for d, b in zip(date_compact, batch_slot)])
    settlements_df["settled_at"] = settled_dates.strftime("%Y-%m-%d %H:%M:%S")
    settlements_df["utr_number"] = [f"UTR{d}{i:06d}" for i, d in enumerate(date_compact, start=1)]
    settlements_df = settlements_df.drop(columns=["settled_at_dt"])

    txns_path = output_dir / "transactions.csv"
    stls_path = output_dir / "settlements.csv"
    raw_txns_df.to_csv(txns_path, index=False, float_format="%.2f")
    settlements_df.to_csv(stls_path, index=False, float_format="%.2f")

    summary = {
        "base_txns": num_txns,
        "raw_txns_rows": len(raw_txns_df),
        "duplicate_webhooks": num_dupes,
        "stale_transient_dupes": int(stale_transient_mask.sum()),
        "success_txns": len(success_positions),
        "failed_txns": len(failed_positions),
        "outage_window_txns": int(in_outage_window.sum()),
        "outage_extra_failed": int(outage_extra_failed.sum()),
        "missing_settlements": len(missing_pos),
        "amount_mismatches": len(mismatch_pos),
        "orphan_failed_txns": num_orphan_failed,
        "orphan_external_txns": num_orphan_external,
        "settlements_rows": len(settlements_df),
    }
    LOGGER.info("Synthetic generation complete: %s", summary)
    return summary


def _parse_args() -> argparse.Namespace:
    default_dir = Path(__file__).resolve().parent.parent / "data" / "raw"
    parser = argparse.ArgumentParser(description="Generate synthetic payment ledger and settlement CSVs.")
    parser.add_argument("--output-dir", type=Path, default=default_dir, help="Destination directory for raw CSVs.")
    parser.add_argument("--seed", type=int, default=DEFAULT_SEED, help="Random seed for reproducibility.")
    parser.add_argument("--txns", type=int, default=DEFAULT_NUM_TXNS, help="Number of logical transactions.")
    parser.add_argument("--days", type=int, default=DEFAULT_DAYS, help="Number of simulated calendar days.")
    parser.add_argument("--force", action="store_true", help="Overwrite existing raw CSV files.")
    return parser.parse_args()


def main() -> None:
    """CLI entry point for standalone synthetic data generation."""
    logging.basicConfig(level=logging.INFO, format="%(asctime)s | %(levelname)s | %(name)s | %(message)s")
    args = _parse_args()
    txns_path = args.output_dir / "transactions.csv"
    stls_path = args.output_dir / "settlements.csv"
    if not args.force and txns_path.exists() and stls_path.exists():
        LOGGER.info("Raw CSVs already exist at %s. Pass --force to regenerate.", args.output_dir)
        return
    generate_transactions_and_settlements(
        output_dir=args.output_dir,
        seed=args.seed,
        num_txns=args.txns,
        days=args.days,
    )


if __name__ == "__main__":
    main()
