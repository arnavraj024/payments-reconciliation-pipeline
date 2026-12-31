"""1-page Streamlit dashboard for Payments & Financial Operations Reconciliation.

Reads exclusively from ``data/warehouse.duckdb`` in read-only mode so the UI
never contends for DuckDB write locks or re-runs transformation logic.
"""

from __future__ import annotations

from pathlib import Path
import sys
from typing import Dict, List

import altair as alt
import duckdb
import pandas as pd
import streamlit as st

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

DB_PATH = PROJECT_ROOT / "data" / "warehouse.duckdb"
EXCEPTION_STATUSES: List[str] = ["MISSING_SETTLEMENT", "AMOUNT_MISMATCH", "ORPHAN_SETTLEMENT"]


def format_inr(amount: float) -> str:
    """Format an amount in Indian Rupee grouping (e.g., ₹12,34,567.89)."""
    value = float(amount) if pd.notna(amount) else 0.0
    sign = "-" if value < 0 else ""
    int_part, dec_part = f"{abs(value):.2f}".split(".")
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


def format_inr_compact(amount: float) -> str:
    """Format large INR figures cleanly for KPI tiles (Cr / L)."""
    value = float(amount) if pd.notna(amount) else 0.0
    sign = "-" if value < 0 else ""
    abs_val = abs(value)
    if abs_val >= 1_00_00_000:
        return f"{sign}₹{abs_val / 1_00_00_000:.2f} Cr"
    if abs_val >= 1_00_000:
        return f"{sign}₹{abs_val / 1_00_000:.2f} L"
    return format_inr(value)


def _coerce_numeric(df: pd.DataFrame, cols: List[str]) -> pd.DataFrame:
    """Convert DuckDB DECIMAL columns to float64 for Altair/pandas compatibility."""
    for col in cols:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce").fillna(0.0)
    return df


@st.cache_data(ttl=60, show_spinner=False)
def load_dashboard_data(db_path_str: str, db_mtime: float) -> Dict[str, pd.DataFrame]:
    """Load analytical marts from DuckDB using a short-lived read-only connection.

    ``db_mtime`` is included strictly as a cache-invalidation key when the
    warehouse file is rebuilt by ``src/run_pipeline.py``.
    """
    _ = db_mtime
    with duckdb.connect(db_path_str, read_only=True) as conn:
        hourly = conn.execute("SELECT * FROM mart_kpi_hourly_sr").df()
        daily_sr = conn.execute("SELECT * FROM mart_kpi_daily_sr").df()
        errors = conn.execute("SELECT * FROM mart_kpi_error_breakdown").df()
        recon_all = conn.execute(
            """
            SELECT
                txn_id, settlement_id, utr_number, settlement_batch_id,
                txn_date, txn_hour, bank_code, payment_rail, merchant_id,
                ledger_status, failed_error_code, recon_status, orphan_reason,
                ledger_amount_inr, settled_amount_inr, amount_diff_inr, exposure_inr,
                txn_created_at, settled_at, settlement_lag_hours
            FROM fct_reconciliation
            """
        ).df()
        dedup_stats = conn.execute(
            """
            SELECT
                (SELECT COUNT(*) FROM raw_transactions) AS raw_txns,
                (SELECT COUNT(*) FROM stg_transactions) AS stg_txns,
                (SELECT COUNT(*) FROM stg_transactions_dupes) AS dupes_removed
            """
        ).df()

    hourly["txn_hour"] = pd.to_datetime(hourly["txn_hour"])
    hourly["txn_date"] = pd.to_datetime(hourly["txn_date"]).dt.date
    hourly = _coerce_numeric(
        hourly,
        [
            "success_rate_pct",
            "failure_rate_pct",
            "gross_volume_inr",
            "settled_volume_inr",
            "rolling_3h_failure_rate_pct",
            "baseline_failure_rate_pct",
            "failure_rate_delta_pp",
            "rolling_3h_z_score",
        ],
    )

    daily_sr["txn_date"] = pd.to_datetime(daily_sr["txn_date"]).dt.date
    daily_sr = _coerce_numeric(
        daily_sr,
        [
            "success_rate_pct",
            "failure_rate_pct",
            "gross_volume_inr",
            "success_volume_inr",
            "failed_volume_inr",
        ],
    )

    errors["txn_date"] = pd.to_datetime(errors["txn_date"]).dt.date
    errors = _coerce_numeric(errors, ["failed_volume_inr", "pct_of_bank_rail_failures"])

    recon_all["txn_date"] = pd.to_datetime(recon_all["txn_date"]).dt.date
    recon_all = _coerce_numeric(
        recon_all,
        ["ledger_amount_inr", "settled_amount_inr", "amount_diff_inr", "exposure_inr", "settlement_lag_hours"],
    )

    return {
        "hourly": hourly,
        "daily_sr": daily_sr,
        "errors": errors,
        "recon": recon_all,
        "dedup_stats": dedup_stats,
    }


def main() -> None:
    """Render the Payments & Financial Operations Reconciliation dashboard."""
    st.set_page_config(
        page_title="Payments Reconciliation & Ops",
        page_icon="₹",
        layout="wide",
        initial_sidebar_state="expanded",
    )

    st.markdown(
        """
        <style>
        .block-container { padding-top: 1.4rem; padding-bottom: 2rem; }
        div[data-testid="stMetric"] {
            background: rgba(148, 163, 184, 0.08);
            border: 1px solid rgba(148, 163, 184, 0.22);
            border-radius: 10px;
            padding: 0.75rem 0.95rem;
        }
        </style>
        """,
        unsafe_allow_html=True,
    )

    st.title("Payments & Financial Operations Reconciliation")
    st.caption("Local DuckDB warehouse • UPI / IMPS / CARD ledger vs. bank settlement control console")

    if not DB_PATH.exists():
        st.error(
            f"Warehouse database not found at `{DB_PATH}`. "
            "Run `python src/run_pipeline.py` first to generate data and build the marts."
        )
        st.stop()

    data = load_dashboard_data(str(DB_PATH), DB_PATH.stat().st_mtime)
    hourly_df = data["hourly"]
    daily_sr_df = data["daily_sr"]
    errors_df = data["errors"]
    recon_df = data["recon"]
    dedup = data["dedup_stats"].iloc[0]

    # -------------------------------------------------------------------------
    # Sidebar Filters
    # -------------------------------------------------------------------------
    st.sidebar.header("Filters")
    min_date = daily_sr_df["txn_date"].min()
    max_date = daily_sr_df["txn_date"].max()
    date_input = st.sidebar.date_input(
        "Date range",
        value=(min_date, max_date),
        min_value=min_date,
        max_value=max_date,
    )
    if isinstance(date_input, (tuple, list)) and len(date_input) == 2:
        start_date, end_date = date_input[0], date_input[1]
    elif isinstance(date_input, (tuple, list)) and len(date_input) == 1:
        start_date = end_date = date_input[0]
    else:
        start_date = end_date = date_input

    all_banks = sorted(daily_sr_df["bank_code"].dropna().unique().tolist())
    selected_banks = st.sidebar.multiselect(
        "Issuing bank",
        options=all_banks,
        default=all_banks,
        placeholder="All banks",
    )
    active_banks = selected_banks or all_banks

    all_rails = sorted(set(daily_sr_df["payment_rail"].dropna().unique().tolist()) | {"UNKNOWN"})
    selected_rails = st.sidebar.multiselect(
        "Payment rail",
        options=all_rails,
        default=all_rails,
        placeholder="All rails",
    )
    active_rails = selected_rails or all_rails

    selected_statuses = st.sidebar.multiselect(
        "Exception status",
        options=EXCEPTION_STATUSES,
        default=EXCEPTION_STATUSES,
    )

    st.sidebar.divider()
    st.sidebar.caption(
        f"Webhook dedup: **{int(dedup['dupes_removed']):,}** duplicates removed "
        f"({int(dedup['raw_txns']):,} raw → {int(dedup['stg_txns']):,} canonical)."
    )

    # Apply global filters (empty bank or rail selection means "All").
    f_daily = daily_sr_df[
        (daily_sr_df["txn_date"] >= start_date)
        & (daily_sr_df["txn_date"] <= end_date)
        & (daily_sr_df["bank_code"].isin(active_banks))
        & (daily_sr_df["payment_rail"].isin(active_rails))
    ]
    f_hourly = hourly_df[
        (hourly_df["txn_date"] >= start_date)
        & (hourly_df["txn_date"] <= end_date)
        & (hourly_df["bank_code"].isin(active_banks))
        & (hourly_df["payment_rail"].isin(active_rails))
    ]
    f_errors = errors_df[
        (errors_df["txn_date"] >= start_date)
        & (errors_df["txn_date"] <= end_date)
        & (errors_df["bank_code"].isin(active_banks))
        & (errors_df["payment_rail"].isin(active_rails))
    ]
    f_recon = recon_df[
        (recon_df["txn_date"] >= start_date)
        & (recon_df["txn_date"] <= end_date)
        & (recon_df["bank_code"].isin(active_banks))
        & (recon_df["payment_rail"].isin(active_rails))
    ]
    f_exceptions = f_recon[f_recon["recon_status"].isin(selected_statuses)].copy()
    f_alerts = f_hourly[f_hourly["is_anomaly"]].sort_values("txn_hour")

    # -------------------------------------------------------------------------
    # Top-level KPI Strip
    # -------------------------------------------------------------------------
    total_txns = int(f_daily["total_txns"].sum())
    success_txns = int(f_daily["success_txns"].sum())
    success_rate = (100.0 * success_txns / total_txns) if total_txns else 0.0
    total_volume_inr = float(f_daily["gross_volume_inr"].sum())

    recon_total = len(f_recon)
    matched_count = int((f_recon["recon_status"] == "MATCHED").sum())
    match_rate = (100.0 * matched_count / recon_total) if recon_total else 0.0
    total_exposure_inr = float(f_exceptions["exposure_inr"].sum())
    net_variance_inr = float(f_exceptions["amount_diff_inr"].sum())
    alert_count = int(len(f_alerts))

    c1, c2, c3, c4, c5 = st.columns(5)
    c1.metric("Success Rate", f"{success_rate:.2f}%", f"{success_txns:,} / {total_txns:,}")
    c2.metric("Total Volume (INR)", format_inr_compact(total_volume_inr), format_inr(total_volume_inr))
    c3.metric("Recon Match Rate", f"{match_rate:.2f}%", f"{matched_count:,} / {recon_total:,}")
    c4.metric(
        "Unreconciled Exposure",
        format_inr_compact(total_exposure_inr),
        f"Net {format_inr_compact(net_variance_inr)}",
        delta_color="inverse",
    )
    c5.metric(
        "Anomaly Alerts (3h)",
        f"{alert_count}",
        "Action needed" if alert_count > 0 else "Healthy",
        delta_color="inverse" if alert_count > 0 else "normal",
    )

    st.divider()

    # -------------------------------------------------------------------------
    # Anomaly Alerts & Rolling 3-Hour Failure Rate Chart
    # -------------------------------------------------------------------------
    st.subheader("Rolling 3-Hour Failure-Rate Anomaly Monitor")
    if alert_count > 0:
        alert_summary_groups = (
            f_alerts.groupby(["bank_code", "payment_rail"], as_index=False)
            .agg(
                window_start=("txn_hour", "min"),
                window_end=("txn_hour", "max"),
                flagged_hours=("txn_hour", "count"),
                peak_rolling_fr_pct=("rolling_3h_failure_rate_pct", "max"),
                baseline_fr_pct=("baseline_failure_rate_pct", "first"),
                gw_timeouts=("gw_timeout_count", "sum"),
            )
        )
        for _, row in alert_summary_groups.iterrows():
            st.warning(
                f"**{row['bank_code']} · {row['payment_rail']}** spike detected from "
                f"`{row['window_start'].strftime('%Y-%m-%d %H:%M')}` to "
                f"`{row['window_end'].strftime('%Y-%m-%d %H:%M')}` "
                f"({int(row['flagged_hours'])} flagged hour(s)) — peak rolling 3h failure rate "
                f"**{row['peak_rolling_fr_pct']:.2f}%** vs baseline **{row['baseline_fr_pct']:.2f}%** "
                f"({int(row['gw_timeouts'])} `GW_TIMEOUT` errors)."
            )
    else:
        st.success("No rolling 3-hour failure-rate anomalies detected for the selected filters.")

    # Focus the time series on a bank-rail selector defaulting to the highest-risk pair.
    pair_options = sorted(
        f_hourly[["bank_code", "payment_rail"]]
        .drop_duplicates()
        .assign(label=lambda df: df["bank_code"] + " · " + df["payment_rail"])["label"]
        .tolist()
    )
    if pair_options:
        default_pair = pair_options[0]
        if alert_count > 0:
            top_alert = f_alerts.sort_values("rolling_3h_failure_rate_pct", ascending=False).iloc[0]
            candidate = f"{top_alert['bank_code']} · {top_alert['payment_rail']}"
            if candidate in pair_options:
                default_pair = candidate

        selected_pair = st.selectbox(
            "Inspect rolling 3-hour failure rate for bank & rail",
            options=pair_options,
            index=pair_options.index(default_pair),
        )
        sel_bank, sel_rail = selected_pair.split(" · ")
        ts_df = f_hourly[
            (f_hourly["bank_code"] == sel_bank) & (f_hourly["payment_rail"] == sel_rail)
        ].sort_values("txn_hour")

        base = alt.Chart(ts_df).encode(x=alt.X("txn_hour:T", title="Hour (IST)"))
        line = base.mark_line(color="#2563eb", strokeWidth=2).encode(
            y=alt.Y("rolling_3h_failure_rate_pct:Q", title="Rolling 3h Failure Rate (%)"),
            tooltip=[
                alt.Tooltip("txn_hour:T", title="Hour", format="%Y-%m-%d %H:%M"),
                alt.Tooltip("total_txns:Q", title="Hourly Txns"),
                alt.Tooltip("failure_rate_pct:Q", title="Hourly Fail %", format=".2f"),
                alt.Tooltip("rolling_3h_failure_rate_pct:Q", title="Rolling 3h Fail %", format=".2f"),
                alt.Tooltip("baseline_failure_rate_pct:Q", title="Baseline Fail %", format=".2f"),
                alt.Tooltip("gw_timeout_count:Q", title="GW_TIMEOUTs"),
                alt.Tooltip("top_error_code:N", title="Top Error"),
            ],
        )
        baseline_rule = (
            alt.Chart(ts_df.head(1))
            .mark_rule(color="#64748b", strokeDash=[5, 5])
            .encode(y="baseline_failure_rate_pct:Q")
        )
        anomaly_points = (
            alt.Chart(ts_df[ts_df["is_anomaly"]])
            .mark_point(color="#dc2626", size=110, filled=True)
            .encode(
                x="txn_hour:T",
                y="rolling_3h_failure_rate_pct:Q",
                tooltip=[
                    alt.Tooltip("txn_hour:T", title="Anomaly Hour", format="%Y-%m-%d %H:%M"),
                    alt.Tooltip("anomaly_severity:N", title="Severity"),
                    alt.Tooltip("rolling_3h_failure_rate_pct:Q", title="Rolling 3h Fail %", format=".2f"),
                    alt.Tooltip("rolling_3h_z_score:Q", title="Z-Score", format=".2f"),
                    alt.Tooltip("top_error_code:N", title="Top Error"),
                ],
            )
        )
        st.altair_chart((baseline_rule + line + anomaly_points).properties(height=270), width="stretch")

    # -------------------------------------------------------------------------
    # Bank-wise Failure Breakdown & Root-Cause Error Codes
    # -------------------------------------------------------------------------
    left_col, right_col = st.columns(2)

    with left_col:
        st.subheader("Bank-Wise Failure Breakdown")
        bank_summary = (
            f_daily.groupby("bank_code", as_index=False)
            .agg(
                total_txns=("total_txns", "sum"),
                failed_txns=("failed_txns", "sum"),
                gross_volume_inr=("gross_volume_inr", "sum"),
                failed_volume_inr=("failed_volume_inr", "sum"),
            )
        )
        if not bank_summary.empty:
            bank_summary["failure_rate_pct"] = (
                100.0 * bank_summary["failed_txns"] / bank_summary["total_txns"].clip(lower=1)
            ).round(2)
            bank_summary["success_rate_pct"] = (100.0 - bank_summary["failure_rate_pct"]).round(2)
            bank_summary = bank_summary.sort_values("failure_rate_pct", ascending=False)

            bank_chart = (
                alt.Chart(bank_summary)
                .mark_bar(cornerRadiusTopLeft=4, cornerRadiusTopRight=4)
                .encode(
                    x=alt.X("bank_code:N", sort="-y", title="Issuing Bank"),
                    y=alt.Y("failure_rate_pct:Q", title="Failure Rate (%)"),
                    color=alt.condition(
                        alt.datum.failure_rate_pct == float(bank_summary["failure_rate_pct"].max()),
                        alt.value("#dc2626"),
                        alt.value("#475569"),
                    ),
                    tooltip=[
                        alt.Tooltip("bank_code:N", title="Bank"),
                        alt.Tooltip("total_txns:Q", title="Total Txns", format=","),
                        alt.Tooltip("failed_txns:Q", title="Failed Txns", format=","),
                        alt.Tooltip("success_rate_pct:Q", title="Success %", format=".2f"),
                        alt.Tooltip("failure_rate_pct:Q", title="Failure %", format=".2f"),
                        alt.Tooltip("failed_volume_inr:Q", title="Failed Vol (INR)", format=",.2f"),
                    ],
                )
                .properties(height=270)
            )
            st.altair_chart(bank_chart, width="stretch")

    with right_col:
        st.subheader("Root-Cause Error Codes")
        err_summary = (
            f_errors.groupby("error_code", as_index=False)
            .agg(
                failed_txns=("failed_txns", "sum"),
                failed_volume_inr=("failed_volume_inr", "sum"),
            )
            .sort_values("failed_txns", ascending=False)
        )
        if not err_summary.empty:
            err_chart = (
                alt.Chart(err_summary)
                .mark_bar(cornerRadiusTopRight=4, cornerRadiusBottomRight=4, color="#d97706")
                .encode(
                    y=alt.Y(
                        "error_code:N",
                        sort="-x",
                        title="Error Code",
                        axis=alt.Axis(labelLimit=180),
                    ),
                    x=alt.X("failed_txns:Q", title="Failed Transactions"),
                    tooltip=[
                        alt.Tooltip("error_code:N", title="Error Code"),
                        alt.Tooltip("failed_txns:Q", title="Failed Txns", format=","),
                        alt.Tooltip("failed_volume_inr:Q", title="Failed Vol (INR)", format=",.2f"),
                    ],
                )
                .properties(height=270)
            )
            st.altair_chart(err_chart, width="stretch")
        else:
            st.info("No failed transactions for the selected filters.")

    # -------------------------------------------------------------------------
    # Daily Reconciliation Exposure Trend
    # -------------------------------------------------------------------------
    st.subheader("Daily Unreconciled Exposure by Exception Category (INR)")
    if not f_exceptions.empty:
        daily_exp = (
            f_exceptions.groupby(["txn_date", "recon_status"], as_index=False)
            .agg(exposure_inr=("exposure_inr", "sum"), count=("txn_id", "count"))
        )
        daily_exp["txn_date_dt"] = pd.to_datetime(daily_exp["txn_date"])
        exp_chart = (
            alt.Chart(daily_exp)
            .mark_bar()
            .encode(
                x=alt.X("txn_date_dt:T", title="Date"),
                y=alt.Y("exposure_inr:Q", title="Gross Exposure (INR)"),
                color=alt.Color(
                    "recon_status:N",
                    title="Category",
                    scale=alt.Scale(
                        domain=EXCEPTION_STATUSES,
                        range=["#dc2626", "#f59e0b", "#6366f1"],
                    ),
                ),
                tooltip=[
                    alt.Tooltip("txn_date_dt:T", title="Date", format="%Y-%m-%d"),
                    alt.Tooltip("recon_status:N", title="Status"),
                    alt.Tooltip("count:Q", title="Exceptions", format=","),
                    alt.Tooltip("exposure_inr:Q", title="Exposure (INR)", format=",.2f"),
                ],
            )
            .properties(height=240)
        )
        st.altair_chart(exp_chart, width="stretch")
    else:
        st.info("No reconciliation exceptions match the active filters.")

    # -------------------------------------------------------------------------
    # Filterable Reconciliation Exceptions Table
    # -------------------------------------------------------------------------
    st.subheader("Reconciliation Exceptions Explorer")
    fc1, fc2, fc3 = st.columns([2, 1, 1])
    search_term = fc1.text_input("Search txn_id, settlement_id, or UTR", placeholder="e.g. TXN00012345 or UTR...")
    orphan_filter = fc2.selectbox(
        "Orphan reason",
        options=["ALL", "NON_EXISTENT_TXN", "SETTLED_FAILED_TXN"],
    )
    min_exposure = fc3.number_input("Min exposure (INR)", min_value=0.0, value=0.0, step=100.0)

    table_df = f_exceptions.copy()
    if search_term.strip():
        needle = search_term.strip().upper()
        table_df = table_df[
            table_df["txn_id"].fillna("").str.upper().str.contains(needle, regex=False)
            | table_df["settlement_id"].fillna("").str.upper().str.contains(needle, regex=False)
            | table_df["utr_number"].fillna("").str.upper().str.contains(needle, regex=False)
        ]
    if orphan_filter != "ALL":
        table_df = table_df[table_df["orphan_reason"] == orphan_filter]
    if min_exposure > 0:
        table_df = table_df[table_df["exposure_inr"] >= min_exposure]

    table_df = table_df.sort_values(["exposure_inr", "txn_date", "txn_id"], ascending=[False, True, True])

    col_meta, col_dl = st.columns([3, 1])
    col_meta.caption(
        f"Showing **{min(len(table_df), 500):,}** of **{len(table_df):,}** matching exceptions "
        f"(Total exposure: **{format_inr(float(table_df['exposure_inr'].sum()))}**)."
    )
    csv_bytes = table_df.to_csv(index=False).encode("utf-8")
    col_dl.download_button(
        label="Download Filtered CSV",
        data=csv_bytes,
        file_name="filtered_reconciliation_exceptions.csv",
        mime="text/csv",
    )

    display_df = table_df.head(500)[
        [
            "txn_date",
            "txn_id",
            "bank_code",
            "payment_rail",
            "recon_status",
            "exposure_inr",
            "ledger_amount_inr",
            "settled_amount_inr",
            "amount_diff_inr",
            "orphan_reason",
            "settlement_id",
            "utr_number",
        ]
    ].copy()
    for col in ("ledger_amount_inr", "settled_amount_inr", "amount_diff_inr", "exposure_inr"):
        display_df[col] = display_df[col].apply(format_inr)

    display_df = display_df.rename(
        columns={
            "txn_date": "Date",
            "txn_id": "Txn ID",
            "settlement_id": "Settlement ID",
            "bank_code": "Bank",
            "payment_rail": "Rail",
            "recon_status": "Recon Status",
            "orphan_reason": "Orphan Reason",
            "ledger_amount_inr": "Ledger (INR)",
            "settled_amount_inr": "Settled (INR)",
            "amount_diff_inr": "Diff (INR)",
            "exposure_inr": "Exposure (INR)",
            "utr_number": "UTR",
        }
    )
    st.dataframe(display_df, hide_index=True, width="stretch")


if __name__ == "__main__":
    main()
