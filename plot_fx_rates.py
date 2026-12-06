"""Generate daily, indexed, matrix, monthly, and yearly FX charts from SQLite views."""

from pathlib import Path
import sqlite3
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

DB_PATH = "fx_rates.db"
OUTPUT_DIR = Path("charts")

EUR_PAIRS = ["NOK", "SEK", "PLN", "RON", "DKK", "CZK"]
INDEXED_PAIRS = [
    ("EUR", "NOK"),
    ("EUR", "SEK"),
    ("EUR", "PLN"),
    ("EUR", "CZK"),
    ("SEK", "NOK"),
]
MATRIX_ORDER = ["EUR", "NOK", "SEK", "PLN", "RON", "DKK", "CZK"]


def get_connection(db_path: str = DB_PATH) -> sqlite3.Connection:
    """Open a SQLite connection to fx_rates.db."""
    return sqlite3.connect(db_path)


def _query_view(
    conn: sqlite3.Connection,
    view_name: str,
    columns: list[str],
    period_col: str,
    order_cols: list[str],
    start_val: str | None = None,
    end_val: str | None = None,
) -> pd.DataFrame:
    """Fetch filtered and ordered rows from a SQLite reporting or aggregation view."""
    select_clause = ",\n            ".join(columns)
    order_clause = ", ".join(f"{col} ASC" for col in order_cols)
    query = f"SELECT\n            {select_clause}\n        FROM {view_name}\n        WHERE 1 = 1"
    params: list[str] = []

    if start_val:
        query += f" AND {period_col} >= ?"
        params.append(start_val)
    if end_val:
        query += f" AND {period_col} <= ?"
        params.append(end_val)

    query += f" ORDER BY {order_clause};"

    df = pd.read_sql_query(query, conn, params=params)
    if df.empty:
        raise ValueError(f"No rows returned from {view_name} for the selected range.")
    return df


def load_reporting_data(
    conn: sqlite3.Connection,
    start_date: str | None = None,
    end_date: str | None = None,
) -> pd.DataFrame:
    """Load FX reporting rows from v_fx_rate_reporting ordered by date."""
    df = _query_view(
        conn=conn,
        view_name="v_fx_rate_reporting",
        columns=[
            "rate_date",
            "from_currency",
            "to_currency",
            "rate",
            "conversion_formula",
            "source",
            "source_raw_rate_date",
        ],
        period_col="rate_date",
        order_cols=["rate_date", "from_currency", "to_currency"],
        start_val=start_date,
        end_val=end_date,
    )
    df["rate_dt"] = pd.to_datetime(df["rate_date"], format="%Y-%m-%d")
    return df


def load_monthly_data(
    conn: sqlite3.Connection,
    start_month: str | None = None,
    end_month: str | None = None,
) -> pd.DataFrame:
    """Load monthly FX aggregations from v_fx_rate_monthly."""
    df = _query_view(
        conn=conn,
        view_name="v_fx_rate_monthly",
        columns=[
            "rate_month",
            "from_currency",
            "to_currency",
            "avg_rate",
            "min_rate",
            "max_rate",
            "month_end_rate",
            "first_trading_date",
            "last_trading_date",
            "trading_days",
            "source",
        ],
        period_col="rate_month",
        order_cols=["rate_month", "from_currency", "to_currency"],
        start_val=start_month,
        end_val=end_month,
    )
    df["month_dt"] = pd.to_datetime(df["rate_month"] + "-01", format="%Y-%m-%d")
    return df


def load_yearly_data(
    conn: sqlite3.Connection,
    start_year: str | None = None,
    end_year: str | None = None,
) -> pd.DataFrame:
    """Load yearly FX aggregations from v_fx_rate_yearly."""
    return _query_view(
        conn=conn,
        view_name="v_fx_rate_yearly",
        columns=[
            "rate_year",
            "from_currency",
            "to_currency",
            "avg_rate",
            "min_rate",
            "max_rate",
            "year_end_rate",
            "first_trading_date",
            "last_trading_date",
            "trading_days",
            "source",
        ],
        period_col="rate_year",
        order_cols=["rate_year", "from_currency", "to_currency"],
        start_val=start_year,
        end_val=end_year,
    )


def plot_eur_facets(df: pd.DataFrame, out_dir: Path) -> Path:
    """Plot EUR -> quote currency time series in a 2x3 grid so each scale is clear."""
    sub = df[(df["from_currency"] == "EUR") & (df["to_currency"].isin(EUR_PAIRS))].copy()
    if sub.empty:
        raise ValueError("No EUR -> quote rows found to plot.")

    plt.style.use("seaborn-v0_8-whitegrid")
    fig, axes = plt.subplots(2, 3, figsize=(15, 8), sharex=True)
    axes_flat = axes.flatten()

    date_min = sub["rate_date"].min()
    date_max = sub["rate_date"].max()
    trading_days = sub["rate_date"].nunique()

    for ax, ccy in zip(axes_flat, EUR_PAIRS):
        ccy_df = sub[sub["to_currency"] == ccy].sort_values("rate_dt")
        ax.plot(ccy_df["rate_dt"], ccy_df["rate"], linewidth=1.8, color="#1f4e78")

        first_val = ccy_df["rate"].iloc[0]
        last_val = ccy_df["rate"].iloc[-1]
        pct_change = ((last_val - first_val) / first_val) * 100.0

        ax.set_title(f"EUR -> {ccy}  ({pct_change:+.2f}%)", fontsize=11, fontweight="bold")
        ax.set_ylabel("Units per 1 EUR", fontsize=9)
        ax.tick_params(axis="x", rotation=30, labelsize=8)
        ax.tick_params(axis="y", labelsize=8)

    fig.suptitle(
        f"ECB EUR Reference Rates ({date_min} to {date_max} | {trading_days} TARGET Trading Days)",
        fontsize=14,
        fontweight="bold",
        y=0.98,
    )
    fig.text(
        0.5,
        0.01,
        "Plotted across published ECB trading days without weekend/holiday interpolation.",
        ha="center",
        fontsize=9,
        color="#555555",
    )
    plt.tight_layout(rect=[0, 0.03, 1, 0.94])

    out_path = out_dir / "eur_to_quote_rates.png"
    fig.savefig(out_path, dpi=200)
    plt.close(fig)
    return out_path


def plot_indexed_pairs(df: pd.DataFrame, out_dir: Path) -> Path:
    """Plot rebased (Base = 100) performance for selected cross pairs."""
    plt.style.use("seaborn-v0_8-whitegrid")
    fig, ax = plt.subplots(figsize=(12, 6))

    plotted_any = False
    for from_ccy, to_ccy in INDEXED_PAIRS:
        pair_df = df[(df["from_currency"] == from_ccy) & (df["to_currency"] == to_ccy)].sort_values("rate_dt")
        if pair_df.empty:
            continue
        base_rate = float(pair_df["rate"].iloc[0])
        indexed = (pair_df["rate"] / base_rate) * 100.0
        latest_idx = float(indexed.iloc[-1])
        ax.plot(
            pair_df["rate_dt"],
            indexed,
            linewidth=1.8,
            label=f"{from_ccy}->{to_ccy} (latest: {latest_idx:.1f})",
        )
        plotted_any = True

    if not plotted_any:
        raise ValueError("No matching pairs found for indexed performance chart.")

    date_min = df["rate_date"].min()
    date_max = df["rate_date"].max()

    ax.axhline(100.0, color="#666666", linestyle="--", linewidth=1.0, alpha=0.8, label="Baseline (100.0)")
    ax.set_title(
        f"Indexed FX Movement (Base = 100 on {date_min} through {date_max})",
        fontsize=13,
        fontweight="bold",
    )
    ax.set_xlabel("ECB Rate Date", fontsize=10)
    ax.set_ylabel("Indexed Rate (Start = 100)", fontsize=10)
    ax.legend(loc="best", frameon=True, fontsize=9)
    plt.xticks(rotation=25)
    plt.tight_layout()

    out_path = out_dir / "indexed_performance_base100.png"
    fig.savefig(out_path, dpi=200)
    plt.close(fig)
    return out_path


def plot_latest_matrix(df: pd.DataFrame, out_dir: Path) -> Path:
    """Plot a 7x7 reporting matrix on the latest available rate_date."""
    latest_date = df["rate_date"].max()
    latest_df = df[df["rate_date"] == latest_date]

    pivot = latest_df.pivot(index="from_currency", columns="to_currency", values="rate")
    pivot = pivot.reindex(index=MATRIX_ORDER, columns=MATRIX_ORDER)

    matrix_vals = pivot.to_numpy(dtype=float)
    log_vals = np.log10(matrix_vals)

    plt.style.use("seaborn-v0_8-white")
    fig, ax = plt.subplots(figsize=(9, 7.5))
    im = ax.imshow(log_vals, cmap="YlGnBu", aspect="auto")

    ax.set_xticks(np.arange(len(MATRIX_ORDER)))
    ax.set_yticks(np.arange(len(MATRIX_ORDER)))
    ax.set_xticklabels(MATRIX_ORDER, fontsize=10, fontweight="bold")
    ax.set_yticklabels(MATRIX_ORDER, fontsize=10, fontweight="bold")
    ax.set_xlabel("To Currency", fontsize=11, fontweight="bold")
    ax.set_ylabel("From Currency", fontsize=11, fontweight="bold")
    ax.set_title(
        f"7x7 Directed FX Reporting Matrix ({latest_date}, ECB)",
        fontsize=13,
        fontweight="bold",
        pad=12,
    )

    for i in range(len(MATRIX_ORDER)):
        for j in range(len(MATRIX_ORDER)):
            val = matrix_vals[i, j]
            if np.isnan(val):
                label = "NA"
            elif i == j:
                label = "1.000"
            elif val >= 10:
                label = f"{val:.2f}"
            else:
                label = f"{val:.4f}"

            text_color = "#ffffff" if log_vals[i, j] > np.nanmedian(log_vals) else "#111111"
            ax.text(j, i, label, ha="center", va="center", color=text_color, fontsize=8.5, fontweight="bold")

    cbar = fig.colorbar(im, ax=ax, fraction=0.046, pad=0.04)
    cbar.set_label("log10(Exchange Rate)", fontsize=9)

    plt.tight_layout()
    out_path = out_dir / "latest_cross_rate_heatmap.png"
    fig.savefig(out_path, dpi=200)
    plt.close(fig)
    return out_path


def plot_monthly_averages(monthly_df: pd.DataFrame, out_dir: Path) -> Path:
    """Plot monthly average EUR -> quote rates with min-max monthly range bands."""
    sub = monthly_df[
        (monthly_df["from_currency"] == "EUR") & (monthly_df["to_currency"].isin(EUR_PAIRS))
    ].copy()
    if sub.empty:
        raise ValueError("No monthly EUR -> quote rows found to plot.")

    plt.style.use("seaborn-v0_8-whitegrid")
    fig, axes = plt.subplots(2, 3, figsize=(15, 8), sharex=True)
    axes_flat = axes.flatten()

    month_min = sub["rate_month"].min()
    month_max = sub["rate_month"].max()

    for ax, ccy in zip(axes_flat, EUR_PAIRS):
        ccy_df = sub[sub["to_currency"] == ccy].sort_values("month_dt")
        ax.fill_between(
            ccy_df["month_dt"],
            ccy_df["min_rate"],
            ccy_df["max_rate"],
            color="#9ecae1",
            alpha=0.35,
            label="Monthly Min-Max",
        )
        ax.plot(
            ccy_df["month_dt"],
            ccy_df["avg_rate"],
            marker="o",
            markersize=4,
            linewidth=1.8,
            color="#1f4e78",
            label="Monthly Avg",
        )
        ax.set_title(f"EUR -> {ccy} (Monthly Avg & Range)", fontsize=10.5, fontweight="bold")
        ax.set_ylabel("Units per 1 EUR", fontsize=9)
        ax.tick_params(axis="x", rotation=30, labelsize=8)
        ax.tick_params(axis="y", labelsize=8)

    fig.suptitle(
        f"Monthly EUR Reference Rate Aggregations ({month_min} to {month_max})",
        fontsize=14,
        fontweight="bold",
        y=0.98,
    )
    handles, labels = axes_flat[0].get_legend_handles_labels()
    fig.legend(handles, labels, loc="lower center", ncol=2, frameon=True, fontsize=9)
    plt.tight_layout(rect=[0, 0.05, 1, 0.94])

    out_path = out_dir / "monthly_eur_averages.png"
    fig.savefig(out_path, dpi=200)
    plt.close(fig)
    return out_path


def plot_yearly_comparison(yearly_df: pd.DataFrame, out_dir: Path) -> Path:
    """Plot yearly average EUR -> quote rates side-by-side across available years."""
    sub = yearly_df[
        (yearly_df["from_currency"] == "EUR") & (yearly_df["to_currency"].isin(EUR_PAIRS))
    ].copy()
    if sub.empty:
        raise ValueError("No yearly EUR -> quote rows found to plot.")

    years = sorted(sub["rate_year"].unique().tolist())
    pivot_avg = sub.pivot(index="to_currency", columns="rate_year", values="avg_rate").reindex(EUR_PAIRS)

    plt.style.use("seaborn-v0_8-whitegrid")
    fig, ax = plt.subplots(figsize=(11, 6))

    x = np.arange(len(EUR_PAIRS))
    width = 0.8 / max(len(years), 1)

    for idx, yr in enumerate(years):
        vals = pivot_avg[yr].to_numpy(dtype=float)
        offset = (idx - (len(years) - 1) / 2.0) * width
        bars = ax.bar(x + offset, vals, width=width * 0.92, label=f"{yr} Avg")
        for bar, val in zip(bars, vals):
            if np.isnan(val):
                continue
            fmt = f"{val:.2f}" if val >= 10 else f"{val:.4f}"
            ax.text(
                bar.get_x() + bar.get_width() / 2.0,
                bar.get_height(),
                fmt,
                ha="center",
                va="bottom",
                fontsize=7.5,
                rotation=0,
            )

    ax.set_xticks(x)
    ax.set_xticklabels([f"EUR->{c}" for c in EUR_PAIRS], fontsize=10, fontweight="bold")
    ax.set_ylabel("Yearly Average Rate (Units per 1 EUR)", fontsize=10)
    ax.set_title(
        f"Yearly Average EUR Reference Rates ({', '.join(years)})",
        fontsize=13,
        fontweight="bold",
    )
    ax.legend(loc="best", frameon=True, fontsize=9)
    plt.tight_layout()

    out_path = out_dir / "yearly_eur_comparison.png"
    fig.savefig(out_path, dpi=200)
    plt.close(fig)
    return out_path


def generate_charts(
    db_path: str = DB_PATH,
    out_dir: Path = OUTPUT_DIR,
    start_date: str | None = None,
    end_date: str | None = None,
) -> list[Path]:
    """Generate and save all daily, monthly, and yearly FX walkthrough charts."""
    out_dir.mkdir(parents=True, exist_ok=True)
    with get_connection(db_path) as conn:
        daily_df = load_reporting_data(conn, start_date=start_date, end_date=end_date)
        start_month = start_date[:7] if start_date else None
        end_month = end_date[:7] if end_date else None
        monthly_df = load_monthly_data(conn, start_month=start_month, end_month=end_month)
        start_year = start_date[:4] if start_date else None
        end_year = end_date[:4] if end_date else None
        yearly_df = load_yearly_data(conn, start_year=start_year, end_year=end_year)

    saved_paths = [
        plot_eur_facets(daily_df, out_dir),
        plot_indexed_pairs(daily_df, out_dir),
        plot_latest_matrix(daily_df, out_dir),
        plot_monthly_averages(monthly_df, out_dir),
        plot_yearly_comparison(yearly_df, out_dir),
    ]
    for path in saved_paths:
        print(f"Saved chart: {path}")
    return saved_paths


if __name__ == "__main__":
    generate_charts(db_path=DB_PATH, out_dir=OUTPUT_DIR)