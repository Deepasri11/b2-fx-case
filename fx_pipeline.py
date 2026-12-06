"""ECB foreign-exchange ingestion, cross-rate transformation, and SQLite loader."""

from datetime import date, datetime, timedelta, timezone
import io
import sqlite3
import uuid
import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

DB_PATH = "fx_rates.db"

CURRENCIES = ["NOK", "EUR", "SEK", "PLN", "RON", "DKK", "CZK"]
NON_EUR_CURRENCIES = [c for c in CURRENCIES if c != "EUR"]

CURRENCY_METADATA = [
    ("NOK", "Norwegian Krone", "kr"),
    ("EUR", "Euro", "€"),
    ("SEK", "Swedish Krona", "kr"),
    ("PLN", "Polish Zloty", "zł"),
    ("RON", "Romanian Leu", "lei"),
    ("DKK", "Danish Krone", "kr"),
    ("CZK", "Czech Koruna", "Kč"),
]

RAW_COLUMNS = [
    "rate_date",
    "quote_currency",
    "units_per_eur",
    "source",
    "quote_convention",
    "fetched_at",
]

START_DATE = "2025-01-01"
END_DATE = "2026-11-30"
INCREMENTAL = True
ECB_EXR_BASE_URL = "https://data-api.ecb.europa.eu/service/data/EXR"

# Retry on transient rate limits (429) and gateway/server errors (500, 502, 503, 504).
RETRY_STATUS_CODES = [429, 500, 502, 503, 504]


def validate_date_range(
    start_date: str, end_date: str, allow_equal: bool = True
) -> tuple[date, date]:
    """Validate YYYY-MM-DD strings and ensure start_date is ordered before end_date."""
    start_dt = date.fromisoformat(start_date)
    end_dt = date.fromisoformat(end_date)

    if allow_equal:
        if start_dt > end_dt:
            raise ValueError(
                f"start_date ({start_date}) cannot be after end_date ({end_date})."
            )
    elif start_dt >= end_dt:
        raise ValueError(
            f"start_date ({start_date}) must be strictly before end_date ({end_date})."
        )

    return start_dt, end_dt


def get_connection(db_path: str = DB_PATH) -> sqlite3.Connection:
    """Open a SQLite connection with foreign keys enabled."""
    conn = sqlite3.connect(db_path)
    conn.execute("PRAGMA foreign_keys = ON;")
    return conn


def init_schema(conn: sqlite3.Connection) -> None:
    """Create tables, constraints, and reporting/aggregation views."""
    conn.executescript("""
        CREATE TABLE IF NOT EXISTS dim_currency (
            currency_code TEXT PRIMARY KEY,
            currency_name TEXT NOT NULL,
            symbol TEXT
        );

        CREATE TABLE IF NOT EXISTS raw_fx_rate (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            rate_date TEXT NOT NULL,
            quote_currency TEXT NOT NULL,
            units_per_eur REAL NOT NULL CHECK (units_per_eur > 0),
            source TEXT NOT NULL,
            quote_convention TEXT NOT NULL,
            fetched_at TEXT NOT NULL,
            FOREIGN KEY (quote_currency) REFERENCES dim_currency(currency_code),
            UNIQUE (rate_date, quote_currency, source)
        );

        CREATE TABLE IF NOT EXISTS fact_fx_rate (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            rate_date TEXT NOT NULL,
            from_currency TEXT NOT NULL,
            to_currency TEXT NOT NULL,
            rate REAL NOT NULL CHECK (rate > 0),
            conversion_formula TEXT NOT NULL,
            source TEXT NOT NULL,
            source_raw_rate_date TEXT NOT NULL,
            loaded_at TEXT NOT NULL,
            FOREIGN KEY (from_currency) REFERENCES dim_currency(currency_code),
            FOREIGN KEY (to_currency) REFERENCES dim_currency(currency_code),
            CHECK (from_currency != to_currency),
            UNIQUE (rate_date, from_currency, to_currency, source)
        );

        CREATE TABLE IF NOT EXISTS pipeline_run (
            run_id TEXT PRIMARY KEY,
            run_type TEXT NOT NULL DEFAULT 'BACKFILL',
            started_at TEXT NOT NULL,
            finished_at TEXT,
            start_date TEXT NOT NULL,
            end_date TEXT NOT NULL,
            status TEXT NOT NULL,
            raw_rows_loaded INTEGER NOT NULL DEFAULT 0,
            fact_rows_loaded INTEGER NOT NULL DEFAULT 0,
            message TEXT
        );

        CREATE VIEW IF NOT EXISTS v_fx_rate_reporting AS
        SELECT
            rate_date,
            from_currency,
            to_currency,
            rate,
            conversion_formula,
            source,
            source_raw_rate_date
        FROM fact_fx_rate

        UNION ALL

        SELECT
            d.rate_date,
            c.currency_code AS from_currency,
            c.currency_code AS to_currency,
            1.0 AS rate,
            'identity_same_currency' AS conversion_formula,
            d.source,
            d.rate_date AS source_raw_rate_date
        FROM (SELECT DISTINCT rate_date, source FROM fact_fx_rate) d
        CROSS JOIN dim_currency c;

        CREATE VIEW IF NOT EXISTS v_fx_rate_monthly AS
        WITH ranked AS (
            SELECT
                substr(rate_date, 1, 7) AS rate_month,
                from_currency,
                to_currency,
                rate,
                rate_date,
                source,
                ROW_NUMBER() OVER (
                    PARTITION BY substr(rate_date, 1, 7), from_currency, to_currency, source
                    ORDER BY rate_date DESC
                ) AS rn_desc
            FROM fact_fx_rate
        )
        SELECT
            rate_month,
            from_currency,
            to_currency,
            AVG(rate) AS avg_rate,
            MIN(rate) AS min_rate,
            MAX(rate) AS max_rate,
            MAX(CASE WHEN rn_desc = 1 THEN rate END) AS month_end_rate,
            MIN(rate_date) AS first_trading_date,
            MAX(rate_date) AS last_trading_date,
            COUNT(*) AS trading_days,
            source
        FROM ranked
        GROUP BY rate_month, from_currency, to_currency, source;

        CREATE VIEW IF NOT EXISTS v_fx_rate_yearly AS
        WITH ranked AS (
            SELECT
                substr(rate_date, 1, 4) AS rate_year,
                from_currency,
                to_currency,
                rate,
                rate_date,
                source,
                ROW_NUMBER() OVER (
                    PARTITION BY substr(rate_date, 1, 4), from_currency, to_currency, source
                    ORDER BY rate_date DESC
                ) AS rn_desc
            FROM fact_fx_rate
        )
        SELECT
            rate_year,
            from_currency,
            to_currency,
            AVG(rate) AS avg_rate,
            MIN(rate) AS min_rate,
            MAX(rate) AS max_rate,
            MAX(CASE WHEN rn_desc = 1 THEN rate END) AS year_end_rate,
            MIN(rate_date) AS first_trading_date,
            MAX(rate_date) AS last_trading_date,
            COUNT(*) AS trading_days,
            source
        FROM ranked
        GROUP BY rate_year, from_currency, to_currency, source;
    """)

    # Keep existing SQLite databases compatible if pipeline_run predates run_type.
    columns = {row[1] for row in conn.execute("PRAGMA table_info(pipeline_run);").fetchall()}
    if "run_type" not in columns:
        conn.execute("ALTER TABLE pipeline_run ADD COLUMN run_type TEXT NOT NULL DEFAULT 'BACKFILL';")


def seed_dim_currency(conn: sqlite3.Connection) -> None:
    """Insert or update currency reference rows."""
    sql = """
        INSERT INTO dim_currency (currency_code, currency_name, symbol)
        VALUES (?, ?, ?)
        ON CONFLICT (currency_code) DO UPDATE SET
            currency_name = excluded.currency_name,
            symbol = excluded.symbol;
    """
    conn.executemany(sql, CURRENCY_METADATA)


def get_last_incremental_end_date(conn: sqlite3.Connection) -> str | None:
    """Return the highest end_date from successful INCREMENTAL runs."""
    row = conn.execute(
        """
        SELECT MAX(end_date)
        FROM pipeline_run
        WHERE status = 'SUCCESS'
          AND run_type = 'INCREMENTAL'
          AND end_date IS NOT NULL;
        """
    ).fetchone()
    return row[0] if row and row[0] else None


def resolve_date_window(
    conn: sqlite3.Connection,
    start_date: str = START_DATE,
    end_date: str = END_DATE,
    incremental: bool = INCREMENTAL,
) -> tuple[str, str]:
    """Resolve (start_date, end_date) for fixed backfill or incremental watermark + 1 day."""
    start_dt, end_dt = validate_date_range(start_date, end_date, allow_equal=True)

    if not incremental:
        return start_dt.isoformat(), end_dt.isoformat()

    resolved_end_dt = datetime.now(timezone.utc).date()
    last_inc_end_date = get_last_incremental_end_date(conn)

    if last_inc_end_date is None:
        resolved_start_dt = start_dt
    else:
        next_dt = date.fromisoformat(last_inc_end_date) + timedelta(days=1)
        resolved_start_dt = max(start_dt, next_dt)

    return resolved_start_dt.isoformat(), resolved_end_dt.isoformat()


def _build_retry_session(retries: int = 3, backoff_factor: float = 1.5) -> requests.Session:
    """Create a requests Session configured with retries for transient HTTP/timeout errors."""
    retry_strategy = Retry(
        total=retries,
        connect=retries,
        read=retries,
        status=retries,
        backoff_factor=backoff_factor,
        status_forcelist=RETRY_STATUS_CODES,
        allowed_methods=["GET"],
        raise_on_status=False,
    )
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session = requests.Session()
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session


def fetch_ecb_raw(start_date: str, end_date: str) -> pd.DataFrame:
    """Fetch daily ECB EUR-based reference rates for the 6 non-EUR currencies."""
    start_dt, end_dt = validate_date_range(start_date, end_date, allow_equal=True)

    currency_key = "+".join(NON_EUR_CURRENCIES)
    series_key = f"D.{currency_key}.EUR.SP00.A"
    endpoint = f"{ECB_EXR_BASE_URL}/{series_key}"

    params = {
        "startPeriod": start_dt.isoformat(),
        "endPeriod": end_dt.isoformat(),
        "format": "csvdata",
    }

    with _build_retry_session() as session:
        response = session.get(
            endpoint,
            params=params,
            headers={"Accept": "text/csv"},
            timeout=(10, 60),
        )
    response.raise_for_status()

    if not response.text or not response.text.strip():
        return pd.DataFrame(columns=RAW_COLUMNS)

    try:
        df = pd.read_csv(io.StringIO(response.text))
    except pd.errors.EmptyDataError:
        return pd.DataFrame(columns=RAW_COLUMNS)

    if df.empty:
        return pd.DataFrame(columns=RAW_COLUMNS)

    fetched_at = datetime.now(timezone.utc).isoformat()

    raw_df = pd.DataFrame({
        "rate_date": df["TIME_PERIOD"].astype(str).str.strip(),
        "quote_currency": df["CURRENCY"].astype(str).str.strip(),
        "units_per_eur": pd.to_numeric(df["OBS_VALUE"], errors="raise"),
        "source": "ECB",
        "quote_convention": "units_per_1_eur",
        "fetched_at": fetched_at,
    })

    return raw_df.sort_values(["rate_date", "quote_currency"]).reset_index(drop=True)


def transform_raw_rates(df_raw: pd.DataFrame) -> pd.DataFrame:
    """Validate and normalize raw FX rows once before loading and cross-rate math."""
    if df_raw.empty:
        raise ValueError("Raw FX DataFrame is empty; nothing to transform.")

    cleaned = df_raw.copy()
    cleaned["rate_date"] = pd.to_datetime(
        cleaned["rate_date"], format="%Y-%m-%d", errors="raise"
    ).dt.strftime("%Y-%m-%d")
    cleaned["quote_currency"] = cleaned["quote_currency"].str.strip().str.upper()
    cleaned["source"] = cleaned["source"].str.strip().str.upper()

    if cleaned[["rate_date", "quote_currency", "units_per_eur", "source"]].isna().any().any():
        raise ValueError("Null or NaN values found in raw FX data.")

    if (cleaned["units_per_eur"] <= 0).any():
        raise ValueError("Non-positive FX rate found in raw FX data.")

    return (
        cleaned.drop_duplicates(subset=["rate_date", "quote_currency", "source"], keep="last")
        .sort_values(["rate_date", "quote_currency"])
        .reset_index(drop=True)
    )


def build_cross_rates(df_clean: pd.DataFrame) -> pd.DataFrame:
    """Compute all 42 (7x6) directed cross-currency pairs per date."""
    if df_clean.empty:
        raise ValueError("Cleaned FX DataFrame is empty; cannot compute cross-rates.")

    wide = df_clean.pivot(index="rate_date", columns="quote_currency", values="units_per_eur")
    if "EUR" not in wide.columns:
        wide["EUR"] = 1.0

    missing_cols = [c for c in CURRENCIES if c not in wide.columns]
    if missing_cols:
        raise ValueError(f"Missing expected currencies in cleaned data: {missing_cols}")

    if wide[CURRENCIES].isna().any().any():
        raise ValueError("Found missing or NaN currency rates across dates.")

    loaded_at = datetime.now(timezone.utc).isoformat()
    records = []

    for rate_date, row in wide.iterrows():
        for from_ccy in CURRENCIES:
            from_rate = float(row[from_ccy])
            for to_ccy in CURRENCIES:
                if from_ccy == to_ccy:
                    continue
                to_rate = float(row[to_ccy])
                cross_rate = to_rate / from_rate

                records.append({
                    "rate_date": rate_date,
                    "from_currency": from_ccy,
                    "to_currency": to_ccy,
                    "rate": cross_rate,
                    "conversion_formula": "units_per_eur(to) / units_per_eur(from)",
                    "source": "ECB",
                    "source_raw_rate_date": rate_date,
                    "loaded_at": loaded_at,
                })

    fact_df = pd.DataFrame(records)
    return fact_df.sort_values(["rate_date", "from_currency", "to_currency"]).reset_index(drop=True)


def load_raw_rates(conn: sqlite3.Connection, df_raw: pd.DataFrame) -> int:
    """Idempotently upsert raw FX observations into raw_fx_rate."""
    sql = """
        INSERT INTO raw_fx_rate (
            rate_date, quote_currency, units_per_eur, source, quote_convention, fetched_at
        )
        VALUES (?, ?, ?, ?, ?, ?)
        ON CONFLICT (rate_date, quote_currency, source) DO UPDATE SET
            units_per_eur = excluded.units_per_eur,
            quote_convention = excluded.quote_convention,
            fetched_at = excluded.fetched_at;
    """
    rows = list(
        df_raw[
            ["rate_date", "quote_currency", "units_per_eur", "source", "quote_convention", "fetched_at"]
        ].itertuples(index=False, name=None)
    )
    conn.executemany(sql, rows)
    return len(rows)


def load_fact_rates(conn: sqlite3.Connection, df_fact: pd.DataFrame) -> int:
    """Idempotently upsert 42-pair cross-rates into fact_fx_rate."""
    sql = """
        INSERT INTO fact_fx_rate (
            rate_date, from_currency, to_currency, rate,
            conversion_formula, source, source_raw_rate_date, loaded_at
        )
        VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT (rate_date, from_currency, to_currency, source) DO UPDATE SET
            rate = excluded.rate,
            conversion_formula = excluded.conversion_formula,
            source_raw_rate_date = excluded.source_raw_rate_date,
            loaded_at = excluded.loaded_at;
    """
    rows = list(
        df_fact[
            [
                "rate_date", "from_currency", "to_currency", "rate",
                "conversion_formula", "source", "source_raw_rate_date", "loaded_at"
            ]
        ].itertuples(index=False, name=None)
    )
    conn.executemany(sql, rows)
    return len(rows)


def _finalize_pipeline_run(
    conn: sqlite3.Connection,
    run_id: str,
    start_date: str,
    end_date: str,
    status: str,
    message: str,
    raw_rows_loaded: int = 0,
    fact_rows_loaded: int = 0,
) -> None:
    """Persist terminal run state and row counts in pipeline_run."""
    finished_at = datetime.now(timezone.utc).isoformat()
    conn.execute(
        """
        UPDATE pipeline_run
        SET finished_at = ?,
            start_date = ?,
            end_date = ?,
            status = ?,
            raw_rows_loaded = ?,
            fact_rows_loaded = ?,
            message = ?
        WHERE run_id = ?
        """,
        (
            finished_at,
            start_date,
            end_date,
            status,
            raw_rows_loaded,
            fact_rows_loaded,
            message,
            run_id,
        ),
    )
    conn.commit()


def run_pipeline(
    start_date: str = START_DATE,
    end_date: str = END_DATE,
    db_path: str = DB_PATH,
    incremental: bool = INCREMENTAL,
) -> None:
    """Run fetch, transform, cross-rate calculation, and idempotent SQLite load."""
    run_id = str(uuid.uuid4())
    run_type = "INCREMENTAL" if incremental else "BACKFILL"
    started_at = datetime.now(timezone.utc).isoformat()
    conn = get_connection(db_path)
    effective_start = start_date
    effective_end = end_date

    try:
        init_schema(conn)
        seed_dim_currency(conn)
        effective_start, effective_end = resolve_date_window(
            conn=conn,
            start_date=start_date,
            end_date=end_date,
            incremental=incremental,
        )

        logged_start = (
            effective_end
            if (incremental and effective_start > effective_end)
            else effective_start
        )

        conn.execute(
            """
            INSERT INTO pipeline_run (
                run_id, run_type, started_at, start_date, end_date, status, message
            ) VALUES (?, ?, ?, ?, ?, 'RUNNING', ?)
            """,
            (run_id, run_type, started_at, logged_start, effective_end, f"Pipeline started ({run_type})"),
        )
        conn.commit()

        if incremental and effective_start > effective_end:
            msg = (
                f"Already up to date through {effective_end} "
                f"(next watermark {effective_start}); skipped API call"
            )
            _finalize_pipeline_run(
                conn, run_id, effective_end, effective_end, "SUCCESS", msg
            )
            print(
                f"Run {run_id} ({run_type}) already up to date through {effective_end} "
                f"-> skipped API call, raw_rows=0, fact_rows=0"
            )
            return

        df_raw = fetch_ecb_raw(effective_start, effective_end)
        if df_raw.empty:
            msg = (
                f"No new ECB observations returned for {effective_start} "
                f"to {effective_end} ({run_type})"
            )
            _finalize_pipeline_run(
                conn, run_id, effective_start, effective_end, "SUCCESS", msg
            )
            print(
                f"Run {run_id} ({run_type}, {effective_start} to {effective_end}) "
                f"succeeded with no new rows -> raw_rows=0, fact_rows=0"
            )
            return

        df_clean = transform_raw_rates(df_raw)
        df_fact = build_cross_rates(df_clean)

        raw_count = load_raw_rates(conn, df_clean)
        fact_count = load_fact_rates(conn, df_fact)

        msg = f"Loaded cleaned raw and 42-pair cross-rate tables idempotently ({run_type})"
        _finalize_pipeline_run(
            conn,
            run_id,
            effective_start,
            effective_end,
            "SUCCESS",
            msg,
            raw_rows_loaded=raw_count,
            fact_rows_loaded=fact_count,
        )

        print(
            f"Run {run_id} ({run_type}, {effective_start} to {effective_end}) "
            f"succeeded -> raw_rows={raw_count}, fact_rows={fact_count}"
        )

    except Exception as exc:
        conn.rollback()
        finished_at = datetime.now(timezone.utc).isoformat()
        conn.execute(
            """
            INSERT OR REPLACE INTO pipeline_run (
                run_id, run_type, started_at, finished_at, start_date, end_date,
                status, raw_rows_loaded, fact_rows_loaded, message
            ) VALUES (?, ?, ?, ?, ?, ?, 'FAILED', 0, 0, ?)
            """,
            (run_id, run_type, started_at, finished_at, effective_start, effective_end, str(exc)),
        )
        conn.commit()
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    run_pipeline(
        start_date=START_DATE,
        end_date=END_DATE,
        db_path=DB_PATH,
        incremental=INCREMENTAL,
    )