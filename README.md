# ECB FX Rates Pipeline

## Overview

This project fetches daily EUR reference rates from the European Central Bank (ECB) Data API (`EXR`) for NOK, SEK, PLN, RON, DKK and CZK. It stores the source observations and derived directed cross-rates in SQLite (`fx_rates.db`) for all seven currencies: NOK, EUR, SEK, PLN, RON, DKK and CZK. The pipeline also exposes reporting and time-aggregation views, while a companion script generates five charts from those views.

Only dates published by the ECB are stored; weekends and ECB holidays are not interpolated. The database and sample portfolio queries are for demonstration and use no client data.

## Project Structure

| File or folder | Purpose |
|---|---|
| `fx_pipeline.py` | Fetches ECB observations, validates and transforms them, initializes the schema and views, loads raw and cross-rate data, and audits each run. |
| `plot_fx_rates.py` | Reads the reporting, monthly and yearly views and saves five charts. |
| `fx_rates.sqbpro` | DB Browser for SQLite project file pointing to `fx_rates.db`, with saved SQL tabs for setup and walkthrough queries. |
| `Validation_queries/validations.sql` | SQL validation, aggregation, consistency, pipeline audit, and downstream join queries. |
| `design_note_ecb_fx_rates_pipeline.md` | Design rationale, data and calendar assumptions, reliability choices, trade-offs, and possible production evolution. |
| `requirements.txt` | Pinned Python dependencies for the pipeline and charting scripts. |
| `fx_rates.db` | SQLite database containing source observations, calculated rates, reference currencies, run history, and views. Created automatically if it does not exist. |
| `charts/` | Output folder for the five generated PNG charts. Created automatically if needed. |

The saved project also includes setup SQL for an illustrative `debt_claims` table, with claim currency, reporting currency, claim date and local amount. It is a demo business table, separate from the ECB pipeline tables.

## Setup & Execution

Run commands from the project root in PowerShell:

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
```

If PowerShell prevents environment activation, call the environment's Python directly instead:

```powershell
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
```

In `fx_pipeline.py`, configure these constants near the top of the file:

```python
START_DATE = "2025-01-01"
END_DATE = "2026-11-30"
INCREMENTAL = True
DB_PATH = "fx_rates.db"
```

Use dates in `YYYY-MM-DD` format. `DB_PATH` is relative to the current working directory unless an absolute path is supplied.

Run the pipeline:

```powershell
python fx_pipeline.py
```

- **Incremental mode (`INCREMENTAL = True`)**: On the first run, fetches from `START_DATE` through the current UTC date. Later successful incremental runs resume from the day after the last successful incremental run's `end_date`, through the current UTC date. In this mode, `END_DATE` is not used as the fetch end date.
- **Backfill mode (`INCREMENTAL = False`)**: Fetches the inclusive configured range from `START_DATE` through `END_DATE`. Use this for a fixed historical load or to rerun a selected date range. Upserts make reruns safe.

Generate the five charts after the database has data:

```powershell
python plot_fx_rates.py
```

The script writes:

1. `charts/eur_to_quote_rates.png` — daily EUR rates for the six quoted currencies.
2. `charts/indexed_performance_base100.png` — indexed movement for five selected pairs.
3. `charts/latest_cross_rate_heatmap.png` — latest 7 × 7 reporting matrix.
4. `charts/monthly_eur_averages.png` — monthly averages and min–max ranges.
5. `charts/yearly_eur_comparison.png` — yearly average EUR rates.

To explore the database interactively, open `fx_rates.sqbpro` in DB Browser for SQLite. It is configured to open `fx_rates.db` using a relative path, so open the project from the workspace where the database is located.

## Data Model & Pipeline Flow

The pipeline initializes the schema and seeds `dim_currency`, then requests daily observations for the six non-EUR currencies from the ECB `EXR` API. It validates and normalizes the source rows, stores them in `raw_fx_rate`, derives cross-rates, and writes the results to `fact_fx_rate`. Transient HTTP status errors (429 and common 5xx gateway/server responses) are retried with backoff; request connect/read timeouts are configured.

| Table or view | Purpose |
|---|---|
| `dim_currency` | Reference list of the seven supported currencies and display metadata. |
| `raw_fx_rate` | ECB source observations: units of a quote currency per 1 EUR, with date, source and fetch metadata. |
| `fact_fx_rate` | 42 non-identity directed rates per published date. |
| `pipeline_run` | Run type, time window, status, row counts and message for each execution. |
| `v_fx_rate_reporting` | Reporting matrix with 49 rows per complete published date: 42 fact cross-rates plus seven 1.0 identity rates. |
| `v_fx_rate_monthly` | Monthly average, minimum, maximum, last available rate, trading-day count and date bounds per fact pair. |
| `v_fx_rate_yearly` | The corresponding yearly metrics per fact pair. |

For each date, EUR is treated as `units_per_eur = 1.0`. The pipeline computes every ordered pair of different currencies:

```text
rate(from -> to) = units_per_eur(to) / units_per_eur(from)
```

There are `7 × 6 = 42` such pairs; same-currency pairs are intentionally excluded from `fact_fx_rate` and supplied as `1.0` identity rows in `v_fx_rate_reporting`. Unique constraints and `INSERT ... ON CONFLICT ... DO UPDATE` upserts make repeated loads idempotent: existing keys are updated rather than duplicated.

## Validating Outputs & Downstream Usage

Open `fx_rates.db` in a SQLite client and execute `Validation_queries/validations.sql`. Alternatively, if the SQLite command-line tool is installed, run this from the project root:

```powershell
sqlite3 fx_rates.db ".read Validation_queries/validations.sql"
```

The validation script reports raw, fact and reporting-view counts; checks that fact rows contain no non-positive rates or self-pairs; compares fact and reporting pair counts per date; inspects reciprocal and triangular consistency; queries monthly and yearly views; and lists the `pipeline_run` audit records. For each complete date, expect 42 rows in `fact_fx_rate` and 49 in `v_fx_rate_reporting`. Reciprocal products and triangular paths should be approximately 1.0, subject to floating-point precision.

The final section of `Validation_queries/validations.sql` demonstrates converting claims into their requested reporting currencies using an as-of join. Before running that section, create and seed `debt_claims` by executing the setup SQL saved in the `SQL 1` tab of `fx_rates.sqbpro`. The table references `dim_currency`, so run the pipeline first to initialize and seed the database.

Inspect monthly and yearly metrics from the aggregation views. For example:

```sql
SELECT rate_month, from_currency, to_currency, avg_rate, min_rate,
       max_rate, month_end_rate, trading_days
FROM v_fx_rate_monthly
WHERE from_currency = 'EUR' AND to_currency = 'NOK'
ORDER BY rate_month;

SELECT rate_year, from_currency, to_currency, avg_rate, min_rate,
       max_rate, year_end_rate, trading_days
FROM v_fx_rate_yearly
WHERE from_currency = 'EUR' AND to_currency = 'NOK'
ORDER BY rate_year;
```

The claims query matches `claim_currency` to `reporting_currency` and chooses the latest ECB rate on or before `claim_date`. Its core pattern is:

```sql
WITH matched_fx AS (
    SELECT
        c.claim_id,
        c.market_code,
        c.claim_date,
        c.claim_currency,
        c.reporting_currency,
        c.local_amount,
        fx.rate_date AS fx_rate_date,
        fx.rate AS fx_rate,
        ROW_NUMBER() OVER (
            PARTITION BY c.claim_id
            ORDER BY fx.rate_date DESC
        ) AS rn
    FROM debt_claims AS c
    LEFT JOIN v_fx_rate_reporting AS fx
        ON fx.from_currency = c.claim_currency
       AND fx.to_currency = c.reporting_currency
       AND fx.source = 'ECB'
       AND fx.rate_date <= c.claim_date
)
SELECT
    claim_id,
    market_code,
    claim_date,
    fx_rate_date,
    claim_currency,
    reporting_currency,
    local_amount,
    ROUND(fx_rate, 6) AS fx_rate,
    ROUND(local_amount * fx_rate, 2) AS converted_amount
FROM matched_fx
WHERE rn = 1
ORDER BY claim_id;
```

This supports different reporting currencies, uses the `1.0` identity row when claim and reporting currencies match, and carries the latest published rate over weekends or ECB holidays without creating synthetic rate dates. The output includes `fx_rate_date` for traceability. The `LEFT JOIN` retains claims with no prior rate; check for a `NULL` `fx_rate_date` before using the converted amount.
