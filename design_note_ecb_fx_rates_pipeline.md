# Design Note: ECB Daily FX Rates Pipeline

## 1. Objective & Scope
This solution implements an end-to-end daily foreign-exchange (FX) data pipeline for **NOK, EUR, SEK, PLN, RON, DKK, and CZK** across `2025-01-01` through `2026-11-30` (and incrementally through the current UTC date). It ingests official daily reference rates, derives all **42 directed cross-currency pairs** (`7 × 6`), persists normalized tables and reporting/aggregation views in SQLite (`fx_rates.db`), and produces validation queries and visual outputs.

---

## 2. Key Architectural Decisions

### A. Data Source & Calendar Semantics
- **Source Choice (`ECB EXR` Data API):** Selected the European Central Bank's public SDMX CSV endpoint (`D.NOK+SEK+PLN+RON+DKK+CZK.EUR.SP00.A`) because it is authoritative, free, requires no API keys, covers all six non-EUR target currencies against a single `EUR` anchor, and returns clean machine-readable CSV payloads.
- **No Synthetic Weekend/Holiday Interpolation:** Only official ECB TARGET publishing dates are stored in `raw_fx_rate` and `fact_fx_rate`. Rather than forward-filling weekends or holidays into the fact table (which can distort trading-day counts and monthly/yearly averages), non-trading dates are handled cleanly at query time via an as-of join (`rate_date <= event_date`).

### B. Layered Storage & Data Modeling (`fx_rates.db`)
- **Database Choice (SQLite):** Chosen for zero-infrastructure portability so any reviewer can clone the repository, run the pipeline locally, and inspect the database immediately without cloud credentials or external services.
- **Core Tables:**
  - `dim_currency`: Reference dimension for the 7 currencies (`currency_code`, `currency_name`, `symbol`), enforced via foreign keys.
  - `raw_fx_rate`: Immutable-grain landing table storing raw ECB `units_per_eur` observations (`rate_date`, `quote_currency`, `source`), providing auditability back to the upstream feed.
  - `fact_fx_rate`: Analytical cross-rate table storing all **42 directed non-identity pairs** (`from_currency != to_currency`) per published date via `rate(from -> to) = units_per_eur(to) / units_per_eur(from)`.
  - `pipeline_run`: Operational audit log tracking `run_id`, `run_type` (`INCREMENTAL` vs. `BACKFILL`), `started_at`, `finished_at`, `start_date`, `end_date`, `status`, row counts, and execution messages.

### C. Views for Usability & Downstream Joins
- **`v_fx_rate_reporting` (49 rows/day):** Combines the `42` cross-rates from `fact_fx_rate` with `7` `1.0` same-currency identity rows (`CROSS JOIN dim_currency`). Storing only the 42 asymmetric pairs avoids redundant storage while exposing a complete `7 × 7` matrix so downstream business tables (e.g., `debt_claims`) can join directly without special-case `CASE WHEN claim_currency = reporting_currency THEN 1.0` logic.
- **`v_fx_rate_monthly` & `v_fx_rate_yearly`:** Compute `avg_rate`, `min_rate`, `max_rate`, `trading_days`, and period-end rates (`month_end_rate`, `year_end_rate` via `ROW_NUMBER() OVER (... ORDER BY rate_date DESC)`) dynamically on top of `fact_fx_rate`, preventing pre-aggregation drift when backfills or corrections occur.

### D. Reliability, Validation & Idempotency
- **Resilient Extraction:** Uses a `requests.Session` configured with `urllib3.Retry` (exponential backoff on `429`, `500`, `502`, `503`, `504`) and explicit `(10s, 60s)` connect/read timeouts.
- **Fail-Fast Quality Gates:** Validates ISO date formatting, currency codes, non-null keys, positive rates (`rate > 0`), and completeness across all 7 currencies before loading. Reciprocal (`(A->B) * (B->A) ≈ 1.0`) and triangular (`EUR -> NOK -> PLN -> EUR ≈ 1.0`) checks are verified in `Validation_queries/validations.sql`.
- **Idempotency & Incremental Watermarks:** Unique constraints paired with `INSERT ... ON CONFLICT ... DO UPDATE` ensure re-runs update existing records cleanly without duplicates, while `conn.rollback()` prevents partial writes on failure. `INCREMENTAL` mode advances from `MAX(end_date) + 1 day` of prior successful incremental runs (exiting as a no-op if already caught up), separate from explicit `BACKFILL` windows.

---

## 3. Trade-offs & Production Evolution

| Area | Current Case-Study Choice | Trade-off | Production Evolution |
|---|---|---|---|
| **Storage Engine** | Local SQLite (`fx_rates.db`) | Zero setup and easy sharing, but single-writer concurrency and limited scale. | Migrate to a cloud warehouse (e.g., Snowflake, BigQuery, or PostgreSQL) partitioned by `rate_date`. |
| **Aggregations** | Standard SQL views (`v_fx_rate_monthly`, `v_fx_rate_yearly`) | Always consistent with `fact_fx_rate` with zero sync overhead, though recomputed on read. | Materialize monthly/yearly tables incrementally if query concurrency or history grows large. |
| **Execution Interface** | Top-level config constants (`INCREMENTAL`, `START_DATE`, `END_DATE`) | Simple and transparent to inspect in a single script without extra CLI boilerplate. | Add `argparse` CLI flags (`--mode`, `--start-date`, `--end-date`) and schedule daily via Airflow/Prefect/cron. |
| **Triangulation Anchor** | Single `EUR` base from ECB | Eliminates cross-source bid/ask spread discrepancies, but relies on ECB publishing schedules. | Support secondary central bank sources (e.g., Norges Bank, Riksbank) prioritized by `source` precedence. |