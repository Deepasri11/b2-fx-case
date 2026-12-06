-- ============================================================================
-- FX Rates Case Study — Validation, Reporting & Walkthrough Queries
-- Database: fx_rates.db (SQLite)
-- ============================================================================


-- ----------------------------------------------------------------------------
-- 1. ROW COUNTS, REFERENCE DATA & PIPELINE AUDIT LOG
-- ----------------------------------------------------------------------------

SELECT COUNT(*) AS raw_rows FROM raw_fx_rate;
SELECT COUNT(*) AS fact_rows FROM fact_fx_rate;
SELECT COUNT(*) AS view_rows FROM v_fx_rate_reporting;
SELECT COUNT(DISTINCT rate_date) AS trading_days FROM fact_fx_rate;

SELECT *
FROM dim_currency
ORDER BY currency_code;

SELECT
    run_id,
    run_type,
    started_at,
    finished_at,
    start_date,
    end_date,
    status,
    raw_rows_loaded,
    fact_rows_loaded,
    message
FROM pipeline_run
ORDER BY started_at DESC;


-- ----------------------------------------------------------------------------
-- 2. PAIR CARDINALITY & IDENTITY ROW CHECKS (42 FACT vs. 49 REPORTING)
-- ----------------------------------------------------------------------------

-- Expect 42 directed cross-pairs per trading day in fact_fx_rate (7 x 6)
SELECT
    rate_date,
    COUNT(*) AS fact_pairs_on_day
FROM fact_fx_rate
GROUP BY rate_date
ORDER BY rate_date ASC
LIMIT 5;

-- Expect 49 pairs per trading day in v_fx_rate_reporting (42 cross-pairs + 7 identity rows)
SELECT
    rate_date,
    COUNT(*) AS view_pairs_on_day
FROM v_fx_rate_reporting
GROUP BY rate_date
ORDER BY rate_date ASC
LIMIT 5;

-- Detailed 49-row breakdown on a single date
SELECT
    rate_date,
    COUNT(*) AS total_reporting_rows,
    SUM(CASE WHEN from_currency = to_currency THEN 1 ELSE 0 END) AS identity_rows,
    SUM(CASE WHEN from_currency != to_currency THEN 1 ELSE 0 END) AS cross_rate_rows
FROM v_fx_rate_reporting
WHERE rate_date = '2026-11-30'
GROUP BY rate_date;

-- Sample cross-rate and same-currency identity rows on one date
SELECT
    rate_date,
    from_currency,
    to_currency,
    rate,
    conversion_formula
FROM v_fx_rate_reporting
WHERE rate_date = '2025-01-02'
  AND from_currency IN ('EUR', 'NOK')
  AND to_currency IN ('EUR', 'NOK')
ORDER BY from_currency ASC, to_currency ASC;


-- ----------------------------------------------------------------------------
-- 3. DATA QUALITY & MATHEMATICAL CONSISTENCY CHECKS
-- ----------------------------------------------------------------------------

-- Check that no non-positive rates or self-pairs exist in fact_fx_rate
SELECT COUNT(*) AS bad_fact_rows
FROM fact_fx_rate
WHERE rate <= 0
   OR from_currency = to_currency;

-- Reciprocal check on a single date for EUR <-> quote pairs: (A->B) * (B->A) ≈ 1.0
SELECT
    a.rate_date,
    a.from_currency,
    a.to_currency,
    ROUND(a.rate, 6) AS ab_rate,
    ROUND(b.rate, 6) AS ba_rate,
    ROUND(a.rate * b.rate, 6) AS product_check,
    ROUND(ABS((a.rate * b.rate) - 1.0), 10) AS reciprocal_err
FROM fact_fx_rate a
JOIN fact_fx_rate b
    ON a.rate_date = b.rate_date
   AND a.from_currency = b.to_currency
   AND a.to_currency = b.from_currency
   AND a.source = b.source
WHERE a.rate_date = '2026-11-30'
  AND a.from_currency = 'EUR'
ORDER BY a.to_currency ASC;

-- Reciprocal check across all currency pairs and trading days
SELECT
    a.rate_date,
    a.from_currency AS ccy_1,
    a.to_currency AS ccy_2,
    a.rate AS rate_1_to_2,
    b.rate AS rate_2_to_1,
    ROUND(a.rate * b.rate, 6) AS product_check,
    ABS((a.rate * b.rate) - 1.0) AS abs_error
FROM fact_fx_rate a
JOIN fact_fx_rate b
    ON a.rate_date = b.rate_date
   AND a.source = b.source
WHERE a.from_currency = b.to_currency
  AND a.to_currency = b.from_currency
  AND a.from_currency < b.from_currency
ORDER BY a.rate_date ASC, a.from_currency ASC, a.to_currency ASC;

-- Triangular consistency check: (EUR -> NOK) * (NOK -> PLN) * (PLN -> EUR) ≈ 1.0
SELECT
    ab.rate_date,
    ab.from_currency,
    ab.to_currency,
    bc.to_currency AS mid_to_currency,
    ROUND(ab.rate * bc.rate * ca.rate, 6) AS triangular_check,
    ABS((ab.rate * bc.rate * ca.rate) - 1.0) AS abs_error
FROM fact_fx_rate ab
JOIN fact_fx_rate bc
    ON ab.rate_date = bc.rate_date
   AND ab.source = bc.source
   AND ab.to_currency = bc.from_currency
JOIN fact_fx_rate ca
    ON ca.rate_date = bc.rate_date
   AND ca.source = bc.source
   AND ca.from_currency = bc.to_currency
   AND ca.to_currency = ab.from_currency
WHERE ab.from_currency = 'EUR'
  AND ab.to_currency = 'NOK'
  AND bc.to_currency = 'PLN'
ORDER BY ab.rate_date ASC;

-- Maximum triangular drift across all trading days
SELECT
    COUNT(*) AS trading_days,
    MAX(ABS((ab.rate * bc.rate * ca.rate) - 1.0)) AS max_abs_error
FROM fact_fx_rate ab
JOIN fact_fx_rate bc
    ON ab.rate_date = bc.rate_date
   AND ab.source = bc.source
   AND ab.to_currency = bc.from_currency
JOIN fact_fx_rate ca
    ON ca.rate_date = bc.rate_date
   AND ca.source = bc.source
   AND ca.from_currency = bc.to_currency
   AND ca.to_currency = ab.from_currency
WHERE ab.from_currency = 'EUR'
  AND ab.to_currency = 'NOK'
  AND bc.to_currency = 'PLN';


-- ----------------------------------------------------------------------------
-- 4. MONTHLY & YEARLY REPORTING AGGREGATIONS
-- ----------------------------------------------------------------------------

-- Monthly EUR -> quote currencies (average, min, max, month-end close)
SELECT
    rate_month,
    from_currency,
    to_currency,
    ROUND(avg_rate, 4) AS avg_rate,
    ROUND(min_rate, 4) AS min_rate,
    ROUND(max_rate, 4) AS max_rate,
    ROUND(month_end_rate, 4) AS month_end_rate,
    trading_days
FROM v_fx_rate_monthly
WHERE from_currency = 'EUR'
  AND to_currency IN ('NOK', 'SEK', 'PLN', 'RON', 'DKK', 'CZK')
ORDER BY rate_month DESC, to_currency ASC
LIMIT 18;

-- Yearly EUR -> quote currencies (average, min, max, year-end close)
SELECT
    rate_year,
    from_currency,
    to_currency,
    ROUND(avg_rate, 4) AS avg_rate,
    ROUND(min_rate, 4) AS min_rate,
    ROUND(max_rate, 4) AS max_rate,
    ROUND(year_end_rate, 4) AS year_end_rate,
    first_trading_date,
    last_trading_date,
    trading_days
FROM v_fx_rate_yearly
WHERE from_currency = 'EUR'
ORDER BY to_currency ASC, rate_year ASC;

-- Non-EUR cross-pair monthly trend (SEK -> NOK)
SELECT
    rate_month,
    from_currency,
    to_currency,
    ROUND(avg_rate, 4) AS avg_rate,
    ROUND(month_end_rate, 4) AS month_end_rate,
    trading_days
FROM v_fx_rate_monthly
WHERE from_currency = 'SEK'
  AND to_currency = 'NOK'
ORDER BY rate_month DESC
LIMIT 12;


-- ----------------------------------------------------------------------------
-- 5. DOWNSTREAM BUSINESS DATASET JOIN EXAMPLE (ILLUSTRATIVE SAMPLE TABLE)
-- ----------------------------------------------------------------------------

-- Inspect sample business table (requires creating debt_claims first for live run)
SELECT *
FROM debt_claims
ORDER BY claim_id ASC;

-- As-of conversion join: picks the latest ECB rate on or before claim_date
-- (handles weekends/holidays via rate_date <= claim_date and supports 1.0 same-currency rows)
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
    FROM debt_claims c
    LEFT JOIN v_fx_rate_reporting fx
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
ORDER BY claim_id ASC;