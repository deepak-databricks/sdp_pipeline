-- =============================================================================
-- GOLD  fct_daily_store_sales  +  EU FLASH
-- Two Gold tables consume the SAME Silver table (single build / multi-consume, TC-1.1).
-- Dependency order is inferred from the SQL - no DAG wiring, no ref() macros.
-- =============================================================================
CREATE OR REFRESH MATERIALIZED VIEW ${gold_schema}.fct_daily_store_sales (
  CONSTRAINT store_resolved   EXPECT (store_sk IS NOT NULL),
  CONSTRAINT product_resolved EXPECT (product_sk IS NOT NULL)
)
COMMENT 'Gold daily sales by store, banner and department - the BI / Power BI sales mart.'
CLUSTER BY (sales_date, banner_code)
TBLPROPERTIES ('tjx.owner' = '${owner_team}', 'tjx.custodian' = '${custodian}', 'tjx.layer' = 'gold')
AS SELECT
  CAST(t.txn_ts AS DATE)                      AS sales_date,
  s.store_sk, t.store_nbr, s.banner_code, s.region, s.country_code,
  p.product_sk, p.department,
  count(*)                                     AS txn_count,
  sum(t.qty)                                   AS units,
  sum(t.amount)                                AS net_sales,
  sum(CASE WHEN t.txn_status = 'RETURNED' THEN t.amount ELSE 0 END) AS returns_amount
FROM ${silver_schema}.sales_txn t
LEFT JOIN ${gold_schema}.dim_store   s ON t.store_nbr = s.store_nbr AND s.is_current
LEFT JOIN ${gold_schema}.dim_product p ON t.product_id = p.product_id
GROUP BY ALL;

-- Business-level anomaly rule (TC-2.2): daily EU sales vs trailing 7-day average.
-- This MV is the row-level AUDIT evidence (every day, its baseline and whether it breached).
CREATE OR REFRESH MATERIALIZED VIEW ${gold_schema}.dq_eu_flash_variance (
  CONSTRAINT full_7_day_baseline EXPECT (baseline_days = 7)
)
COMMENT 'EU FLASH anomaly audit: daily Europe net sales and txn count vs trailing 7-day average; breach = more than 10% deviation. Row-level evidence for every evaluated day.'
TBLPROPERTIES ('tjx.owner' = '${owner_team}', 'tjx.custodian' = '${custodian}', 'tjx.layer' = 'gold', 'tjx.dq_rule' = 'eu_flash_variance_10pct')
AS WITH daily AS (
  -- business day = the POS feed's load_date (late-arriving transactions count on the day they were reported);
  -- today's feed is still open, so only completed business days are evaluated
  SELECT t.load_date AS sales_date, sum(t.amount) AS net_sales, count(*) AS txn_count
  FROM ${silver_schema}.sales_txn t
  JOIN ${silver_schema}.dim_store s ON t.store_nbr = s.store_nbr AND s.__END_AT IS NULL
  WHERE s.region = 'Europe' AND t.load_date < current_date()
  GROUP BY ALL
), w AS (
  SELECT *,
    avg(net_sales) OVER (ORDER BY sales_date ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING) AS avg_7d_net_sales,
    avg(txn_count) OVER (ORDER BY sales_date ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING) AS avg_7d_txn_count,
    count(*)       OVER (ORDER BY sales_date ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING) AS baseline_days
  FROM daily
)
SELECT sales_date, net_sales, txn_count, avg_7d_net_sales, avg_7d_txn_count, baseline_days,
  round((net_sales - avg_7d_net_sales) / avg_7d_net_sales, 4) AS net_sales_variance_pct,
  baseline_days = 7 AND abs((net_sales - avg_7d_net_sales) / avg_7d_net_sales) > 0.10 AS is_breach,
  current_timestamp() AS evaluated_at
FROM w;

-- The EU FLASH report table only materialises if the anomaly rule passes:
-- FAIL UPDATE stops the refresh, so leadership never sees the inflated number.
CREATE OR REFRESH MATERIALIZED VIEW ${gold_schema}.eu_flash_daily_summary (
  CONSTRAINT eu_flash_variance_within_10pct EXPECT (NOT is_breach) ON VIOLATION FAIL UPDATE
)
COMMENT 'EU FLASH daily summary (Monday-morning report) by country and banner. Guarded by the 7-day variance rule - refresh fails rather than publish anomalous numbers.'
TBLPROPERTIES ('tjx.owner' = '${owner_team}', 'tjx.custodian' = '${custodian}', 'tjx.layer' = 'gold', 'tjx.consumer' = 'EU FLASH report')
AS SELECT
  t.load_date AS sales_date, s.country_code, s.banner_code,
  count(*) AS txn_count, sum(t.amount) AS net_sales, sum(t.qty) AS units,
  any_value(v.is_breach) AS is_breach
FROM ${silver_schema}.sales_txn t
JOIN ${silver_schema}.dim_store s ON t.store_nbr = s.store_nbr AND s.__END_AT IS NULL
JOIN ${gold_schema}.dq_eu_flash_variance v ON v.sales_date = t.load_date
WHERE s.region = 'Europe'
GROUP BY ALL;
