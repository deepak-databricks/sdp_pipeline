-- =============================================================================
-- GOLD  dim_store / dim_product  (BI-facing, surrogate keys)
-- Materialized views: refreshed INCREMENTALLY on serverless when the engine can, otherwise fully -
-- the decision and its reason are logged in the event log (planning_information).
-- =============================================================================
CREATE OR REFRESH MATERIALIZED VIEW ${gold_schema}.dim_store (
  CONSTRAINT store_sk_not_null EXPECT (store_sk IS NOT NULL) ON VIOLATION FAIL UPDATE
)
COMMENT 'Gold store dimension (all SCD2 versions) with surrogate key store_sk = hash(store_nbr, valid_from). is_current marks the live row.'
TBLPROPERTIES ('tjx.owner' = '${owner_team}', 'tjx.custodian' = '${custodian}', 'tjx.layer' = 'gold')
AS SELECT
  xxhash64(store_nbr, __START_AT)  AS store_sk,
  store_nbr, banner_code, banner_name, store_name, country_code, region, open_date, selling_sqft,
  __START_AT.load_date              AS valid_from,
  __END_AT.load_date                AS valid_to,
  __END_AT IS NULL                  AS is_current
FROM ${silver_schema}.dim_store;

CREATE OR REFRESH MATERIALIZED VIEW ${gold_schema}.dim_product (
  CONSTRAINT product_sk_not_null EXPECT (product_sk IS NOT NULL) ON VIOLATION FAIL UPDATE
)
COMMENT 'Gold product dimension with surrogate key product_sk.'
TBLPROPERTIES ('tjx.owner' = '${owner_team}', 'tjx.custodian' = '${custodian}', 'tjx.layer' = 'gold')
AS SELECT xxhash64(product_id) AS product_sk, product_id, sku, department, category, unit_cost
FROM ${silver_schema}.dim_product;
