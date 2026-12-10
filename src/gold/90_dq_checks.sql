-- =============================================================================
-- GOLD  data-quality gates that need more than one row (TC-2.1 unique / relationships, TC-2.2 recon + surrogate keys)
-- Each check is a tiny MV with an expectation on the result; results show up in the pipeline UI,
-- the event log and the Ops dashboard like every other rule.
-- =============================================================================
CREATE OR REFRESH MATERIALIZED VIEW ${gold_schema}.dq_sales_reconciliation (
  CONSTRAINT silver_matches_bronze EXPECT (bronze_distinct_txn - blocked_distinct_txn = silver_txn)
)
COMMENT 'Record-count reconciliation source -> Bronze -> Silver: distinct Bronze transactions, minus batches blocked by operations, must equal Silver rows (duplicates removed, nothing lost).'
TBLPROPERTIES ('tjx.owner' = '${owner_team}', 'tjx.custodian' = '${custodian}', 'tjx.layer' = 'gold', 'tjx.dq_rule' = 'reconciliation')
AS WITH b AS (
  SELECT s.txn_id, EXISTS (SELECT 1 FROM ${ops_schema}.blocked_source_files x WHERE startswith(s._source_file, x.source_file)) AS is_blocked
  FROM ${bronze_schema}.sales_txn s
)
SELECT
  count(*)                                             AS bronze_rows,
  count(DISTINCT txn_id)                               AS bronze_distinct_txn,
  count(*) - count(DISTINCT txn_id)                    AS duplicates_removed,
  count(DISTINCT CASE WHEN is_blocked THEN txn_id END) AS blocked_distinct_txn,
  (SELECT count(*) FROM ${silver_schema}.sales_txn)    AS silver_txn,
  current_timestamp()                                  AS checked_at
FROM b;

CREATE OR REFRESH MATERIALIZED VIEW ${gold_schema}.dq_unique_keys (
  CONSTRAINT silver_txn_id_unique EXPECT (duplicate_txn_ids = 0) ON VIOLATION FAIL UPDATE,
  CONSTRAINT store_sk_unique      EXPECT (duplicate_store_sk = 0) ON VIOLATION FAIL UPDATE,
  CONSTRAINT product_sk_unique    EXPECT (duplicate_product_sk = 0) ON VIOLATION FAIL UPDATE
)
COMMENT 'Uniqueness / surrogate-key enforcement: Silver txn_id and Gold store_sk / product_sk must be unique.'
TBLPROPERTIES ('tjx.owner' = '${owner_team}', 'tjx.custodian' = '${custodian}', 'tjx.layer' = 'gold', 'tjx.dq_rule' = 'unique')
AS SELECT
  (SELECT count(*) - count(DISTINCT txn_id)    FROM ${silver_schema}.sales_txn) AS duplicate_txn_ids,
  (SELECT count(*) - count(DISTINCT store_sk)  FROM ${gold_schema}.dim_store)   AS duplicate_store_sk,
  (SELECT count(*) - count(DISTINCT product_sk) FROM ${gold_schema}.dim_product) AS duplicate_product_sk;

CREATE OR REFRESH MATERIALIZED VIEW ${gold_schema}.dq_referential_integrity (
  CONSTRAINT sales_product_exists EXPECT (orphan_product_rows = 0),
  CONSTRAINT sales_store_exists   EXPECT (orphan_store_rows = 0)
)
COMMENT 'Relationships test: every Silver sale must reference a known product and store. Orphan rows are listed in the sample columns.'
TBLPROPERTIES ('tjx.owner' = '${owner_team}', 'tjx.custodian' = '${custodian}', 'tjx.layer' = 'gold', 'tjx.dq_rule' = 'relationships')
AS SELECT
  count_if(p.product_id IS NULL) AS orphan_product_rows,
  count_if(s.store_nbr  IS NULL) AS orphan_store_rows,
  slice(collect_set(CASE WHEN p.product_id IS NULL THEN t.txn_id END), 1, 20) AS sample_orphan_product_txn,
  slice(collect_set(CASE WHEN s.store_nbr  IS NULL THEN t.txn_id END), 1, 20) AS sample_orphan_store_txn
FROM ${silver_schema}.sales_txn t
LEFT JOIN ${silver_schema}.dim_product p ON t.product_id = p.product_id
LEFT JOIN (SELECT DISTINCT store_nbr FROM ${silver_schema}.dim_store) s ON t.store_nbr = s.store_nbr;
