-- =============================================================================
-- SILVER  sales_txn
-- De-duplication WITHOUT hand-written ROW_NUMBER / MERGE logic: AUTO CDC keeps exactly one row
-- per txn_id (SCD Type 1). Duplicates re-sent in a later file are absorbed automatically, and
-- out-of-order / late-arriving rows are resolved by SEQUENCE BY.
-- Ops can block a bad source batch (ops.blocked_source_files) without a code change.
-- =============================================================================
CREATE TEMPORARY VIEW sales_txn_incoming
COMMENT 'Private view: Bronze sales minus any batch blocked by operations.'
AS SELECT s.*
FROM STREAM(${bronze_schema}.sales_txn) s
LEFT ANTI JOIN ${ops_schema}.blocked_source_files b
  ON startswith(s._source_file, b.source_file);

CREATE OR REFRESH STREAMING TABLE ${silver_schema}.sales_txn (
  CONSTRAINT amount_reconciles EXPECT (amount = qty * unit_price)
)
COMMENT 'Silver POS transactions: one row per txn_id (deduplicated via AUTO CDC SCD1), typed, conformed. Single source for every Gold sales mart.'
CLUSTER BY AUTO
TBLPROPERTIES ('tjx.owner' = '${owner_team}', 'tjx.custodian' = '${custodian}', 'tjx.layer' = 'silver');

CREATE FLOW sales_txn_dedup AS AUTO CDC INTO ${silver_schema}.sales_txn
FROM STREAM(sales_txn_incoming)
KEYS (txn_id)
SEQUENCE BY STRUCT(_file_mod_ts, _source_file)
COLUMNS * EXCEPT (_rescued_data, batch)
STORED AS SCD TYPE 1;
