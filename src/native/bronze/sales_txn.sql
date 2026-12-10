-- =============================================================================
-- BRONZE  sales_txn  (+ sales_txn_quarantine)
-- Incremental CSV ingestion with Auto Loader (read_files in STREAM mode): every run processes ONLY
-- files that arrived since the last run (TC-3.2). Schema is enforced; anything that does not fit
-- lands in _rescued_data instead of failing the load.
-- Row-level data-quality rules (TC-2.1) are declared inline as expectations:
--   rows violating a DROP rule are kept out of bronze and routed to sales_txn_quarantine with the
--   list of failed rules, so failures are actionable, not silently lost.
-- =============================================================================
CREATE OR REFRESH STREAMING TABLE ${bronze_schema}.sales_txn (
  CONSTRAINT store_nbr_not_null     EXPECT (store_nbr IS NOT NULL)                     ON VIOLATION DROP ROW,
  CONSTRAINT txn_id_not_null        EXPECT (txn_id IS NOT NULL)                        ON VIOLATION DROP ROW,
  CONSTRAINT txn_status_accepted    EXPECT (txn_status IN ('COMPLETED', 'RETURNED'))  ON VIOLATION DROP ROW,
  CONSTRAINT qty_range_valid        EXPECT (qty BETWEEN 1 AND 100 OR txn_status = 'RETURNED') ON VIOLATION DROP ROW,
  CONSTRAINT store_nbr_2_digit      EXPECT (store_nbr BETWEEN 1 AND 99),
  CONSTRAINT no_rescued_data        EXPECT (_rescued_data IS NULL)
)
COMMENT 'Bronze POS sales transactions from the CSV feed (all banners). Clean rows only; rule violations go to sales_txn_quarantine.'
CLUSTER BY AUTO
TBLPROPERTIES ('tjx.owner' = '${owner_team}', 'tjx.custodian' = '${custodian}', 'tjx.layer' = 'bronze', 'tjx.source' = 'POS CSV feed')
AS SELECT
  txn_id, txn_ts, store_nbr, product_id, qty, unit_price, amount, txn_status, channel,
  load_date, batch,
  _rescued_data,
  _metadata.file_path              AS _source_file,
  _metadata.file_modification_time AS _file_mod_ts,
  current_timestamp()              AS _ingest_ts
FROM STREAM read_files(
  '/Volumes/${catalog}/${landing_schema}/raw/sales',
  format => 'csv', header => true,
  schema => 'txn_id STRING, txn_ts TIMESTAMP, store_nbr INT, product_id INT, qty INT, unit_price DECIMAL(10,2), amount DECIMAL(12,2), txn_status STRING, channel STRING, load_date DATE, batch STRING',
  rescuedDataColumn => '_rescued_data'
);

CREATE OR REFRESH STREAMING TABLE ${bronze_schema}.sales_txn_quarantine
COMMENT 'Quarantine: POS rows that failed a Bronze DROP rule, with the list of rules they failed. Actionable for the source team.'
TBLPROPERTIES ('tjx.owner' = '${owner_team}', 'tjx.custodian' = '${custodian}', 'tjx.layer' = 'bronze')
AS SELECT * FROM (
  SELECT *,
    filter(array(
      CASE WHEN store_nbr IS NULL THEN 'store_nbr_not_null' END,
      CASE WHEN txn_id IS NULL THEN 'txn_id_not_null' END,
      CASE WHEN txn_status IS NULL OR txn_status NOT IN ('COMPLETED', 'RETURNED') THEN 'txn_status_accepted' END,
      CASE WHEN NOT (qty BETWEEN 1 AND 100 OR txn_status = 'RETURNED') OR qty IS NULL THEN 'qty_range_valid' END
    ), x -> x IS NOT NULL) AS failed_rules,
    _metadata.file_path AS _source_file,
    current_timestamp() AS _quarantined_at
  FROM STREAM read_files(
    '/Volumes/${catalog}/${landing_schema}/raw/sales',
    format => 'csv', header => true,
    schema => 'txn_id STRING, txn_ts TIMESTAMP, store_nbr INT, product_id INT, qty INT, unit_price DECIMAL(10,2), amount DECIMAL(12,2), txn_status STRING, channel STRING, load_date DATE, batch STRING'
  )
) WHERE size(failed_rules) > 0;
