-- Hand-written de-duplicating incremental load of sales_txn (truncate/insert or watermark + MERGE).
-- Shown ONLY for the TC-3.1 line-count comparison; it is not used by the pipeline.
CREATE OR REPLACE TEMP VIEW stg_sales AS
SELECT * FROM (
  SELECT s.*, ROW_NUMBER() OVER (PARTITION BY txn_id ORDER BY _file_mod_ts DESC, _source_file DESC) AS rn
  FROM bronze.sales_txn s
  WHERE s._file_mod_ts > (SELECT last_processed_ts FROM etl.watermarks WHERE table_name = 'sales_txn')
    AND NOT EXISTS (SELECT 1 FROM ops.blocked_source_files b WHERE startswith(s._source_file, b.source_file))
) WHERE rn = 1;

MERGE INTO silver.sales_txn t
USING stg_sales s
ON t.txn_id = s.txn_id
WHEN MATCHED AND s._file_mod_ts >= t._file_mod_ts THEN UPDATE SET
  t.txn_ts = s.txn_ts, t.store_nbr = s.store_nbr, t.product_id = s.product_id, t.qty = s.qty,
  t.unit_price = s.unit_price, t.amount = s.amount, t.txn_status = s.txn_status, t.channel = s.channel,
  t.load_date = s.load_date, t._source_file = s._source_file, t._file_mod_ts = s._file_mod_ts, t._ingest_ts = s._ingest_ts
WHEN NOT MATCHED THEN INSERT (txn_id, txn_ts, store_nbr, product_id, qty, unit_price, amount, txn_status, channel,
  load_date, _source_file, _file_mod_ts, _ingest_ts)
VALUES (s.txn_id, s.txn_ts, s.store_nbr, s.product_id, s.qty, s.unit_price, s.amount, s.txn_status, s.channel,
  s.load_date, s._source_file, s._file_mod_ts, s._ingest_ts);

UPDATE etl.watermarks SET last_processed_ts = (SELECT max(_file_mod_ts) FROM stg_sales) WHERE table_name = 'sales_txn';
