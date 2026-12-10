-- =============================================================================
-- 20_append_10k.sql  -  TC-3.2 Incremental loads
-- Drops exactly 10,000 NEW, clean POS transactions into a new folder for today.
-- Auto Loader only picks up this new file -> Bronze/Silver process 10,000 rows, not the full history.
-- Parameters: :catalog  :env
-- =============================================================================
BEGIN
  DECLARE base STRING DEFAULT '/Volumes/' || :catalog || '/tjx_' || :env || '_landing/raw';
  DECLARE tag STRING DEFAULT date_format(current_timestamp(), 'yyyyMMddHHmmss');
  DECLARE stmt STRING;
  SET stmt = "INSERT OVERWRITE DIRECTORY '" || base || "/sales/load_date=" || CAST(current_date() AS STRING) ||
             "/batch=append_" || tag || "' USING CSV OPTIONS (header 'true')
    SELECT concat('TA', '" || tag || "', '-', lpad(CAST(id AS STRING), 5, '0')) AS txn_id,
           date_format(CAST(current_timestamp() AS TIMESTAMP_NTZ) - make_interval(0,0,0,0,0, CAST(id % 600 AS INT), 0), 'yyyy-MM-dd HH:mm:ss') AS txn_ts,
           CAST(1 + abs(xxhash64(id,'s')) % 48 AS INT) AS store_nbr,
           CAST(1000 + abs(xxhash64(id,'p')) % 500 AS INT) AS product_id,
           CAST(1 + abs(xxhash64(id,'q')) % 4 AS INT) AS qty,
           CAST(round(5 + (abs(xxhash64(id,'pr')) % 19500) / 100.0, 2) AS DECIMAL(10,2)) AS unit_price,
           CAST((1 + abs(xxhash64(id,'q')) % 4) * round(5 + (abs(xxhash64(id,'pr')) % 19500) / 100.0, 2) AS DECIMAL(12,2)) AS amount,
           'COMPLETED' AS txn_status, 'POS' AS channel
    FROM range(0, 10000)";
  EXECUTE IMMEDIATE stmt;
END;
