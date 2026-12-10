-- =============================================================================
-- 30_inject_eu_flash_anomaly.sql  -  TC-2.2 Custom anomaly rule (EU FLASH replay)
-- Replays the classic EU FLASH incident: the TK Maxx (Europe) POS concentrator re-transmits
-- a partial day with NEW transaction ids, so EU sales for the latest day are inflated ~45%.
-- Nothing is "wrong" row-by-row (no nulls, no dupes) - only a business-level variance rule
-- (daily EU sales vs trailing 7-day average, +/-10%) can catch it.
-- Parameters: :catalog  :env
-- =============================================================================
BEGIN
  DECLARE base STRING DEFAULT '/Volumes/' || :catalog || '/tjx_' || :env || '_landing/raw';
  DECLARE d DATE;
  DECLARE stmt STRING;
  -- target the most recent COMPLETED business day already in the feed
  SET stmt = "SELECT max(load_date) FROM read_files('" || base || "/sales', format => 'binaryFile') WHERE load_date < current_date()";
  EXECUTE IMMEDIATE stmt INTO d;
  SET stmt = "INSERT OVERWRITE DIRECTORY '" || base || "/sales/load_date=" || CAST(d AS STRING) ||
             "/batch=eu_retransmit' USING CSV OPTIONS (header 'true')
    SELECT concat('TEU', date_format(DATE'" || CAST(d AS STRING) || "','yyyyMMdd'), '-', lpad(CAST(id AS STRING), 6, '0')) AS txn_id,
           date_format(CAST(DATE'" || CAST(d AS STRING) || "' AS TIMESTAMP_NTZ) + make_interval(0,0,0,0, 9 + CAST(id % 12 AS INT), CAST(id % 60 AS INT), 0), 'yyyy-MM-dd HH:mm:ss') AS txn_ts,
           CAST(49 + abs(xxhash64(id,'s')) % 12 AS INT) AS store_nbr,
           CAST(1000 + abs(xxhash64(id,'p')) % 500 AS INT) AS product_id,
           CAST(1 + abs(xxhash64(id,'q')) % 4 AS INT) AS qty,
           CAST(round(5 + (abs(xxhash64(id,'pr')) % 19500) / 100.0, 2) AS DECIMAL(10,2)) AS unit_price,
           CAST((1 + abs(xxhash64(id,'q')) % 4) * round(5 + (abs(xxhash64(id,'pr')) % 19500) / 100.0, 2) AS DECIMAL(12,2)) AS amount,
           'COMPLETED' AS txn_status, 'POS' AS channel
    FROM range(0, 18000)";
  EXECUTE IMMEDIATE stmt;
END;
