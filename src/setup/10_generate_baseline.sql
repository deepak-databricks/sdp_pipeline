-- =============================================================================
-- 10_generate_baseline.sql  -  writes synthetic TJX-style CSV feeds to the landing volume
-- Parameters: :catalog  :env  :days (default 14)  :rows_per_day (default 200000)
--
-- Feeds (one folder each under /Volumes/<catalog>/tjx_<env>_landing/raw/):
--   stores/          60 stores, 4 banners (HomeGoods, Marshalls, TJ Maxx, TK Maxx EU), 2-digit store_nbr
--   products/        500 SKUs
--   sales/           POS transactions, one load_date=YYYY-MM-DD/batch=main folder per day
--   store_receipts/  DC -> store receipts (Implied Billing flavour), one folder per day
--
-- Pre-seeded defects (so the data-quality test cases have something to catch):
--   * ~0.5% duplicate transactions re-sent in a second file  (batch=resend)   -> TC-2.1 unique / dedup
--   * ~0.1% NULL store_nbr                                                     -> TC-2.1 not_null / quarantine
--   * ~0.1% orphan product_id 9999                                             -> TC-2.1 relationships
--   * ~0.1% negative qty on a COMPLETED sale (range rule)                      -> TC-2.2 range rule
--   * ~0.2% lowercase txn_status 'completed'                                   -> TC-2.1 accepted_values
--   * 3 stores with region spelled 'north america' / 'NORTH AMERICA'           -> TC-2.1 accepted_values
--   * ~1% late-arriving transactions (txn_ts 1-3 days before load_date)       -> late data handling
-- =============================================================================
BEGIN
  DECLARE base STRING DEFAULT '/Volumes/' || :catalog || '/tjx_' || :env || '_landing/raw';
  DECLARE n_days INT DEFAULT CAST(coalesce(nullif(:days, ''), '14') AS INT);
  DECLARE n_rows BIGINT DEFAULT CAST(coalesce(nullif(:rows_per_day, ''), '200000') AS BIGINT);
  DECLARE start_d DATE DEFAULT date_sub(current_date(), n_days);
  DECLARE i INT DEFAULT 0;
  DECLARE d DATE;
  DECLARE stmt STRING;

  -- ---------------- stores (master data) ----------------
  CREATE OR REPLACE TEMPORARY VIEW v_stores AS
  SELECT
    CAST(id AS INT) AS store_nbr,
    b.banner_code,
    b.banner_name,
    concat(b.banner_name, ' #', lpad(CAST(id AS STRING), 2, '0')) AS store_name,
    CASE WHEN b.banner_code = 'TKM' THEN element_at(array('GB','DE','PL','IE','AT'), CAST(id % 5 AS INT) + 1) ELSE 'US' END AS country_code,
    CASE WHEN id = 7  THEN 'north america'
         WHEN id = 22 THEN 'north america'
         WHEN id = 35 THEN 'NORTH AMERICA'
         WHEN b.banner_code = 'TKM' THEN 'Europe'
         ELSE 'North America' END AS region,
    date_add(DATE'2012-01-01', CAST(id * 53 AS INT)) AS open_date,
    CAST(20000 + (id % 7) * 2500 AS INT) AS selling_sqft
  FROM range(1, 61) r
  JOIN (SELECT * FROM VALUES (1,15,'HGS','HomeGoods'),(16,30,'MAR','Marshalls'),(31,48,'TJM','TJ Maxx'),(49,60,'TKM','TK Maxx'))
       AS b(lo, hi, banner_code, banner_name)
    ON r.id BETWEEN b.lo AND b.hi;

  SET stmt = "INSERT OVERWRITE DIRECTORY '" || base || "/stores/load_date=" || CAST(start_d AS STRING) ||
             "' USING CSV OPTIONS (header 'true') SELECT * FROM v_stores";
  EXECUTE IMMEDIATE stmt;

  -- ---------------- products (master data) ----------------
  CREATE OR REPLACE TEMPORARY VIEW v_products AS
  SELECT
    CAST(1000 + id AS INT) AS product_id,
    concat('SKU-', lpad(CAST(1000 + id AS STRING), 6, '0')) AS sku,
    element_at(array('Home Decor','Apparel','Beauty','Footwear','Accessories','Kitchen','Kids'), CAST(id % 7 AS INT) + 1) AS department,
    element_at(array('Basics','Designer','Seasonal','Clearance'), CAST(id % 4 AS INT) + 1) AS category,
    CAST(round(3 + (abs(xxhash64(id, 'cost')) % 9000) / 100.0, 2) AS DECIMAL(10,2)) AS unit_cost
  FROM range(0, 500);

  SET stmt = "INSERT OVERWRITE DIRECTORY '" || base || "/products/load_date=" || CAST(start_d AS STRING) ||
             "' USING CSV OPTIONS (header 'true') SELECT * FROM v_products";
  EXECUTE IMMEDIATE stmt;

  -- ---------------- daily feeds ----------------
  WHILE i < n_days DO
    SET d = date_add(start_d, i);

    -- POS sales (main file) with seeded defects
    SET stmt = "CREATE OR REPLACE TEMPORARY VIEW v_sales AS
      SELECT
        concat('T', date_format(DATE'" || CAST(d AS STRING) || "', 'yyyyMMdd'), '-', lpad(CAST(id AS STRING), 7, '0')) AS txn_id,
        date_format(
          CAST(DATE'" || CAST(d AS STRING) || "' AS TIMESTAMP_NTZ)
          - make_interval(0,0,0, CASE WHEN abs(xxhash64(id,'late')) % 100 = 0 THEN 1 + abs(xxhash64(id,'ld')) % 3 ELSE 0 END)
          + make_interval(0,0,0,0, 9 + abs(xxhash64(id,'h')) % 12, abs(xxhash64(id,'m')) % 60, 0), 'yyyy-MM-dd HH:mm:ss') AS txn_ts,
        CASE WHEN abs(xxhash64(id,'ns')) % 1000 = 0 THEN NULL ELSE CAST(1 + abs(xxhash64(id,'s')) % 60 AS INT) END AS store_nbr,
        CASE WHEN abs(xxhash64(id,'op')) % 1000 = 1 THEN 9999 ELSE CAST(1000 + abs(xxhash64(id,'p')) % 500 AS INT) END AS product_id,
        CASE WHEN abs(xxhash64(id,'neg')) % 1000 = 2 THEN -1 * CAST(1 + abs(xxhash64(id,'q')) % 4 AS INT)
             ELSE CAST(1 + abs(xxhash64(id,'q')) % 4 AS INT) END AS qty,
        CAST(round(5 + (abs(xxhash64(id, '" || CAST(d AS STRING) || "', 'pr')) % 19500) / 100.0, 2) AS DECIMAL(10,2)) AS unit_price,
        CASE WHEN abs(xxhash64(id,'st')) % 500 = 3 THEN 'completed'
             WHEN abs(xxhash64(id,'st')) % 25 = 0 THEN 'RETURNED'
             ELSE 'COMPLETED' END AS txn_status,
        element_at(array('POS','POS','POS','SELF_CHECKOUT'), CAST(abs(xxhash64(id,'ch')) % 4 AS INT) + 1) AS channel
      FROM range(0, " || CAST(CAST(n_rows * (0.97 + (abs(xxhash64(d)) % 60) / 1000.0) AS BIGINT) AS STRING) || ")";
    EXECUTE IMMEDIATE stmt;

    SET stmt = "INSERT OVERWRITE DIRECTORY '" || base || "/sales/load_date=" || CAST(d AS STRING) ||
               "/batch=main' USING CSV OPTIONS (header 'true')
               SELECT txn_id, txn_ts, store_nbr, product_id, qty, unit_price,
                      CAST(qty * unit_price AS DECIMAL(12,2)) AS amount, txn_status, channel FROM v_sales";
    EXECUTE IMMEDIATE stmt;

    -- ~0.5% duplicates re-sent by the POS concentrator in a second file
    SET stmt = "INSERT OVERWRITE DIRECTORY '" || base || "/sales/load_date=" || CAST(d AS STRING) ||
               "/batch=resend' USING CSV OPTIONS (header 'true')
               SELECT txn_id, txn_ts, store_nbr, product_id, qty, unit_price,
                      CAST(qty * unit_price AS DECIMAL(12,2)) AS amount, txn_status, channel
               FROM v_sales WHERE abs(xxhash64(txn_id,'dup')) % 200 = 0";
    EXECUTE IMMEDIATE stmt;

    -- DC -> store receipts (Implied Billing flavour)
    SET stmt = "INSERT OVERWRITE DIRECTORY '" || base || "/store_receipts/load_date=" || CAST(d AS STRING) ||
               "' USING CSV OPTIONS (header 'true')
      SELECT
        concat('R', date_format(DATE'" || CAST(d AS STRING) || "', 'yyyyMMdd'), '-', lpad(CAST(id AS STRING), 6, '0')) AS receipt_id,
        concat('PO', lpad(CAST(abs(xxhash64(id,'po')) % 900000 AS STRING), 6, '0')) AS po_nbr,
        CAST(1 + abs(xxhash64(id,'rs')) % 60 AS INT) AS store_nbr,
        element_at(array('DC01-Worcester','DC02-Pittston','DC03-Las Vegas','DC04-Bergheim'), CAST(abs(xxhash64(id,'dc')) % 4 AS INT) + 1) AS dc_id,
        date_sub(DATE'" || CAST(d AS STRING) || "', CAST(2 + abs(xxhash64(id,'tr')) % 5 AS INT)) AS ship_date,
        date_sub(DATE'" || CAST(d AS STRING) || "', CAST(2 + abs(xxhash64(id,'tr')) % 5 AS INT) - 3) AS expected_receipt_date,
        DATE'" || CAST(d AS STRING) || "' AS actual_receipt_date,
        CAST(10 + abs(xxhash64(id,'u')) % 490 AS INT) AS units,
        CAST(round((10 + abs(xxhash64(id,'u')) % 490) * (3 + (abs(xxhash64(id,'c')) % 4000) / 100.0), 2) AS DECIMAL(14,2)) AS extended_cost
      FROM range(0, 5000)";
    EXECUTE IMMEDIATE stmt;

    SET i = i + 1;
  END WHILE;
END;
