-- Hand-written SCD Type 2 for dim_store - the pattern Talend jobs / plain SQL ETL implement today.
-- Shown ONLY for the TC-3.1 line-count comparison; it is not used by the pipeline.
-- Must be run in order, inside one transaction, with a watermark table, every load:

-- 1. stage the latest version of each store from the new files since the last watermark
CREATE OR REPLACE TEMP VIEW stg_store AS
SELECT * FROM (
  SELECT s.*, ROW_NUMBER() OVER (PARTITION BY store_nbr ORDER BY load_date DESC, _file_mod_ts DESC) AS rn
  FROM bronze.stores s
  WHERE s._file_mod_ts > (SELECT last_processed_ts FROM etl.watermarks WHERE table_name = 'dim_store')
) WHERE rn = 1;

-- 2. expire current rows whose tracked attributes changed
MERGE INTO silver.dim_store t
USING stg_store s
ON t.store_nbr = s.store_nbr AND t.is_current = TRUE
WHEN MATCHED AND (
     NOT (t.banner_code  <=> s.banner_code)  OR NOT (t.banner_name  <=> s.banner_name)
  OR NOT (t.store_name   <=> s.store_name)   OR NOT (t.country_code <=> s.country_code)
  OR NOT (t.region       <=> s.region)       OR NOT (t.open_date    <=> s.open_date)
  OR NOT (t.selling_sqft <=> s.selling_sqft))
THEN UPDATE SET t.is_current = FALSE, t.valid_to = s.load_date;

-- 3. insert new versions (new stores + changed stores)
INSERT INTO silver.dim_store
  (store_nbr, banner_code, banner_name, store_name, country_code, region, open_date, selling_sqft,
   load_date, valid_from, valid_to, is_current)
SELECT s.store_nbr, s.banner_code, s.banner_name, s.store_name, s.country_code,
       CASE upper(trim(s.region)) WHEN 'NORTH AMERICA' THEN 'North America' WHEN 'EUROPE' THEN 'Europe' ELSE s.region END,
       s.open_date, s.selling_sqft, s.load_date, s.load_date, NULL, TRUE
FROM stg_store s
LEFT JOIN silver.dim_store t ON t.store_nbr = s.store_nbr AND t.is_current = TRUE
WHERE t.store_nbr IS NULL;

-- 4. advance the watermark
UPDATE etl.watermarks SET last_processed_ts = (SELECT max(_file_mod_ts) FROM stg_store) WHERE table_name = 'dim_store';
-- (+ out-of-order / late versions are NOT handled correctly by this pattern; AUTO CDC handles them via SEQUENCE BY)
