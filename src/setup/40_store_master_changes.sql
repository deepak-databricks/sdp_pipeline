-- =============================================================================
-- 40_store_master_changes.sql  -  SCD Type 2 + TC-4.2 store-number change
-- New stores master file for today:
--   * store 5 renamed (relocation)          -> SCD2 history row in silver dim_store
--   * store 12 moved to a new sqft footprint -> SCD2 history row
--   * NEW store 105 (first 3-digit store_nbr) -> breaks the 2-digit store_nbr rule (TC-4.2 impact scenario)
-- Parameters: :catalog  :env
-- =============================================================================
BEGIN
  DECLARE base STRING DEFAULT '/Volumes/' || :catalog || '/tjx_' || :env || '_landing/raw';
  DECLARE stmt STRING;
  SET stmt = "INSERT OVERWRITE DIRECTORY '" || base || "/stores/load_date=" || CAST(current_date() AS STRING) ||
             "' USING CSV OPTIONS (header 'true')
    SELECT * FROM VALUES
      (5,   'HGS', 'HomeGoods', 'HomeGoods #05 (Relocated)', 'US', 'North America', DATE'2012-09-23', 31000),
      (12,  'HGS', 'HomeGoods', 'HomeGoods #12',             'US', 'North America', DATE'2013-10-05', 42000),
      (105, 'TJM', 'TJ Maxx',   'TJ Maxx #105',              'US', 'North America', current_date(),  27500)
    AS t(store_nbr, banner_code, banner_name, store_name, country_code, region, open_date, selling_sqft)";
  EXECUTE IMMEDIATE stmt;
END;
