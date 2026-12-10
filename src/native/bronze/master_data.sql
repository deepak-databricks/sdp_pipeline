-- =============================================================================
-- BRONZE  stores / products  (master data CSV feeds)
-- accepted_values on region is a WARN rule here: the violation is counted and surfaced in the
-- pipeline UI + event log, and Silver standardises the value - so 'north america' never splits
-- the North America totals in Gold (TC-2.1).
-- =============================================================================
CREATE OR REFRESH STREAMING TABLE ${bronze_schema}.stores (
  CONSTRAINT store_nbr_not_null  EXPECT (store_nbr IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT region_accepted     EXPECT (region IN ('North America', 'Europe')),
  CONSTRAINT banner_accepted     EXPECT (banner_code IN ('HGS', 'MAR', 'TJM', 'TKM')),
  CONSTRAINT store_nbr_2_digit   EXPECT (store_nbr BETWEEN 1 AND 99)
)
COMMENT 'Bronze store master (one file per load_date). Feeds the SCD Type 2 store dimension.'
TBLPROPERTIES ('tjx.owner' = '${owner_team}', 'tjx.custodian' = '${custodian}', 'tjx.layer' = 'bronze', 'tjx.source' = 'Store master CSV')
AS SELECT *, _metadata.file_path AS _source_file, _metadata.file_modification_time AS _file_mod_ts
FROM STREAM read_files(
  '/Volumes/${catalog}/${landing_schema}/raw/stores',
  format => 'csv', header => true,
  schema => 'store_nbr INT, banner_code STRING, banner_name STRING, store_name STRING, country_code STRING, region STRING, open_date DATE, selling_sqft INT, load_date DATE'
);

CREATE OR REFRESH STREAMING TABLE ${bronze_schema}.products (
  CONSTRAINT product_id_not_null EXPECT (product_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT unit_cost_positive  EXPECT (unit_cost > 0)
)
COMMENT 'Bronze product / SKU master. Feeds the SCD Type 1 product dimension.'
TBLPROPERTIES ('tjx.owner' = '${owner_team}', 'tjx.custodian' = '${custodian}', 'tjx.layer' = 'bronze', 'tjx.source' = 'Product master CSV')
AS SELECT *, _metadata.file_path AS _source_file, _metadata.file_modification_time AS _file_mod_ts
FROM STREAM read_files(
  '/Volumes/${catalog}/${landing_schema}/raw/products',
  format => 'csv', header => true,
  schema => 'product_id INT, sku STRING, department STRING, category STRING, unit_cost DECIMAL(10,2), load_date DATE'
);

CREATE OR REFRESH STREAMING TABLE ${bronze_schema}.store_receipts (
  CONSTRAINT receipt_id_not_null   EXPECT (receipt_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT ship_before_receipt   EXPECT (ship_date <= actual_receipt_date) ON VIOLATION DROP ROW,
  CONSTRAINT units_positive        EXPECT (units > 0)
)
COMMENT 'Bronze DC-to-store receipts (Implied Billing source).'
CLUSTER BY AUTO
TBLPROPERTIES ('tjx.owner' = '${owner_team}', 'tjx.custodian' = '${custodian}', 'tjx.layer' = 'bronze', 'tjx.source' = 'Store receipts CSV')
AS SELECT *, _metadata.file_path AS _source_file, _metadata.file_modification_time AS _file_mod_ts
FROM STREAM read_files(
  '/Volumes/${catalog}/${landing_schema}/raw/store_receipts',
  format => 'csv', header => true,
  schema => 'receipt_id STRING, po_nbr STRING, store_nbr INT, dc_id STRING, ship_date DATE, expected_receipt_date DATE, actual_receipt_date DATE, units INT, extended_cost DECIMAL(14,2), load_date DATE'
);
