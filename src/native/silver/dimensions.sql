-- =============================================================================
-- SILVER  dim_store (SCD Type 2)  /  dim_product (SCD Type 1)  /  store_receipts
-- One AUTO CDC statement replaces the hand-written SCD2 MERGE (expire-old-row + insert-new-row)
-- that typically takes 40-80 lines of SQL per table in Talend / dbt snapshots.
-- =============================================================================
CREATE TEMPORARY VIEW stores_standardised
COMMENT 'Private view: standardise region capitalisation so North America never splits.'
AS SELECT * EXCEPT (region, _source_file),
  CASE upper(trim(region)) WHEN 'NORTH AMERICA' THEN 'North America' WHEN 'EUROPE' THEN 'Europe' ELSE region END AS region,
  _source_file
FROM STREAM(${bronze_schema}.stores);

CREATE OR REFRESH STREAMING TABLE ${silver_schema}.dim_store (
  CONSTRAINT region_accepted EXPECT (region IN ('North America', 'Europe')) ON VIOLATION FAIL UPDATE
)
COMMENT 'Silver store dimension with full history (SCD Type 2: __START_AT / __END_AT). Current row = __END_AT IS NULL.'
TBLPROPERTIES ('tjx.owner' = '${owner_team}', 'tjx.custodian' = '${custodian}', 'tjx.layer' = 'silver');

CREATE FLOW dim_store_scd2 AS AUTO CDC INTO ${silver_schema}.dim_store
FROM STREAM(stores_standardised)
KEYS (store_nbr)
SEQUENCE BY STRUCT(load_date, _file_mod_ts)
COLUMNS * EXCEPT (_source_file, _file_mod_ts)
STORED AS SCD TYPE 2
TRACK HISTORY ON * EXCEPT (load_date);

CREATE OR REFRESH STREAMING TABLE ${silver_schema}.dim_product (
  CONSTRAINT sku_not_null EXPECT (sku IS NOT NULL)
)
COMMENT 'Silver product dimension, latest attributes only (SCD Type 1).'
TBLPROPERTIES ('tjx.owner' = '${owner_team}', 'tjx.custodian' = '${custodian}', 'tjx.layer' = 'silver');

CREATE FLOW dim_product_scd1 AS AUTO CDC INTO ${silver_schema}.dim_product
FROM STREAM(${bronze_schema}.products)
KEYS (product_id)
SEQUENCE BY STRUCT(load_date, _file_mod_ts)
COLUMNS * EXCEPT (_source_file, _file_mod_ts)
STORED AS SCD TYPE 1;

CREATE OR REFRESH STREAMING TABLE ${silver_schema}.store_receipts (
  CONSTRAINT transit_days_reasonable EXPECT (transit_days BETWEEN 0 AND 30)
)
COMMENT 'Silver DC-to-store receipts with transit-time clock and late-receipt flag (Implied Billing).'
CLUSTER BY AUTO
TBLPROPERTIES ('tjx.owner' = '${owner_team}', 'tjx.custodian' = '${custodian}', 'tjx.layer' = 'silver')
AS SELECT
  receipt_id, po_nbr, store_nbr, dc_id, ship_date, expected_receipt_date, actual_receipt_date, units, extended_cost, load_date,
  datediff(actual_receipt_date, ship_date)              AS transit_days,
  actual_receipt_date > expected_receipt_date           AS is_late_receipt,
  _source_file
FROM STREAM(${bronze_schema}.store_receipts);
