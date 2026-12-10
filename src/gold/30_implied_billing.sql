-- =============================================================================
-- GOLD  implied_billing_receipts  (Implied Billing flavour of the TJX allocation flow)
-- =============================================================================
CREATE OR REFRESH MATERIALIZED VIEW ${gold_schema}.implied_billing_receipts (
  CONSTRAINT units_reconcile EXPECT (units > 0)
)
COMMENT 'Gold Implied Billing: daily DC-to-store receipts by banner and DC - units, cost, late receipts and average transit days.'
TBLPROPERTIES ('tjx.owner' = '${owner_team}', 'tjx.custodian' = '${custodian}', 'tjx.layer' = 'gold')
AS SELECT
  r.actual_receipt_date AS receipt_date, s.banner_code, r.dc_id,
  count(*)                          AS receipts,
  sum(r.units)                      AS units,
  sum(r.extended_cost)              AS implied_billing_cost,
  count_if(r.is_late_receipt)       AS late_receipts,
  round(avg(r.transit_days), 2)     AS avg_transit_days
FROM ${silver_schema}.store_receipts r
JOIN ${silver_schema}.dim_store s ON r.store_nbr = s.store_nbr AND s.__END_AT IS NULL
GROUP BY ALL;
