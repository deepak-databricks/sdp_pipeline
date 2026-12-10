-- =============================================================================
-- 00_create_schemas.sql  -  one-time environment setup (idempotent)
-- Parameters (job/task):  :catalog  (e.g. akashjaiswal)   :env  (dev | stg | prd)
-- Creates the medallion schemas plus landing + ops:
--   tjx_<env>_landing (CSV volume `raw`), tjx_<env>_ops, tjx_<env>_bronze / _silver / _gold
-- =============================================================================
CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalog || '.tjx_' || :env || '_landing')
  COMMENT 'TJX PoV - landing zone. Volume `raw` receives the CSV source feeds (POS sales, stores, products, store receipts).';
CREATE VOLUME IF NOT EXISTS IDENTIFIER(:catalog || '.tjx_' || :env || '_landing.raw')
  COMMENT 'Raw CSV drop zone, one folder per source feed, Hive-style load_date=YYYY-MM-DD partitions.';

CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalog || '.tjx_' || :env || '_ops')
  COMMENT 'TJX PoV - operations: freshness SLAs + checks, pipeline event logs, governance standards.';

CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalog || '.tjx_' || :env || '_bronze')
  COMMENT 'Bronze: raw CSV ingested incrementally with Auto Loader + quarantine.';
CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalog || '.tjx_' || :env || '_silver')
  COMMENT 'Silver: de-duplicated, conformed, SCD1/SCD2 via AUTO CDC.';
CREATE SCHEMA IF NOT EXISTS IDENTIFIER(:catalog || '.tjx_' || :env || '_gold')
  COMMENT 'Gold: BI marts, EU FLASH, Implied Billing, data-quality gates.';


-- ---------------------------------------------------------------------------
-- Ops config tables (config-driven freshness SLAs - TC-1.2)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.tjx_' || :env || '_ops.source_freshness_sla') (
  source_name     STRING  NOT NULL COMMENT 'Logical source feed name (folder under the raw volume)',
  sla_minutes     INT     NOT NULL COMMENT 'Max minutes since the newest file arrived before the feed is STALE',
  is_critical     BOOLEAN NOT NULL COMMENT 'TRUE = a stale feed blocks the pipeline run (fail-fast gate)',
  owner_team      STRING           COMMENT 'Team paged when the feed is stale'
) COMMENT 'Freshness SLA per source feed. Edit rows to change SLAs - no code change needed.';

MERGE INTO IDENTIFIER(:catalog || '.tjx_' || :env || '_ops.source_freshness_sla') t
USING (SELECT * FROM VALUES
        ('sales',          240, TRUE,  'EDA POS Ingestion'),
        ('stores',        10080, FALSE, 'EDA Master Data'),
        ('products',      10080, FALSE, 'EDA Master Data'),
        ('store_receipts', 240, TRUE,  'EDA Allocation (Implied Billing)')
      AS v(source_name, sla_minutes, is_critical, owner_team)) s
ON t.source_name = s.source_name
WHEN NOT MATCHED THEN INSERT *;

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.tjx_' || :env || '_ops.source_freshness_log') (
  checked_at          TIMESTAMP COMMENT 'When the freshness gate ran',
  job_run_id          STRING    COMMENT 'Lakeflow Job run id of the gate',
  source_name         STRING    COMMENT 'Source feed',
  last_file_arrival   TIMESTAMP COMMENT 'Modification time of the newest file in the feed',
  minutes_since_last  BIGINT    COMMENT 'Age of the newest file in minutes',
  sla_minutes         INT       COMMENT 'SLA applied',
  status              STRING    COMMENT 'FRESH | STALE | MISSING',
  is_critical         BOOLEAN   COMMENT 'Whether STALE blocks the run'
) COMMENT 'History of every freshness-gate evaluation (TC-1.2 evidence: which source is stale and when it last loaded).';

CREATE TABLE IF NOT EXISTS IDENTIFIER(:catalog || '.tjx_' || :env || '_ops.blocked_source_files') (
  source_file  STRING    COMMENT 'Full file path (or folder prefix) to exclude from Silver',
  reason       STRING    COMMENT 'Why the batch was blocked (incident / ticket id)',
  blocked_by   STRING    COMMENT 'Who blocked it',
  blocked_at   TIMESTAMP COMMENT 'When'
) COMMENT 'Ops-controlled quarantine of bad source batches (e.g. EU FLASH re-transmission). Silver excludes these files.';
