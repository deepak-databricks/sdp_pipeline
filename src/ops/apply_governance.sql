-- =============================================================================
-- apply_governance.sql  -  runs after every pipeline refresh (TC-4.1 / TC-4.2)
-- Applies Unity Catalog governed tags to every PoV table so ownership is searchable in
-- Catalog Explorer, system tables, Alation (UC connector) and Power BI lineage:
--   tjx_owner / tjx_custodian / tjx_layer / tjx_env
-- Parameters: :catalog  :env  :owner_team  :custodian
-- =============================================================================
BEGIN
  DECLARE stmt STRING;

  FOR t AS
    SELECT table_schema, table_name, table_type
    FROM IDENTIFIER(:catalog || '.information_schema.tables')
    WHERE table_schema RLIKE ('^tjx_' || :env || '_(bronze|silver|gold)$')
      AND table_type IN ('STREAMING_TABLE', 'MATERIALIZED_VIEW', 'MANAGED')
      AND table_name NOT LIKE '\\_\\_%'
  DO
    SET stmt = "ALTER " ||
      CASE t.table_type WHEN 'STREAMING_TABLE' THEN 'STREAMING TABLE' WHEN 'MATERIALIZED_VIEW' THEN 'MATERIALIZED VIEW' ELSE 'TABLE' END ||
      " " || :catalog || "." || t.table_schema || "." || t.table_name ||
      " SET TAGS ('tjx_owner' = '" || :owner_team || "', 'tjx_custodian' = '" || :custodian ||
      "', 'tjx_layer' = '" || regexp_extract(t.table_schema, '(bronze|silver|gold)$', 1) ||
      "', 'tjx_env' = '" || :env || "')";
    EXECUTE IMMEDIATE stmt;
  END FOR;
END;
