-- =============================================================================
-- rbac_grants.sql  -  TC-4.4 RBAC & environment separation (Unity Catalog side)
-- Job/pipeline permissions (who can run / edit) come from databricks.yml `permissions`;
-- data permissions come from these grants. Run once per environment by an admin / catalog owner.
--   developers : write in dev only, READ-ONLY in stg + prd
--   operations : read everything (+ CAN_MANAGE_RUN on prd jobs via the bundle), no code edit
--   readers    : read Gold only
-- Parameters: :catalog  :env  :developers_group  :operations_group  :readers_group
-- =============================================================================
BEGIN
  DECLARE sch STRING;
  DECLARE dev_g STRING DEFAULT '`' || :developers_group || '`';
  DECLARE ops_g STRING DEFAULT '`' || :operations_group || '`';
  DECLARE rdr_g STRING DEFAULT '`' || :readers_group || '`';
  DECLARE cat   STRING DEFAULT '`' || :catalog || '`';

  EXECUTE IMMEDIATE "GRANT USE CATALOG ON CATALOG " || cat || " TO " || dev_g;
  EXECUTE IMMEDIATE "GRANT USE CATALOG ON CATALOG " || cat || " TO " || ops_g;
  EXECUTE IMMEDIATE "GRANT USE CATALOG ON CATALOG " || cat || " TO " || rdr_g;

  FOR s AS SELECT explode(array('landing','ops','bronze','silver','gold')) AS layer DO
    SET sch = cat || '.`tjx_' || :env || '_' || s.layer || '`';
    EXECUTE IMMEDIATE "GRANT USE SCHEMA, SELECT ON SCHEMA " || sch || " TO " || dev_g;
    EXECUTE IMMEDIATE "GRANT USE SCHEMA, SELECT ON SCHEMA " || sch || " TO " || ops_g;
    IF :env = 'dev' THEN
      -- only in dev may developers create / modify objects
      EXECUTE IMMEDIATE "GRANT CREATE TABLE, CREATE MATERIALIZED VIEW, MODIFY ON SCHEMA " || sch || " TO " || dev_g;
    ELSE
      -- belt and braces: make sure no write privilege lingers in stg / prd
      EXECUTE IMMEDIATE "REVOKE CREATE TABLE, CREATE MATERIALIZED VIEW, MODIFY ON SCHEMA " || sch || " FROM " || dev_g;
    END IF;
    IF s.layer = 'gold' THEN
      EXECUTE IMMEDIATE "GRANT USE SCHEMA, SELECT ON SCHEMA " || sch || " TO " || rdr_g;
    END IF;
  END FOR;

  EXECUTE IMMEDIATE "GRANT READ VOLUME ON VOLUME " || cat || ".`tjx_" || :env || "_landing`.raw TO " || ops_g;
  IF :env = 'dev' THEN
    EXECUTE IMMEDIATE "GRANT READ VOLUME, WRITE VOLUME ON VOLUME " || cat || ".`tjx_" || :env || "_landing`.raw TO " || dev_g;
  END IF;
END;
