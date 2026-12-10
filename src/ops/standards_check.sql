-- =============================================================================
-- standards_check.sql  -  TC-4.1 enforced documentation & ownership standards (runtime half)
-- Run by CI against the STAGING deployment after the pipeline refresh (the static half -
-- ci/check_standards.py - inspects the code in the pull request).
-- Fails with a precise list of every table that is missing a description or an owner / custodian
-- tag, so the PR cannot merge (branch protection requires this check).
-- Parameters: :catalog  :env
-- =============================================================================
BEGIN
  DECLARE violations STRING;
  SET violations = (
    WITH t AS (
      SELECT table_schema, table_name, comment
      FROM IDENTIFIER(:catalog || '.information_schema.tables')
      WHERE table_schema RLIKE ('^tjx_' || :env || '_(bronze|silver|gold)$')
        AND table_type IN ('STREAMING_TABLE', 'MATERIALIZED_VIEW')
        AND table_name NOT LIKE '\\_\\_%'
    ), tags AS (
      SELECT schema_name, table_name, collect_set(tag_name) AS tag_names
      FROM IDENTIFIER(:catalog || '.information_schema.table_tags')
      GROUP BY ALL
    ), chk AS (
      SELECT t.table_schema || '.' || t.table_name AS tbl,
        filter(array(
          CASE WHEN t.comment IS NULL OR length(trim(t.comment)) < 15 THEN 'missing description' END,
          CASE WHEN NOT array_contains(coalesce(g.tag_names, array()), 'tjx_owner') THEN 'missing tjx_owner tag' END,
          CASE WHEN NOT array_contains(coalesce(g.tag_names, array()), 'tjx_custodian') THEN 'missing tjx_custodian tag' END
        ), x -> x IS NOT NULL) AS problems
      FROM t LEFT JOIN tags g ON g.schema_name = t.table_schema AND g.table_name = t.table_name
    )
    SELECT array_join(collect_list(tbl || ' [' || array_join(problems, ', ') || ']'), '; ')
    FROM chk WHERE size(problems) > 0);

  IF violations IS NOT NULL AND violations <> '' THEN
    SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'STANDARDS CHECK FAILED: ' || violations;
  END IF;
  SELECT 'STANDARDS CHECK PASSED' AS result;
END;
