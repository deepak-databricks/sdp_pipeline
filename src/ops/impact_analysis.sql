-- =============================================================================
-- impact_analysis.sql  -  TC-4.2 store-number impact analysis from Unity Catalog lineage
-- "If store_nbr widens from 2 to 3 digits, what breaks?"  Walks the AUTOMATIC column-level
-- lineage (system.access.column_lineage) downstream from the Bronze store_nbr columns and lists
-- every table / column / dashboard / notebook that consumes it - across every team and pipeline.
-- No code is opened; runs in seconds. (Requires system.access schema enabled.)
-- Parameters: :catalog  :env
-- =============================================================================
WITH RECURSIVE edges AS (
  SELECT DISTINCT source_table_full_name AS src_t, source_column_name AS src_c,
                  target_table_full_name AS tgt_t, target_column_name AS tgt_c, entity_type
  FROM system.access.column_lineage
  WHERE source_table_full_name IS NOT NULL AND target_table_full_name IS NOT NULL
    AND event_date >= current_date() - INTERVAL 90 DAYS
),
impact (tbl, col, hops, path) AS (
  SELECT tgt_t, tgt_c, 1, array(src_t || '.' || src_c, tgt_t || '.' || tgt_c)
  FROM edges
  WHERE src_t RLIKE ('^' || :catalog || '\\.tjx_' || :env || '_bronze\\.')   -- every Bronze table
    AND src_c = 'store_nbr'
  UNION ALL
  SELECT e.tgt_t, e.tgt_c, i.hops + 1, array_append(i.path, e.tgt_t || '.' || e.tgt_c)
  FROM impact i JOIN edges e ON e.src_t = i.tbl AND e.src_c = i.col
  WHERE i.hops < 8 AND NOT array_contains(i.path, e.tgt_t || '.' || e.tgt_c)
)
SELECT tbl AS impacted_table, col AS impacted_column, min(hops) AS hops_from_bronze,
       any_value(array_join(path, '  ->  ')) AS example_path
FROM impact
GROUP BY tbl, col
ORDER BY hops_from_bronze, impacted_table, impacted_column;
