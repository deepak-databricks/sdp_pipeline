-- =============================================================================
-- observability_views.sql  -  TC-1.4 pipeline observability (feeds the Ops AI/BI dashboard)
-- All views read the pipeline event logs that every pipeline publishes to Unity Catalog
-- (event_log_* tables in tjx_<env>_ops). Nobody has to open pipeline code or Talend logs.
-- Parameters: :catalog  :env
-- =============================================================================
BEGIN
  DECLARE ops STRING DEFAULT :catalog || '.tjx_' || :env || '_ops';
  DECLARE union_sql STRING;

  -- unified event log across whichever pipelines exist in this environment 
  SET union_sql = (
    SELECT array_join(collect_list(
      "SELECT '" || CASE table_name
        WHEN 'event_log_native'      THEN 'native SDP'
        ELSE table_name END || "' AS pipeline_option, * FROM " || ops || "." || table_name), ' UNION ALL ')
    FROM IDENTIFIER(:catalog || '.information_schema.tables')
    WHERE table_schema = 'tjx_' || :env || '_ops' AND table_name LIKE 'event\\_log\\_%');
  IF union_sql IS NULL THEN
    SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'No pipeline event logs yet in this environment - run a pipeline first.';
  END IF;
  EXECUTE IMMEDIATE "CREATE OR REPLACE VIEW " || ops || ".v_pipeline_events
    COMMENT 'Union of all PoV pipeline event logs in this environment .'
    AS " || union_sql;

  -- one row per pipeline update (run): status, trigger, duration
  EXECUTE IMMEDIATE "CREATE OR REPLACE VIEW " || ops || ".v_pipeline_runs
    COMMENT 'One row per pipeline update: final state, full refresh or incremental, start, end, duration.'
    AS SELECT pipeline_option, origin.pipeline_name AS pipeline_name, origin.update_id AS update_id,
         min(timestamp) AS started_at, max(timestamp) AS ended_at,
         timestampdiff(SECOND, min(timestamp), max(timestamp)) AS duration_s,
         max_by(details:update_progress.state::string, timestamp) FILTER (WHERE details:update_progress.state IS NOT NULL) AS final_state,
         max(details:create_update.full_refresh::boolean) AS full_refresh,
         max(details:create_update.cause::string) AS cause
       FROM " || ops || ".v_pipeline_events
       GROUP BY ALL";

  -- one row per table (flow) per run: status, duration, rows written, refresh technique
  EXECUTE IMMEDIATE "CREATE OR REPLACE VIEW " || ops || ".v_table_runs
    COMMENT 'One row per table per pipeline update: status, execution seconds, rows written, incremental vs full recompute.'
    AS SELECT pipeline_option, origin.update_id AS update_id, origin.flow_name AS table_name,
         min(timestamp) FILTER (WHERE details:flow_progress.status::string = 'STARTING') AS started_at,
         max(timestamp) AS ended_at,
         timestampdiff(SECOND, min(timestamp) FILTER (WHERE details:flow_progress.status::string = 'STARTING'), max(timestamp)) AS duration_s,
         max_by(details:flow_progress.status::string, timestamp) FILTER (WHERE details:flow_progress.status IS NOT NULL) AS final_status,
         sum(details:flow_progress.metrics.num_output_rows::bigint) AS rows_written,
         max(replace(filter(from_json(details:planning_information.technique_information::string,
               'array<struct<maintenance_type:string,is_chosen:boolean>>'), t -> t.is_chosen)[0].maintenance_type, 'MAINTENANCE_TYPE_', '')) AS refresh_technique,
         max(error.exceptions[0].message) AS error_message
       FROM " || ops || ".v_pipeline_events
       WHERE origin.flow_name IS NOT NULL AND origin.flow_name NOT LIKE 'pipelines.%' AND event_type IN ('flow_progress', 'planning_information')
       GROUP BY ALL";

  -- one row per expectation per table per run: passed / failed records
  EXECUTE IMMEDIATE "CREATE OR REPLACE VIEW " || ops || ".v_data_quality
    COMMENT 'Data-quality results: passed / failed records per expectation per table per pipeline update.'
    AS SELECT pipeline_option, origin.update_id AS update_id, timestamp,
         e.dataset AS table_name, e.name AS expectation, e.passed_records, e.failed_records,
         round(e.passed_records * 100.0 / nullif(e.passed_records + e.failed_records, 0), 3) AS pass_rate_pct
       FROM " || ops || ".v_pipeline_events
       LATERAL VIEW explode(from_json(details:flow_progress.data_quality.expectations::string,
         'array<struct<name:string,dataset:string,passed_records:bigint,failed_records:bigint>>')) x AS e
       WHERE event_type = 'flow_progress' AND details:flow_progress.data_quality.expectations IS NOT NULL";
END;
