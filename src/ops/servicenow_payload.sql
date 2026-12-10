-- =============================================================================
-- servicenow_payload.sql  -  TC-1.4 structured failure metadata for ServiceNow
-- Turns the pipeline event log (published to UC) into one JSON incident per failed flow:
-- root cause table, error class + message, pipeline, update id, timestamp.
-- Wire-up options (see docs/RUNBOOK.md): Lakeflow Jobs webhook notification destination ->
-- ServiceNow inbound REST, or a SQL Alert on this query, or ServiceNow pulling this view via
-- the Databricks SQL Statement API.
-- Requires v_pipeline_events (observability_views.sql runs just before it in the native_run job).
-- Parameters: :catalog  :env
-- =============================================================================
CREATE OR REPLACE VIEW IDENTIFIER(:catalog || '.tjx_' || :env || '_ops.v_servicenow_incidents')
COMMENT 'One row per failed pipeline flow in the last 7 days, with a ServiceNow-ready JSON payload.'
AS
WITH ev AS (SELECT * FROM IDENTIFIER(:catalog || '.tjx_' || :env || '_ops.v_pipeline_events'))
SELECT
  timestamp                                   AS failed_at,
  pipeline_option,
  origin.pipeline_name                        AS pipeline_name,
  origin.update_id                            AS update_id,
  origin.flow_name                            AS failed_table,
  error.exceptions[0].class_name              AS error_class,
  coalesce(error.exceptions[0].message, message) AS error_message,
  to_json(named_struct(
    'short_description', concat('[TJX EDA] Pipeline table failed: ', origin.flow_name),
    'description',       coalesce(error.exceptions[0].message, message),
    'category',          'Data Pipeline',
    'impact',            CASE WHEN origin.flow_name RLIKE 'eu_flash|fct_' THEN '2' ELSE '3' END,
    'urgency',           CASE WHEN origin.flow_name RLIKE 'eu_flash' THEN '1' ELSE '2' END,
    'cmdb_ci',           origin.pipeline_name,
    'u_failed_table',    origin.flow_name,
    'u_update_id',       origin.update_id,
    'u_error_class',     error.exceptions[0].class_name,
    'u_failed_at',       CAST(timestamp AS STRING)
  ))                                          AS servicenow_payload
FROM ev
WHERE event_type = 'flow_progress'
  AND details:flow_progress.status::string = 'FAILED'
  AND timestamp >= current_timestamp() - INTERVAL 7 DAYS;

-- Query it:  SELECT failed_at, failed_table, error_class, servicenow_payload FROM tjx_<env>_ops.v_servicenow_incidents ORDER BY failed_at DESC;
