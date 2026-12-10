-- =============================================================================
-- freshness_gate.sql  -  TC-1.2 Source freshness monitoring & alerting
-- First task of every pipeline job. For every feed in tjx_<env>_ops.source_freshness_sla it finds
-- the newest file in the landing volume, logs the result, and FAILS the task if a critical feed is
-- stale. Because the pipeline task depends on this task, a stale source means:
--   * the pipeline never starts  -> zero compute spent on stale data
--   * the job fails              -> on_failure notification (email / Teams / ServiceNow webhook) fires
-- Parameters: :catalog  :env  :job_run_id  :sla_override_minutes (optional; '' = use table SLAs.
--             Set to e.g. 1 to simulate a delayed feed during the demo)
-- =============================================================================
BEGIN
  DECLARE base       STRING DEFAULT '/Volumes/' || :catalog || '/tjx_' || :env || '_landing/raw';
  DECLARE ops        STRING DEFAULT :catalog || '.tjx_' || :env || '_ops';
  DECLARE override   INT    DEFAULT CAST(nullif(:sla_override_minutes, '') AS INT);
  DECLARE last_ts    TIMESTAMP;
  DECLARE stale_list STRING;
  DECLARE stmt       STRING;

  FOR r AS SELECT source_name, sla_minutes, is_critical FROM IDENTIFIER(ops || '.source_freshness_sla') DO
    BEGIN
      -- folder missing / empty -> treat as MISSING (NULL arrival time)
      DECLARE CONTINUE HANDLER FOR SQLEXCEPTION SET last_ts = NULL;
      SET last_ts = NULL;
      -- binaryFile listing reads only file metadata, never file contents
      SET stmt = "SELECT max(modificationTime) FROM read_files('" || base || "/" || r.source_name || "', format => 'binaryFile')";
      EXECUTE IMMEDIATE stmt INTO last_ts;
    END;

    INSERT INTO IDENTIFIER(ops || '.source_freshness_log')
    SELECT current_timestamp(), :job_run_id, r.source_name, last_ts,
           timestampdiff(MINUTE, last_ts, current_timestamp()),
           coalesce(override, r.sla_minutes),
           CASE WHEN last_ts IS NULL THEN 'MISSING'
                WHEN timestampdiff(MINUTE, last_ts, current_timestamp()) > coalesce(override, r.sla_minutes) THEN 'STALE'
                ELSE 'FRESH' END,
           r.is_critical;
  END FOR;

  -- Summarise this run and fail fast if any CRITICAL feed is stale / missing
  SET stale_list = (
    SELECT array_join(collect_list(
             source_name || ' (last file ' || coalesce(CAST(last_file_arrival AS STRING), 'never') || ', ' ||
             coalesce(CAST(minutes_since_last AS STRING), '?') || ' min old, SLA ' || CAST(sla_minutes AS STRING) || ' min)'), '; ')
    FROM IDENTIFIER(ops || '.source_freshness_log')
    WHERE job_run_id = :job_run_id AND is_critical AND status <> 'FRESH'
      AND checked_at >= current_timestamp() - INTERVAL 10 MINUTES);

  IF stale_list IS NOT NULL AND stale_list <> '' THEN
    SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'FRESHNESS GATE FAILED - stale critical source(s): ' || stale_list ||
      '. Downstream pipeline NOT started (no compute spent on stale data).';
  END IF;
END;
