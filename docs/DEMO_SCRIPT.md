# Demo script: TJX Lakeflow PoV (native SDP + Ops), timed run-of-show

**Length:** ~45 min. **Audience:** Jon, Rakesh, Sandeep, Vijay / Vikrant, EDA engineers.
**Environment:** `stg`, a clean, production-mode copy. The commands assume `export DATABRICKS_CONFIG_PROFILE=<profile>`.

Every pipeline run takes 2–4 minutes, so **the script starts runs early and you present something else while they finish**. Rows marked ▶ start a run, and ⏱ marks the point where you come back to it.

---

## A. Prep (T-60 min → T-10 min)

| When | Do | Why |
|---|---|---|
| T-60 | `databricks bundle deploy -t stg` | Latest code is live |
| T-60 | `databricks bundle run scenario_store_changes -t stg`, then `databricks bundle run native_run -t stg --params sla_override_minutes=100000` | Puts SCD2 history and the 3-digit store 105 in place, and gives lineage time to populate (it lags a few minutes) |
| T-50 | Run `src/ops/impact_analysis.sql` once in the SQL editor (params `catalog`, `env=stg`) and confirm it returns rows | If it's empty, lineage hasn't landed yet. Re-check at T-15 |
| T-15 | **Do NOT add fresh data.** The landing files should be more than 4 h old so the freshness gate fails live in segment 2 | Real staleness, not a simulation |
| T-10 | Open the browser tabs listed below, and open the repo in an IDE | No hunting during the demo |

**Browser tabs, in order:**
1. Jobs & Pipelines → `tjx-pov | run … [stg]`
2. Pipeline `tjx-pov | SDP medallion [stg]` (graph view)
3. Catalog Explorer → `<catalog>.tjx_stg_gold.fct_daily_store_sales` (Lineage tab)
4. SQL editor with `demo_queries.sql` (the queries in section C)
5. Dashboard `TJX PoV - Pipeline Operations [stg]`
6. GitHub repo: `docs/`, `ci/` and `.github/workflows/pr.yml`

**Fallbacks:** dev has already run every scenario (the anomaly is caught and recovered). If a live run is slow, show the dev results instead: same objects, with `tjx_dev_*` in place of `tjx_stg_*`.

---

## B. Run-of-show

| Clock | Min | Segment | TC |
|---|---|---|---|
| 0:00 | 3 | 1. Framing and architecture | — |
| 0:03 | 4 | 2. Stale source stops the run | 1.2 |
| 0:07 | 5 | 3. One pipeline graph ▶ start the incremental run | 1.1 |
| 0:12 | 5 | 4. Data quality: expectations and quarantine | 2.1 |
| 0:17 | 4 | 5. ⏱ Incremental results | 3.2 |
| 0:21 | 6 | 6. ▶ EU FLASH anomaly, and AUTO CDC code while it runs | 2.2, 3.1 |
| 0:27 | 6 | 7. ⏱ Failure caught → audit table → dashboard → ServiceNow | 2.2, 1.4 |
| 0:33 | 5 | 8. ▶ Targeted recovery, and lineage impact while it runs | 1.3, 4.2 |
| 0:38 | 2 | 9. ⏱ Recovery verified | 1.3 |
| 0:40 | 4 | 10. Standards gate and PR-based promotion | 4.1, 4.3 |
| 0:44 | 2 | 11. Environments and RBAC | 4.4 |
| 0:46 | 2 | 12. Wrap-up | — |

---

### 1. Framing (0:00, 3 min)
**Say:**
- "Everything you'll see is SQL, deployed as one bundle into your Unity Catalog. There is no second tool and no extra licence."
- "The data is synthetic TJX-style POS, stores, products and DC receipts, with real defects planted: duplicates, nulls, bad codes and an EU FLASH replay."
- "We'll walk all four pillars in the order the data flows."

**Show:** the architecture diagram in `README.md`.

### 2. Stale source stops the run (0:03, 4 min), TC-1.2
**Run:** `databricks bundle run native_run -t stg`. You can also click *Run now* on tab 1.

**See (about 30 s):**
- The `freshness_gate` task fails with `FRESHNESS GATE FAILED - stale critical source(s): sales (… min old, SLA 240 min)…`.
- `medallion_pipeline` is **Skipped**.

**Say:**
- "This is the Monday-morning FLASH problem. The feed is late, so we stop *before* spending compute or publishing stale numbers, and the on-call gets the failure email."
- "SLAs are a table, not code." Show query **Q1** (the SLA table) and **Q2** (the freshness log).

### 3. One pipeline graph (0:07, 5 min), TC-1.1
▶ **Start this first, then talk:**
```bash
databricks bundle run scenario_append_10k -t stg && \
databricks bundle run native_run -t stg --params sla_override_minutes=100000
```
The second command waits for the run to finish, so start it in its own terminal and keep presenting from the browser.

**Show** tab 2, the graph from the earlier run:
- Bronze → silver → gold across three schemas, in one graph.
- Click `silver.sales_txn` and show that both `fct_daily_store_sales` and `eu_flash_daily_summary` hang off it: built once, used twice.
- Open `src/gold/20_sales_marts.sql`. There is no ref() and no DAG file. "The order comes from the SQL itself."
- Click a table and show its comment and tags. "Engineers can tell what a table is without opening code."

### 4. Data quality (0:12, 5 min), TC-2.1
**Show:**
- `src/native/bronze/sales_txn.sql`: the CONSTRAINT lines. "Each rule is one line next to the table. DROP keeps bad rows out, WARN counts them, FAIL stops the update."
- In the pipeline UI, open `bronze.sales_txn` → **Data quality** tab. The failed-record counts are there per rule.
- **Q3**: quarantine rows grouped by `failed_rules`. "Nothing is silently lost. The source team gets the row, the rule it failed and the file it came from."
- **Q4**: silver has **0** duplicate txn_ids against ~14K duplicates in bronze. "AUTO CDC removed them. We wrote no ROW_NUMBER."
- "Rule of thumb: adding a new rule is one line plus a deploy, under 5 minutes."

### 5. ⏱ Incremental results (0:17, 4 min), TC-3.2
By now the run from segment 3 has finished.

**Q5** compares the last two runs per table: rows written, seconds and refresh technique.

**Say:**
- "Bronze read *only* the 10,000 new rows, not the 2.8 million."
- "The dimensions were NO_OP: nothing changed, so no work was done."
- "The fact table refreshed incrementally. That's `GROUP_AGGREGATE`, and the engine logged why it chose it."
- "There is no watermark code and no truncate-and-reload."

**Be honest:** "At 2.8M rows, fixed start-up time dominates. At TJX's TB scale the gap is much bigger, and we'll measure that on your tables."

### 6. ▶ EU FLASH anomaly (0:21, 6 min), TC-2.2 + TC-3.1
▶ **Start:**
```bash
databricks bundle run scenario_eu_flash_anomaly -t stg && \
databricks bundle run native_run -t stg --params sla_override_minutes=100000
```
**Say:** "We just replayed a TK Maxx EU POS re-transmission: 18,000 extra transactions on yesterday's business day. Every row is individually valid. Only a business rule can catch this."

**While it runs (TC-3.1), show code side by side:**
- `docs/comparisons/handwritten_scd2_dim_store.sql` (25 logic lines: watermark, ROW_NUMBER, MERGE, INSERT) against the 7-line `CREATE FLOW … AUTO CDC … STORED AS SCD TYPE 2` in `src/native/silver/dimensions.sql`.
- "−72% on SCD2 and −63% on dedup. It also handles late and out-of-order data correctly, which the hand-written version doesn't."
- Show the parameters: `${silver_schema}` lets one Gold codebase serve dev, stg, prd .

### 7. ⏱ Failure caught (0:27, 6 min), TC-2.2 + TC-1.4
**See:**
- The job fails. In the pipeline graph, `eu_flash_daily_summary` is **red** and its error names `eu_flash_variance_within_10pct`.
- **Q6**: `dq_eu_flash_variance` shows the latest day at **+44%** with `is_breach = true`. "That's the audit evidence, row by row."
- **Q7**: `eu_flash_daily_summary` still holds the **previous good** numbers. "The refresh was aborted atomically, so leadership never saw +44%. With a test that runs after the build, the bad table would already exist."

**Dashboard (tab 5):**
- *Failures* table: root-cause table plus message, with no code opened. Vijay can triage from here.
- *Average execution time per table* for bottlenecks, and *Run duration trend* with the date filter.
- Page 2: failed records by rule, and the freshness log.

**Q8**: `v_servicenow_incidents.servicenow_payload` is a ready-made incident JSON. "Pull it with the SQL API, or push it with a SQL alert and webhook."

### 8. ▶ Targeted recovery (0:33, 5 min), TC-1.3 + TC-4.2
**Say:** "Ops fixes this without touching code. Block the bad batch, then rerun only what's affected."

**Run Q9** (the INSERT into `blocked_source_files`), then ▶:
```bash
P=<stg native pipeline id>   # databricks bundle summary -t stg
C=<catalog>; G=$C.tjx_stg_gold
databricks api post /api/2.0/pipelines/$P/updates --json "{
 \"full_refresh_selection\": [\"$C.tjx_stg_silver.sales_txn\"],
 \"refresh_selection\": [\"$G.fct_daily_store_sales\",\"$G.dq_eu_flash_variance\",\"$G.eu_flash_daily_summary\",
   \"$G.dq_sales_reconciliation\",\"$G.dq_unique_keys\",\"$G.dq_referential_integrity\"]}"
```
You can also select those tables in the pipeline UI and click **Refresh selection**. "`ci/changed_tables.py` works out 'this table plus everything downstream' for you."

**While it runs (TC-4.2):**
- Tab 3, the Lineage tab: column-level lineage from the CSV feed to Gold, created automatically.
- **Q10**: the `impact_analysis.sql` output. Every table and column fed by `store_nbr`, with paths, **in seconds**. "Your 2025 store-number change took about six months to analyse by hand."
- **Q11**: store 105, the first 3-digit store, is flagged by `store_nbr_2_digit` without breaking the load. Store 5 shows its SCD2 history.

### 9. ⏱ Recovery verified (0:38, 2 min), TC-1.3
- In the pipeline UI for that update, every Bronze table shows **Excluded**: zero re-execution upstream.
- **Q6** again: the latest EU day is back within ±2%. **Q12**: reconciliation balances (bronze − blocked = silver).
- "From failure to fixed in about two and a half minutes of run time."

### 10. Standards gate and PR promotion (0:40, 4 min), TC-4.1 + TC-4.3
In the IDE, delete the `COMMENT` line from `src/gold/30_implied_billing.sql` and run:
```bash
python3 ci/check_standards.py
# x src/gold/30_implied_billing.sql: ... missing COMMENT (>=15 chars) ...   (exit 1)
git checkout src/gold/30_implied_billing.sql
python3 ci/changed_tables.py --catalog <catalog> --env stg src/native/silver/sales_txn.sql
# -> silver.sales_txn + its 5 downstream Gold tables
```
**Show** `.github/workflows/pr.yml`. The PR runs: standards gate → custodian is a real user → deploy to stg → refresh only changed tables + downstream → runtime standards check → comment on the PR. Branch protection blocks the merge on failure, and merging deploys prd.

**Be honest:** "dbt has slim CI built in. Here it's about 100 lines of tooling we hand you, with the same outcome."

### 11. Environments and RBAC (0:44, 2 min), TC-4.4
- `databricks.yml` → `targets`: dev, stg and prd are separate schemas, pipelines and jobs. Prd runs as a service principal, and its code lives in the SP's own folder.
- On tab 1, open **Permissions**: developers have **Can View**, operations have **Can Run**.
- `src/ops/rbac_grants.sql`: developers can write in dev only, and stg/prd write access is explicitly revoked. "This uses your Entra-synced account groups."

### 12. Wrap-up (0:46, 2 min)
**Say:**
- "Four pain points, one platform. Late sources are stopped. Bad data is caught *before* it's published. Loads are incremental by default. Lineage and permissions are automatic and in one place."
- "Next: run the same thing on your `dev_lkhpoc.dbt` tables, at real volume, for the Implied Billing flow."

Leave on `docs/DBT_vs_SDP.md`, section 1.

---

## C. Demo queries (paste into tab 4; replace `<catalog>`)

```sql
-- Q1 freshness SLAs (config, editable)
SELECT * FROM <catalog>.tjx_stg_ops.source_freshness_sla;
-- Q2 freshness log: which source is stale and since when
SELECT checked_at, source_name, status, last_file_arrival, minutes_since_last, sla_minutes
FROM <catalog>.tjx_stg_ops.source_freshness_log ORDER BY checked_at DESC LIMIT 8;
-- Q3 quarantine: actionable failures
SELECT r AS failed_rule, count(*) AS rows_quarantined, any_value(_source_file) AS example_file
FROM <catalog>.tjx_stg_bronze.sales_txn_quarantine LATERAL VIEW explode(failed_rules) x AS r GROUP BY r;
-- Q4 dedup: duplicates in Bronze vs Silver
SELECT (SELECT count(*) - count(DISTINCT txn_id) FROM <catalog>.tjx_stg_bronze.sales_txn) AS bronze_dupes,
       (SELECT count(*) - count(DISTINCT txn_id) FROM <catalog>.tjx_stg_silver.sales_txn) AS silver_dupes;
-- Q5 incremental vs previous run, per table
WITH r AS (SELECT update_id, started_at FROM <catalog>.tjx_stg_ops.v_pipeline_runs
           WHERE pipeline_option = 'native SDP' AND final_state = 'COMPLETED' ORDER BY started_at DESC LIMIT 2)
SELECT regexp_extract(t.table_name, '([^.]+\\.[^.]+)$', 1) AS tbl, r.started_at, t.rows_written, t.duration_s, t.refresh_technique
FROM <catalog>.tjx_stg_ops.v_table_runs t JOIN r USING (update_id)
WHERE t.table_name LIKE '%tjx_stg_%' ORDER BY tbl, r.started_at DESC;
-- Q6 EU FLASH audit (variance vs 7-day average)
SELECT sales_date, net_sales, round(avg_7d_net_sales, 2) AS avg_7d, net_sales_variance_pct, is_breach
FROM <catalog>.tjx_stg_gold.dq_eu_flash_variance ORDER BY sales_date DESC LIMIT 5;
-- Q7 EU FLASH report table: still the last GOOD data
SELECT sales_date, sum(net_sales) AS eu_net_sales FROM <catalog>.tjx_stg_gold.eu_flash_daily_summary
GROUP BY 1 ORDER BY 1 DESC LIMIT 3;
-- Q8 ServiceNow-ready incident
SELECT failed_at, failed_table, servicenow_payload FROM <catalog>.tjx_stg_ops.v_servicenow_incidents
ORDER BY failed_at DESC LIMIT 1;
-- Q9 ops blocks the bad batch (no code change)
INSERT INTO <catalog>.tjx_stg_ops.blocked_source_files
SELECT DISTINCT regexp_extract(_source_file, '^(.*batch=eu_retransmit)', 1),
       'INC0012345 EU FLASH POS re-transmission', current_user(), current_timestamp()
FROM <catalog>.tjx_stg_bronze.sales_txn WHERE _source_file LIKE '%batch=eu_retransmit%';
-- Q10 store_nbr impact analysis: run src/ops/impact_analysis.sql with catalog=<catalog>, env=stg
-- Q11 3-digit store + SCD2 history
SELECT store_nbr, store_name, selling_sqft, valid_from, valid_to, is_current
FROM <catalog>.tjx_stg_gold.dim_store WHERE store_nbr IN (5, 105) ORDER BY store_nbr, valid_from;
-- Q12 reconciliation after recovery
SELECT * FROM <catalog>.tjx_stg_gold.dq_sales_reconciliation;
```

---

## D. Reset so you can run the demo again

```bash
databricks fs rm -r dbfs:/Volumes/<catalog>/tjx_stg_landing/raw/sales --profile <profile>   # removes all POS files
databricks bundle run setup -t stg                                    # regenerates the baseline CSVs
```
```sql
DELETE FROM <catalog>.tjx_stg_ops.blocked_source_files;
```
Then run a full refresh of the stg native pipeline (UI → **Full refresh all**), followed by the T-60 prep steps. Remember that the freshness gate will pass until the new files are more than 4 h old.
