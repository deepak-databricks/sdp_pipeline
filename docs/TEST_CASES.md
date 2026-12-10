# Test-case demo script and validation evidence

Each test case from the *TJX Generic PoV Framework* below has:
- the **demo steps** to run in your workspace
- the **success criteria** from the framework
- the **evidence** from our validation run on 2026-12-09

The validation ran on an Azure Databricks workspace, serverless, with catalog `akashjaiswal`, env `dev`, and 2.8M POS rows over 14 days. Commands assume `export DATABRICKS_CONFIG_PROFILE=<profile>` and the dev target. Pipeline ids are in `databricks bundle summary`.

Legend: ✅ met · ⚠️ partially met / caveat · 🔧 configured, not executed in our validation

---

## Pillar 1: Pipeline stability & observability

### TC-1.1 Modular medallion pipeline ✅
**Steps:**
1. `databricks bundle run setup`, then `databricks bundle run native_run`.
2. Open the pipeline graph *SDP medallion*.

**What to show:**
- One graph spans Bronze, Silver and Gold across 3 schemas. Its order is **inferred from the SQL**; there is no DAG wiring.
- `gold.fct_daily_store_sales` and `gold.eu_flash_daily_summary` both read **the same** `silver.sales_txn`.
- If a Bronze table fails, nothing downstream runs, and the update fails with an alert.

| Criterion | Evidence |
|---|---|
| End-to-end < 15 min, no manual steps | Full refresh of all 3 layers: **162 s** (2.80M rows in). Scheduled incremental run: **114 s**. The whole job (gate → pipeline → governance → standards): **176 s** |
| Correct row counts | Bronze 2,802,564 · quarantine 11,637 · Silver 2,788,613 (13,951 duplicates removed) · `dq_sales_reconciliation` expectation **passes** |
| Silver waits for Bronze, Gold waits for Silver | Event log `flow_progress` timestamps: every Gold flow starts after its Silver inputs complete. In the failure run, the gold table `eu_flash_daily_summary` failed and nothing downstream of it was published |
| Two Gold tables reuse one Silver | `fct_daily_store_sales` and `eu_flash_daily_summary` → `silver.sales_txn` (UC lineage shows both edges) |
| Engineer understands tables from docs alone | Every table carries a `COMMENT`, plus `tjx_owner` / `tjx_custodian` / `tjx_layer` tags (enforced, TC-4.1) |

### TC-1.2 Source freshness monitoring & alerting ✅
**Steps:**
1. Leave the landing data alone for more than 4 h (or run with `--params sla_override_minutes=1`).
2. `databricks bundle run native_run`.

**Evidence (real, not simulated: the data was 12 h old on the morning run):**
```
FRESHNESS GATE FAILED - stale critical source(s):
  store_receipts (last file 2026-12-08 21:03:49, 734 min old, SLA 240 min);
  sales (last file 2026-12-08 21:03:46, 734 min old, SLA 240 min).
  Downstream pipeline NOT started (no compute spent on stale data).
```
| Criterion | Evidence |
|---|---|
| Detects violation without manual inspection | `freshness_gate.sql` reads the SLA table (`ops.source_freshness_sla`). SLAs can be changed without a deploy |
| Downstream does not run on stale data | Job task `medallion_pipeline` = **SKIPPED** (upstream failed) |
| Alert within 2 min | The gate task finishes in 22–40 s. The job's `on_failure` email fires on completion (ServiceNow webhook optional) |
| No compute spent | The pipeline never starts. Only ~25 s of SQL-warehouse time is used for the metadata-only listing (`binaryFile`) |
| Which source is stale and when it last loaded | `ops.source_freshness_log` has one row per source per run (source, last arrival, minutes old, SLA, status) and is on the dashboard |

### TC-1.3 Targeted recovery (partial rerun) ✅
**Steps** (continuing from the TC-2.2 failure; a broken-SQL variant follows):
1. The pipeline fails on `gold.eu_flash_daily_summary`. The failed node is red in the graph, and the error names the violated rule.
2. Ops blocks the bad batch **without a code change**:
   `INSERT INTO tjx_dev_ops.blocked_source_files VALUES ('/Volumes/<catalog>/tjx_dev_landing/raw/sales/load_date=…/batch=eu_retransmit', 'INC0012345 …', current_user(), current_timestamp())`
3. Refresh **only** Silver sales and its downstream Gold tables:
   ```bash
   databricks api post /api/2.0/pipelines/<native_pipeline_id>/updates --json '{
     "full_refresh_selection": ["<catalog>.tjx_dev_silver.sales_txn"],
     "refresh_selection": ["<catalog>.tjx_dev_gold.fct_daily_store_sales","<catalog>.tjx_dev_gold.dq_eu_flash_variance",
       "<catalog>.tjx_dev_gold.eu_flash_daily_summary","<catalog>.tjx_dev_gold.dq_sales_reconciliation",
       "<catalog>.tjx_dev_gold.dq_unique_keys","<catalog>.tjx_dev_gold.dq_referential_integrity"]}'
   ```
   You can also use the pipeline UI (**Select tables for refresh**), or the CI helper `python3 ci/changed_tables.py`, which computes the downstream set automatically.

| Criterion | Evidence |
|---|---|
| Failed node identifiable < 60 s | The event log records the `flow_progress FAILED` event at failure time. The graph highlights the table, and `v_servicenow_incidents` holds the JSON payload |
| Only failed table + dependents re-run | In update `e4f6474c`, all 5 Bronze tables, `dim_*`, `store_receipts` and `implied_billing_receipts` are **EXCLUDED**. Only `silver.sales_txn` plus 6 Gold tables ran |
| Recovery < 10 min | Targeted recovery update: **140 s**. EU 2026-12-07 variance went from +44.1% to −1.2%, and `eu_flash_daily_summary` was republished |
| Zero unnecessary upstream re-execution | Bronze shows `EXCLUDED` and 0 rows read in that update |

**Broken-SQL variant (TC-1.3 step 1 as written in the framework):**
1. Edit `src/native/silver/dimensions.sql` and reference a non-existent column in `store_receipts`.
2. `databricks bundle deploy && databricks bundle run native_run`. The update fails on `silver.store_receipts`. Gold tables that depend on it are not refreshed, and the unrelated sales tables still complete.
3. Fix the column, redeploy, and refresh the selection `["<catalog>.tjx_dev_silver.store_receipts","<catalog>.tjx_dev_gold.implied_billing_receipts"]`.

### TC-1.4 Pipeline observability dashboard ✅
**Steps:**
1. Run `databricks bundle run native_run`. Its last two tasks refresh the observability and ServiceNow views on every run.
2. Open **TJX PoV - Pipeline Operations [dev]**. It has two pages: *Pipeline operations* and *Data quality & freshness*, with a date-range filter.

| Criterion | Evidence |
|---|---|
| Root cause without opening code or Talend | The *Failures* table shows failed table, error class and message, e.g. `EXPECTATION_VIOLATION … eu_flash_variance_within_10pct` |
| Execution-time trends filterable by date | *Run duration trend*, *Average execution time per table* and *Table-level runs* (incremental vs full recompute), all with a date filter |
| Structured failure metadata for ServiceNow | `tjx_<env>_ops.v_servicenow_incidents.servicenow_payload` is ServiceNow-shaped JSON (short_description, impact, urgency, cmdb_ci, failed table, update id). It can be pulled via the SQL Statement API or pushed via a SQL alert webhook |
| Replaces ≥ 50% of manual log checks | *To be confirmed by Vijay / Vikrant* |

---

## Pillar 2: Data quality enforcement

### TC-2.1 Built-in data-quality test suite ✅
Rules are declared **inline** with each table (`CONSTRAINT … EXPECT … [ON VIOLATION DROP ROW | FAIL UPDATE]`). They need no custom test code, and their results are recorded automatically in the event log, the dashboard and the pipeline UI.

| Test type | Where | Result in validation |
|---|---|---|
| not_null | `bronze.sales_txn.store_nbr_not_null` (DROP → quarantine) | 3,083 rows quarantined |
| unique | AUTO CDC on `txn_id` (dedup) + `gold.dq_unique_keys` (FAIL) | 13,951 duplicates removed. Silver duplicate txn_id = 0 |
| accepted_values | `txn_status_accepted` (DROP) · `region_accepted` (WARN in Bronze, standardised in Silver, FAIL in Silver) | 5,462 lowercase `completed` quarantined. 6 store rows with `north america` / `NORTH AMERICA` flagged, then standardised, so North America is never split |
| relationships | `gold.dq_referential_integrity` (orphan product / store) | 2,574 orphan `product_id = 9999` sales flagged, with a sample list of txn ids |
| Duplicates/nulls caught before Gold | Quarantine + dedup happen in Bronze/Silver. Gold only sees clean rows |
| Failed records actionable | `bronze.sales_txn_quarantine` keeps the full row, the `failed_rules` array and the source file |
| New test < 5 min | Add one line, e.g. `CONSTRAINT channel_accepted EXPECT (channel IN ('POS','SELF_CHECKOUT'))`, then deploy. Measured ≈ 2 min including deploy |
| Define once, apply everywhere | The Gold DQ gates (`src/gold/90_dq_checks.sql`) are one parameterised file deployed unchanged to dev, stg and prd. Pipeline parameters let the same rule files serve further pipelines |

### TC-2.2 Custom anomaly rule (EU FLASH) ✅
**Steps:**
1. `databricks bundle run scenario_eu_flash_anomaly`. This replays a TK Maxx EU POS re-transmission: 18,000 extra transactions on the latest business day.
2. `databricks bundle run native_run`.

**Rule:**
- `gold.dq_eu_flash_variance` holds the daily EU sales against the trailing 7-day average.
- `gold.eu_flash_daily_summary` has `CONSTRAINT eu_flash_variance_within_10pct EXPECT (NOT is_breach) ON VIOLATION FAIL UPDATE`.

| Criterion | Evidence |
|---|---|
| Runs as part of the standard run | It is an expectation inside the same pipeline update, with no separate script |
| Variance caught before Gold materialises | 2026-12-07: net sales **$14.67M vs $10.18M 7-day average = +44.1%**, `is_breach = true`. The update **FAILED** on `eu_flash_daily_summary`, so the inflated number was **never published** (the table kept its last good data) |
| Row-level evidence in an audit table | `gold.dq_eu_flash_variance` holds every day with its baseline, variance and breach flag. `v_data_quality` and `v_servicenow_incidents` hold the failure itself |
| Column range rule | `qty_range_valid` (`qty BETWEEN 1 AND 100 OR RETURNED`): 3,078 rows quarantined |
| Surrogate-key enforcement | `gold.dim_store.store_sk` / `dim_product.product_sk` are NOT NULL (FAIL) and **unique** (`dq_unique_keys`, FAIL) |
| ≥ half of the 11 finance incidents would have been caught | *To be assessed with Rakesh / EU FLASH team* |

---

## Pillar 3: Developer productivity

### TC-3.1 Reusable patterns & template acceleration ✅
SDP replaces dbt macros with four mechanisms:
1. **Declarative primitives** such as `AUTO CDC … STORED AS SCD TYPE 1|2`, which removes the hand-written SCD/dedup MERGE entirely.
2. **Pipeline parameters** (`${bronze_schema}`, `${owner_team}`…), so the same Gold SQL serves both options and all three environments.
3. **Reusable ingestion pattern:** every Bronze table follows the same template (`read_files` + lineage columns + expectations), and CI enforces it.
4. **CI enforcement** of the standard pattern (`ci/check_standards.py`).

| Pattern | Hand-written (Talend/plain SQL) | SDP | Reduction |
|---|---|---|---|
| SCD Type 2 store dim (logic lines) | 25 (`docs/comparisons/handwritten_scd2_dim_store.sql`: watermark, ROW_NUMBER, MERGE-expire, INSERT, watermark update) | 7 (`CREATE FLOW … AUTO CDC … SCD TYPE 2`) | **−72%** |
| De-duplicating incremental load | 19 (`handwritten_dedup_sales.sql`) | 7 (AUTO CDC SCD1) | **−63%** |
| Change propagates to all consumers | — | Change the Gold SQL once; it is redeployed to both options and every environment | ✅ |
| CI blocks non-standard tables | — | `check_standards.py` fails a PR when a table lacks a comment, owner, custodian, a test, or the Bronze `_source_file` lineage column | ✅ (negative test captured) |

Out-of-order and late data are handled by `SEQUENCE BY`. The hand-written pattern gets them wrong.

### TC-3.2 Incremental loads ⚠️ (behaviour ✅, wall-clock ratio at PoV scale ⚠️)
**Steps:**
1. Run a full refresh: `{"full_refresh": true}`.
2. `databricks bundle run scenario_append_10k`.
3. `databricks bundle run native_run`.
4. Compare in `tjx_dev_ops.v_table_runs`.

| Table | Full refresh | Incremental (10k appended) | Refresh technique |
|---|---|---|---|
| bronze.sales_txn | 80 s, 2,802,564 rows | **31 s, 10,000 rows** | streaming (Auto Loader: new files only) |
| bronze.store_receipts | 79 s, 70,000 rows | 4 s, 0 rows | streaming |
| gold.dim_store / dim_product / implied_billing | 30 / 32 / 15 s | **2 / 2 / 2 s** | `NO_OP` (no input changed) |
| gold.fct_daily_store_sales | 12 s | 18 s | **`GROUP_AGGREGATE` (incremental MV refresh)** |
| whole pipeline update | **162 s** | **114 s (70%)** | — |

- ✅ Only the 10,000 new records were processed, and the merge logic is visible: the event log records the refresh technique per table, and AUTO CDC is a declared statement.
- ⚠️ **"< 30% of full-refresh time" is not met at 2.8M rows.** Each update has ~60 s of fixed serverless start-up and planning, and the small `dq_*` gate MVs always fully recompute (scalar subqueries). Per-table, Bronze ingestion is 39% of full refresh and the dims are ≈7%. At TJX volumes the gap widens with data size: `FT_AL_SNAP_IN_DISTRO` is 2.8 TB and the full reload takes 30 min on an XL warehouse. **Recommendation:** rerun with `--params rows_per_day=5000000` (≈70M rows), or on the real `dev_lkhpoc.dbt` tables, before scoring.
- Side-by-side syntax: Talend truncate+insert of the full table becomes `CREATE OR REFRESH STREAMING TABLE … FROM STREAM read_files(…)`. That single statement is incremental with no watermark code.

---

## Pillar 4: Governance, lineage & CI/CD

### TC-4.1 Enforced documentation & test standards ✅
There are two layers, and both block the PR:
- **Static** (`ci/check_standards.py`, ~1 s, no workspace): every table must have a COMMENT ≥ 15 chars, `tjx.owner`, `tjx.custodian` and ≥ 1 `CONSTRAINT … EXPECT`. Bronze must keep `_source_file`.
- **Runtime** (`src/ops/standards_check.sql` on stg): every published table must have a description plus `tjx_owner` / `tjx_custodian` UC tags (applied by `apply_governance.sql`).
- **Custodian is a real person:** the PR workflow looks up each custodian via SCIM (`databricks users list --filter "userName eq …"`) and fails if the user isn't active.

**Evidence:**
- The static gate passes on the repo.
- Removing a comment and a constraint gives: `x src/gold/30_implied_billing.sql: ${gold_schema}.implied_billing_receipts -> missing COMMENT (>=15 chars), at least one CONSTRAINT ... EXPECT (data test)` and exit 1.
- The runtime check found real gaps before tagging (`STANDARDS CHECK FAILED: … [missing tjx_owner tag, missing tjx_custodian tag]`). After `apply_governance.sql` ran, the result was `STANDARDS CHECK PASSED`.

### TC-4.2 Auto-generated lineage & impact analysis ✅
**Steps:**
1. Catalog Explorer → `gold.fct_daily_store_sales` → *Lineage*. This is column-level and automatic.
2. `databricks bundle run scenario_store_changes`. It lands the first **3-digit store (105)**, plus SCD2 changes for stores 5 and 12.
3. Run `src/ops/impact_analysis.sql`.

| Criterion | Evidence |
|---|---|
| Full lineage without opening code | UC records column lineage from every pipeline automatically (`entity_type = PIPELINE`) |
| Store-number impact < 60 s | `impact_analysis.sql` (recursive walk of `system.access.column_lineage`) returned every downstream table and column fed by `store_nbr`, with paths, in **8 s**. Example: `bronze.stores.store_nbr → silver.dim_store.store_nbr → gold.dim_store.store_sk` |
| Change detected at the source | The 3-digit store 105 trips `store_nbr_2_digit` (1 record flagged) in Bronze. It does **not** break the load, because the type is INT and the rule is a WARN |
| Chain to Alation → Power BI | 🔧 Alation's UC connector and Power BI lineage read the same UC lineage and tags. They weren't connected in our workspace |
| SCD2 history | Store 5: `HomeGoods #05` (2026-11-24 → 2026-12-09), then `HomeGoods #05 (Relocated)` (current). Store 12: sqft 32,500 → 42,000 |

*Note:* lineage system tables populate a few minutes after a run.

### TC-4.3 CI/CD: PR-based promotion ✅ / 🔧
- `.github/workflows/pr.yml`: standards gate, then custodian check, then deploy to **stg**, then **slim CI**, then the runtime standards check, then a PR comment. `main.yml` promotes to **prd** on merge.
- **Slim CI:** `ci/changed_tables.py` parses the SQL dependency graph. Changing `src/native/silver/sales_txn.sql` selects `silver.sales_txn` plus its 5 downstream Gold tables. Changing `src/gold/30_implied_billing.sql` selects only `gold.implied_billing_receipts`. The selection is passed as `refresh_selection`.
- **Validated:**
  - The stg target was deployed and run end to end (separate `tjx_stg_*` schemas).
  - The selector and the standards gate were tested locally.
  - The GitHub Actions run itself needs the repo secrets (RUNBOOK §6). 🔧
- **Metadata available after promotion** (framework step 6): lineage (UC), operational health and test pass/fail rates (`v_pipeline_runs`, `v_data_quality`), and freshness (`source_freshness_log`), all queryable and on the dashboard.

### TC-4.4 RBAC & environment separation ✅ / 🔧
| Control | Implementation |
|---|---|
| 3 environments | dev (development mode, per-user names, paused triggers) · stg · prd. Each has separate `tjx_<env>_*` schemas, pipelines and jobs |
| Developer cannot trigger prd jobs | Bundle `permissions` for stg/prd: `developers_group` = **CAN_VIEW** only |
| Ops can run prd without seeing or editing code | `operations_group` = **CAN_RUN** (job CAN_MANAGE_RUN). Code is deployed to the CI SP's own folder, not `/Workspace/Shared` |
| Prd not writable from developer credentials | `rbac_grants.sql`: developers get `SELECT` only on stg/prd schemas, and the script explicitly `REVOKE`s CREATE/MODIFY. Prd runs **as a service principal** (`run_as`) |
| 🔧 | UC grants need **account-level** groups. The validation workspace only allowed workspace-local groups, so the grant script is ready but was not executed there |
