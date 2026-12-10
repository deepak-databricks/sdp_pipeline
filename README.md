# TJX Lakeflow PoV: Talend → Lakeflow Spark Declarative Pipelines (native SQL)

A complete, portable proof of value for the **12 test cases in the TJX Generic PoV Framework**, built only on Databricks native capabilities:

- Lakeflow Spark Declarative Pipelines (SDP)
- Lakeflow Jobs
- Unity Catalog
- AI/BI
- Declarative Automation Bundles (DABs)

**All pipeline logic is SQL.** Synthetic TJX-style data (POS sales, stores, products, DC→store receipts) lands as **CSV** in a Unity Catalog Volume, with seeded defects and replayable incidents.

Set a few variables and deploy it into any Unity Catalog workspace.

**Start here → [docs/SETUP_AND_RUN_GUIDE.md](docs/SETUP_AND_RUN_GUIDE.md)**

| Doc | What's in it |
|---|---|
| [docs/SETUP_AND_RUN_GUIDE.md](docs/SETUP_AND_RUN_GUIDE.md) | Prerequisites, install, configure, deploy dev → stg → prd, service principals, CI/CD, day-2 ops, **concepts explained** (streaming tables, MVs, AUTO CDC, flows, Auto Loader, rescued data, expectations…), troubleshooting, teardown |
| [docs/TEST_CASES.md](docs/TEST_CASES.md) | Demo steps + validation evidence for each test case |
| [docs/DEMO_SCRIPT.md](docs/DEMO_SCRIPT.md) | 45-minute timed run-of-show |
| [docs/DBT_vs_SDP.md](docs/DBT_vs_SDP.md) | dbt vs Lakeflow SDP comparison, mapped to the PoV framework |

## Architecture

```
 CSV feeds ──► UC Volume  tjx_<env>_landing.raw/{sales,stores,products,store_receipts}/load_date=…/
                    │  file-arrival trigger (Lakeflow Jobs)
                    ▼
            [freshness_gate.sql]  SLA table → stale critical feed? → job fails, alert, pipeline never starts
                    ▼
 ┌──────────────── Lakeflow Spark Declarative Pipeline (serverless) ────────────────┐
 │ BRONZE  streaming tables (Auto Loader / read_files)  + expectations + quarantine │
 │ SILVER  AUTO CDC: dedup (SCD1), store history (SCD2), conformed receipts         │
 │ GOLD    MVs (incremental refresh): fct_daily_store_sales, eu_flash_daily_summary,│
 │         implied_billing_receipts, dims with surrogate keys, dq_* gates           │
 └──────────────────────────────────────────────────────────────────────────────────┘
                    ▼
   [apply_governance.sql] UC tags (owner/custodian/layer)  →  [standards_check.sql]
   Event log → UC table → v_pipeline_runs / v_table_runs / v_data_quality → AI/BI Ops dashboard
                                                       → v_servicenow_incidents (JSON payload)
   Unity Catalog column lineage → impact_analysis.sql (store_nbr widening), Alation, Power BI
```

## Quick start (dev)

```bash
export DATABRICKS_CONFIG_PROFILE=<profile>
databricks bundle deploy --var catalog=<catalog> --var warehouse_id=<serverless_wh_id>
databricks bundle run setup          # schemas + 14 days of CSV data (~2.8M sales rows)
databricks bundle run native_run     # freshness gate → pipeline → UC tags → standards check → ops views
# optional, on demand in the SQL editor: src/ops/impact_analysis.sql, src/ops/rbac_grants.sql
```

## Repo layout

```
databricks.yml                     bundle: variables + dev/stg/prd targets + permissions
resources/                         pipeline, jobs, dashboard (YAML)
src/setup/*.sql                    schemas, synthetic CSV generator, demo scenarios
src/native/{bronze,silver}/*.sql   Bronze (Auto Loader + expectations + quarantine), Silver (AUTO CDC)
src/gold/*.sql                     Gold MVs + data-quality gates
src/ops/*.sql                      freshness gate, governance tags, standards check, observability, ServiceNow, impact analysis, RBAC
dashboards/                        AI/BI Ops dashboard
ci/                                static standards gate + changed-tables selector (slim CI)
.github/workflows/                 pr.yml (PR → stg, slim CI, checks) · main.yml (main → prd)
docs/                              guide, test cases, demo script, dbt comparison, hand-written comparisons
```
