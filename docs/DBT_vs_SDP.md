# dbt vs Lakeflow Spark Declarative Pipelines for TJX's Talend replacement

*Prepared for TJX EDA. December 2026. Facts are as of 2026-12-09, with public sources at the end. Every SDP claim marked **[PoV]** was measured in this repository's validation run (see [TEST_CASES.md](TEST_CASES.md)).*

---

## 1. Executive summary

**Both options run on TJX's Databricks.** Either way, the data, compute and Unity Catalog governance stay on the platform. The choice is about the **transformation and pipeline layer** that replaces Talend:

- **dbt (dbt platform, formerly dbt Cloud):** a SQL + Jinja project. Models are compiled and sent to a Databricks SQL warehouse. It is licensed separately per seat and per successful model built.
- **Lakeflow Spark Declarative Pipelines (SDP):** Databricks' native declarative pipeline engine, in SQL or Python. It runs on serverless pipeline compute, with Lakeflow Jobs for orchestration and DABs for CI/CD. There is no extra licence.

dbt is a mature, well-loved tool, and dbt-on-Databricks is a fully supported, good architecture. The question for TJX is which one closes the **four pain points in the PoV framework** with the least extra complexity and cost.

| PoV pillar (TJX pain point) | Edge | Why, in one line |
|---|---|---|
| 1. Pipeline stability & observability | **SDP** | One graph from file ingestion to Gold. Event log and run metadata land in Unity Catalog as tables, so the ops dashboard and ServiceNow feed are just SQL **[PoV]** |
| 2. Data-quality enforcement | **SDP** | Expectations act **before the data is committed**: drop, quarantine or fail. Bad numbers never reach the EU FLASH table **[PoV]**. dbt tests run *after* a model has been written |
| 3. Developer productivity | **SDP** (narrow) | AUTO CDC removes SCD and dedup code (−63% to −72% logic lines **[PoV]**). Incremental processing is the default rather than hand-written. dbt's macros and packages ecosystem is richer |
| 4. Governance, lineage & CI/CD | **Split** | Lineage and RBAC: **SDP / Unity Catalog**, which is automatic across pipelines, jobs, notebooks and BI with one permission model. Enforced contracts and "slim CI": **dbt**, which is native. In SDP they are built with CI scripts (provided here **[PoV]**) |

**Bottom line:**
- **SDP** removes Talend without adding a second platform, licence or permission model. It is strongest exactly where TJX hurts most: late and stale sources, data quality discovered by end users, and full-reload jobs.
- **dbt** is stronger in development-workflow ergonomics: unit tests, state-based CI with deferral, contracts and the docs site.
- If those dbt strengths are decisive for some teams, dbt on Databricks remains a supported pattern. dbt-databricks can even create SDP-backed streaming tables and materialized views.

---

## 2. How each runs on Databricks

| | dbt platform on Databricks | Lakeflow SDP |
|---|---|---|
| Where logic lives | dbt project (SQL + Jinja + YAML) in Git | `.sql` / `.py` pipeline files + DAB YAML in Git |
| Execution | dbt compiles SQL and runs it on a **Databricks SQL warehouse** (the dbt process runs in dbt's platform, or as a task in Lakeflow Jobs) | **Serverless pipeline** compute (or classic) runs the dataflow graph. SQL tasks in Jobs run on a SQL warehouse |
| Orchestration | dbt platform jobs (or Lakeflow Jobs / Airflow) | Lakeflow Jobs: file-arrival and table-update triggers, task dependencies, repair runs |
| Ingestion | Out of scope (another tool loads raw data) | Built in: Auto Loader / `read_files`, Kafka, Event Hubs, Lakeflow Connect |
| Cost lines | Databricks SQL warehouse DBUs **+ dbt licence** (seats + models built; see §6) | Databricks DBUs only |
| Metadata | dbt run artifacts, Explorer, Discovery API | Pipeline **event log as a UC table**, `system.lakeflow.*` system tables, UC lineage |
| Permissions | dbt platform RBAC (licences, groups, environments) **plus** UC grants for the warehouse credentials | Unity Catalog + workspace permissions only |

---

## 3. Test case by test case

| TC | dbt approach | SDP approach (this repo) | PoV evidence | Edge |
|---|---|---|---|---|
| **1.1** Medallion build | `ref()` DAG. Models build in dependency order. Ingestion is a separate tool | One declarative graph from **CSV files to Gold** across 3 schemas. Order is inferred from table references. Two Gold MVs share one Silver table | Full refresh **162 s**, incremental **114 s**, whole job 176 s (well under 15 min). Reconciliation passes | SDP (ingestion is in the same graph) |
| **1.2** Source freshness | Native `dbt source freshness` with `warn_after`/`error_after` and `source_status:fresher+` selectors. **This is a real dbt strength** | Jobs gate task (`freshness_gate.sql`): SLA table → stale critical feed fails the task → the pipeline never starts → alert. (SDP *target freshness* for continuous pipelines is **Beta**) | Real stale run: `sales 734 min old, SLA 240` → pipeline **SKIPPED**, 0 pipeline compute | dbt native. SDP equal in outcome via the Jobs pattern |
| **1.3** Targeted recovery | `dbt retry`, or `dbt build --select result:error+` | `refresh_selection` / `full_refresh_selection` (UI or API), Jobs repair run, **plus ops-blocked batches** (`blocked_source_files`) with no code change | **140 s** recovery. All Bronze and unrelated tables **EXCLUDED**. EU variance back from +44.1% to −1.2% | Tie on rerun. SDP adds data-side recovery |
| **1.4** Observability | dbt run history UI, Explorer, Discovery API (paid plans) | Event log → UC table → SQL views → **AI/BI dashboard**. `v_servicenow_incidents` builds ServiceNow JSON | Two-page dashboard with date filter, per-table durations, refresh technique (incremental vs full), DQ pass rates | SDP for ops and ServiceNow (it's just SQL in UC). dbt's UI is out of the box |
| **2.1** Built-in tests | Generic `not_null`, `unique`, `accepted_values`, `relationships`, severity, `store_failures`. **Excellent ergonomics** | Inline `CONSTRAINT … EXPECT … ON VIOLATION DROP ROW / FAIL UPDATE`. Uniqueness via AUTO CDC keys plus a FAIL gate. RI and accepted-values as expectations. True **quarantine table** with the failed rule names | 13,951 dupes removed. 11,637 rows quarantined, with reasons. 2,574 orphans flagged. "North America" split prevented | dbt for test vocabulary. **SDP for enforcement timing** |
| **2.2** Custom anomaly (EU FLASH) | Singular SQL test + `store_failures`. Runs **after** the model is built, so the inflated table already exists. Downstream models are skipped | Variance MV (audit evidence) + `FAIL UPDATE` on the EU FLASH table. **The table refresh is aborted atomically, and the last good data stays** | +44.1% EU re-transmission caught. `eu_flash_daily_summary` **never published** the bad number.  | **SDP**. This is the EU FLASH incident pattern exactly |
| **3.1** Macros / templates | Jinja macros, packages (dbt-utils), dbt Project Evaluator. **Rich ecosystem** | Declarative primitives (AUTO CDC SCD1/2, `read_files`), pipeline parameters (one Gold codebase for 2 options × 3 environments), CI pattern enforcement | SCD2: **25 → 7** logic lines (−72%). Dedup: **19 → 7** (−63%). CI blocks non-standard tables | dbt for general templating. SDP for the patterns that dominate Talend jobs (SCD, dedup, incremental) |
| **3.2** Incremental loads | `materialized='incremental'` with `is_incremental()` logic and strategies (merge, insert_overwrite, microbatch…). dbt-databricks can also create streaming tables / MVs | Streaming tables process **only new files**. MVs **auto-incrementalize** (cost-based, logged). AUTO CDC handles merges and late data | Bronze: 2.80M rows / 80 s → **10,000 rows / 31 s**. Dims NO_OP. Fact MV `GROUP_AGGREGATE`. ⚠️ Whole update 70% of full at this small scale (fixed start-up overhead); re-test at TJX volume | **SDP** (incremental is the default, not hand-coded) |
| **4.1** Enforced standards | **Model contracts**, access/groups/versions, Project Evaluator, CI. **Strong and native** | CI static gate (`ci/check_standards.py`) + runtime UC-tag check (`standards_check.sql`) + custodian SCIM lookup | Gate passes. Negative test blocks the PR with a per-table message. Runtime check caught real gaps | **dbt** native. SDP via provided CI |
| **4.2** Lineage & impact | dbt Explorer column lineage (**Enterprise tiers**), project-scoped, select-list based | **Unity Catalog lineage, automatic** for pipelines, jobs, notebooks, SQL and dashboards. `system.access.column_lineage` is queryable | `store_nbr` impact analysis in **8 s**, with full paths | **SDP / UC** (cross-asset, included, queryable) |
| **4.3** PR promotion | **Slim CI**: `state:modified+` with deferral to prod, per-PR schemas. **dbt's clearest advantage** | DABs + GitHub Actions: deploy to stg, then **changed tables + downstream** computed from the SQL graph (`ci/changed_tables.py`) and refreshed with `refresh_selection`, then a PR comment. Merge deploys prd | Selector verified (silver change → 6 tables; gold change → 1 table). stg deployed and run | **dbt** native. SDP equal in outcome with provided tooling |
| **4.4** RBAC & environments | dbt environments + licence types + groups (SSO/RBAC on Enterprise) **plus** Databricks grants | One plane: UC grants + job/pipeline permissions in the bundle. prd runs as a service principal. Code is deployed to the SP's folder | Developer `CAN_VIEW` / ops `CAN_RUN` on stg/prd jobs. Grants script REVOKEs developer write on stg/prd | **SDP** (single permission model) |

---

## 4. Where dbt is genuinely stronger (and what this PoV does about it)

| dbt strength | Impact for TJX | Mitigation in this repo / roadmap |
|---|---|---|
| **Slim CI with deferral** (`state:modified+`) | Faster PR feedback on large projects | `ci/changed_tables.py` gives changed + downstream refresh in stg. There is no deferral; stg holds its own data |
| **Unit tests** (given/expect fixtures) | Logic tests without production data | SDP pipeline unit testing is **Beta** and Python-only. Use expectations, small seeded scenarios (`src/setup/*`), and stg runs |
| **Model contracts** | Schema guarantees for consumers | Explicit schemas on Bronze, expectations, and the CI standards gate |
| **Generic test vocabulary + packages + docs site** | Familiar to many SQL developers | Expectations are one line each. UC comments and tags give catalog docs. Catalog Explorer + lineage replace the docs site |
| **Native source freshness** | Out-of-the-box freshness | `freshness_gate.sql` (SLA table, logs, fail-fast). Target freshness in SDP is Beta |
| **Portability** across warehouses | Matters only if TJX expects to leave Databricks | SDP is in open-source Apache Spark 4.1. The SQL is standard Databricks SQL |
| **Semantic Layer / Mesh** | Metrics and federated teams | Databricks metric views + UC sharing / catalogs for domain teams (not part of this PoV) |

---

## 5. Where SDP is stronger for TJX's pain points

1. **Quality enforced before publication.** `DROP` / quarantine / `FAIL UPDATE` happen inside the write. The EU FLASH table kept its last good data instead of publishing +44% **[PoV]**. This addresses the 11 finance P1s that were discovered by end users.
2. **Ingestion to Gold in one graph.** Auto Loader CSV/stream ingestion, CDC and marts are one pipeline, with no separate loader tool to monitor.
3. **Incremental by default.** Streaming tables read only new files. MVs choose incremental refresh automatically and log why. AUTO CDC replaces hand-written MERGE/SCD logic and handles late and out-of-order data **[PoV]**.
4. **Ops data is just tables.** Event logs, freshness logs and DQ results are UC tables. That makes the dashboard, ServiceNow payloads and SLA reports plain SQL **[PoV]**.
5. **Automatic, cross-asset lineage.** UC lineage covers pipelines, jobs, notebooks, SQL and BI. The store-number impact analysis took 8 s instead of months **[PoV]**.
6. **One platform, one permission model, no extra licence.** There is no second SaaS to procure, secure, SSO-integrate or audit.
7. **Streaming-ready.** The same SQL runs triggered or continuous when a feed needs low latency.

---

## 6. Cost model (structure, not a quote)

| Cost line | dbt on Databricks | SDP |
|---|---|---|
| Transformation compute | SQL warehouse DBUs while models run | Pipeline DBUs (serverless: per-second, scales to zero) |
| Tool licence | dbt platform: Starter is a per-seat monthly price with an included model-build allowance. Enterprise tiers are custom-priced and metered on successful models built (see getdbt.com/pricing) | None |
| Incremental efficiency | Depends on hand-written incremental logic per model | Default (streaming tables, incremental MVs, AUTO CDC) |
| Ingestion tool | Separate (Lakeflow Connect, Auto Loader job, or third party) | Included in the pipeline |
| Ops tooling | dbt UI + extra glue for ServiceNow | SQL over UC tables (included) |

*Get current Databricks DBU rates from the price list or Lakemeter, and get dbt pricing from dbt Labs, before any TCO statement. The Implied Billing workload is ≈30 min per banner on an XL warehouse today. Re-measure it under SDP incremental refresh on the real `dev_lkhpoc.dbt` tables.*

---

## 7. Known gaps and risks, stated openly

| Item | Status |
|---|---|
| "Slim CI" is repo tooling, not a product feature | `ci/changed_tables.py`. Behaviour verified |
| SDP target freshness and pipeline unit testing | **Beta**. Not used in this PoV |
| TC-3.2 "< 30% of full refresh" | Not met at 2.8M rows because of fixed per-update overhead. Re-test at TJX scale |
| TC-4.4 UC grants | Need account-level groups (SCIM). Script provided, not executed in our validation workspace |

---

## 8. Recommendation for the TJX PoV readout

1. **Standardise new Talend replacements on native SDP (SQL)** for ingestion → Silver → Gold, with Lakeflow Jobs for orchestration and DABs for CI/CD.
2. **Adopt the governance pieces in this repo as the EDA standard:** freshness SLA table, quarantine, the EU FLASH-style variance gate, the CI standards gate, UC tags, and the ops dashboard / ServiceNow view.
3. **Where a team already depends on dbt-style workflows** (unit tests, Slim CI), dbt on Databricks remains a supported option that shares the same Unity Catalog lineage and governance. Its streaming tables and MVs are SDP under the hood.

---

## Sources (public)

- dbt pricing: https://www.getdbt.com/pricing
- dbt node selection (`state:modified+`, `result:error+`): https://docs.getdbt.com/reference/node-selection/methods
- `dbt retry`: https://docs.getdbt.com/reference/commands/retry
- dbt sources and freshness: https://docs.getdbt.com/docs/build/sources
- dbt data tests and `store_failures`: https://docs.getdbt.com/docs/build/data-tests
- dbt unit tests: https://docs.getdbt.com/docs/build/unit-tests
- dbt incremental strategies: https://docs.getdbt.com/docs/build/incremental-strategy
- dbt-databricks configs (streaming_table, materialized_view): https://docs.getdbt.com/reference/resource-configs/databricks-configs
- dbt model contracts: https://docs.getdbt.com/docs/collaborate/govern/model-contracts
- dbt column-level lineage: https://docs.getdbt.com/docs/explore/column-level-lineage
- dbt CI jobs: https://docs.getdbt.com/docs/deploy/ci-jobs
- dbt Mesh: https://docs.getdbt.com/docs/mesh/about-mesh · Semantic Layer: https://docs.getdbt.com/docs/use-dbt-semantic-layer/dbt-sl
- Lakeflow SDP expectations: https://docs.databricks.com/aws/en/ldp/expectations · patterns (quarantine): https://docs.databricks.com/aws/en/ldp/expectation-patterns
- AUTO CDC: https://docs.databricks.com/aws/en/ldp/cdc
- Incremental refresh for materialized views: https://docs.databricks.com/aws/en/ldp/incremental-refresh/
- Pipeline updates / selective refresh: https://docs.databricks.com/aws/en/ldp/updates · API: https://docs.databricks.com/api/workspace/pipelines/startupdate
- Event log: https://docs.databricks.com/aws/en/ldp/monitor-event-logs
- Unity Catalog lineage: https://docs.databricks.com/aws/en/data-governance/unity-catalog/data-lineage
- Jobs repair runs: https://docs.databricks.com/aws/en/jobs/repair-job-failures
- Declarative Automation Bundles + GitHub Actions: https://docs.databricks.com/aws/en/dev-tools/ci-cd/github
- dbt in Lakeflow Jobs: https://docs.databricks.com/aws/en/jobs/how-to/use-dbt-in-workflows
- Apache Spark 4.1 (Spark Declarative Pipelines): https://spark.apache.org/releases/spark-release-4.1.0.html
