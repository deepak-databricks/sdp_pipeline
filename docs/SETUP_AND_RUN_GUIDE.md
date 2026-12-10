# TJX Lakeflow PoV (native SDP): setup and run guide

This guide takes you from an empty Unity Catalog catalog to a running, governed Bronze → Silver → Gold pipeline. It then explains each Databricks concept the code uses.

**Audience:** TJX platform engineers and PoV builders.
**Time:**
- about 45 min for the first environment
- about 10 min for each additional one

**Everything in the pipelines is SQL.** Python appears only in two small CI helper scripts that run on GitHub runners, never in the pipelines.

**Contents**
1. [What you will build](#1-what-you-will-build)
2. [Prerequisites](#2-prerequisites)
3. [Install and authenticate the Databricks CLI](#3-install-and-authenticate-the-databricks-cli)
4. [Configure the bundle](#4-configure-the-bundle)
5. [First deployment (dev), step by step](#5-first-deployment-dev-step-by-step)
6. [Verify everything worked](#6-verify-everything-worked)
7. [Run the demo scenarios](#7-run-the-demo-scenarios)
8. [Promote to stg and prd](#8-promote-to-stg-and-prd)
9. [Service principals (new or existing)](#9-service-principals-new-or-existing)
10. [CI/CD with GitHub Actions](#10-cicd-with-github-actions)
11. [Day-2 operations](#11-day-2-operations)
12. [Concepts explained](#12-concepts-explained)
13. [Troubleshooting](#13-troubleshooting)
14. [Teardown](#14-teardown)
15. [File reference](#15-file-reference)

---

## 1. What you will build

```
 CSV feeds ─► UC Volume  <catalog>.tjx_<env>_landing.raw/{sales,stores,products,store_receipts}/load_date=YYYY-MM-DD/
                  │
   Lakeflow Job "native_run"  (file-arrival trigger in stg/prd)
   ├─ 1. freshness_gate        SQL task: stale critical feed → fail fast, alert, pipeline never starts
   ├─ 2. medallion_pipeline    Lakeflow Spark Declarative Pipeline (serverless)
   │        BRONZE  streaming tables (Auto Loader) + expectations + quarantine
   │        SILVER  AUTO CDC flows: dedup (SCD1), store history (SCD2), conformed receipts
   │        GOLD    materialized views: sales mart, EU FLASH (guarded), Implied Billing, DQ gates
   ├─ 3. apply_governance_tags SQL task: UC tags owner / custodian / layer / env
   ├─ 4. standards_check       SQL task: every table documented + owned, else fail
   └─ 5-6. ops views           SQL tasks (always run): observability + ServiceNow views
                  │
   Pipeline event log → UC table → views → AI/BI Ops dashboard + ServiceNow JSON view
   Unity Catalog lineage → store-number impact analysis
```

**Unity Catalog objects** (one catalog you choose; `<env>` is `dev`, `stg` or `prd`):

| Schema | Contents |
|---|---|
| `tjx_<env>_landing` | Volume `raw` with the CSV feeds |
| `tjx_<env>_bronze` | `sales_txn`, `sales_txn_quarantine`, `stores`, `products`, `store_receipts` |
| `tjx_<env>_silver` | `sales_txn`, `dim_store` (SCD2), `dim_product`, `store_receipts` |
| `tjx_<env>_gold` | `fct_daily_store_sales`, `eu_flash_daily_summary`, `dq_eu_flash_variance`, `implied_billing_receipts`, `dim_store`, `dim_product`, `dq_sales_reconciliation`, `dq_unique_keys`, `dq_referential_integrity` |
| `tjx_<env>_ops` | `source_freshness_sla`, `source_freshness_log`, `blocked_source_files`, `event_log_native`, views `v_pipeline_events`, `v_pipeline_runs`, `v_table_runs`, `v_data_quality`, `v_servicenow_incidents` |

**Workspace objects:**
- 1 pipeline
- 6 jobs: setup, native_run, CI checks, 3 scenarios
- 1 AI/BI dashboard

---

## 2. Prerequisites

Check each item before you start. The *How to check* column tells you how.

| # | Requirement | How to check |
|---|---|---|
| P1 | Unity Catalog-enabled workspace | Catalog Explorer is visible in the left nav |
| P2 | **Serverless** compute enabled for Lakeflow pipelines, Jobs and SQL warehouses | Jobs & Pipelines → *Create → ETL pipeline* offers **Serverless**. SQL Warehouses lists a *Serverless* type |
| P3 | A catalog `<catalog>` with managed storage, where you have `USE CATALOG` + `CREATE SCHEMA` (or ownership) | `SHOW GRANTS ON CATALOG <catalog>;` |
| P4 | A **serverless SQL warehouse** you can use (*Can use*); note its ID | SQL Warehouses → warehouse → *Connection details* → the ID in the HTTP path |
| P5 | Databricks CLI **0.250+** on your machine | `databricks -v` |
| P6 | Python **3.10+**, only for the CI helper scripts | `python3 --version` |
| P7 | System tables `system.access` (lineage) enabled | `SELECT * FROM system.access.column_lineage LIMIT 1;` returns no permission error |
| P8 | (stg/prd) a **service principal** and **account-level groups** for developers, operations and readers | Account console → User management |
| P9 | (CI/CD) a GitHub repo, and GitHub Actions runners that can reach the workspace (add runner IPs to the workspace IP access list if one is enforced) | — |

> **No PyPI, Maven or other internet access is needed inside the workspace.** Every pipeline and task is SQL.

---

## 3. Install and authenticate the Databricks CLI

```bash
# macOS
brew tap databricks/tap && brew install databricks
# Windows
winget install Databricks.DatabricksCLI
# Linux
curl -fsSL https://raw.githubusercontent.com/databricks/setup-cli/main/install.sh | sh

databricks -v                                   # 0.250 or later
databricks auth login --host https://<your-workspace-host> --profile tjx-pov
databricks current-user me --profile tjx-pov   # prints your user -> auth works
export DATABRICKS_CONFIG_PROFILE=tjx-pov        # so you don't need --profile on every command
```

---

## 4. Configure the bundle

Unzip or clone the repo and `cd` into it. All settings are **bundle variables** in `databricks.yml`. You can set them in two ways:

- **Edit the defaults** in `databricks.yml` (recommended for a PoV), or
- **Pass them on each command**: `databricks bundle deploy --var catalog=tjx_pov --var warehouse_id=abc123`

| Variable | What to set | Example |
|---|---|---|
| `catalog` | The catalog from P3 | `tjx_pov` |
| `warehouse_id` | Serverless SQL warehouse ID from P4 | `4b9f2c1d8e7a6b5c` |
| `notification_email` | Who receives failure and freshness alerts | `eda-oncall@tjx.com` |
| `owner_team` | Owner written into table properties and tags | `EDA Data Engineering` |
| `custodian` | Accountable data custodian. **Must be a real, active workspace user**, because CI verifies it | `first.last@tjx.com` |
| `developers_group` | Account group of developers | `tjx-eda-developers` |
| `operations_group` | Account group of operations (run prd, no code edit) | `tjx-eda-operations` |
| `readers_group` | Account group of read-only stakeholders | `tjx-eda-readers` |

**Workspace host:** none is stored in the repo. The CLI profile (`DATABRICKS_CONFIG_PROFILE`) decides which workspace you deploy to. To pin a host per target, add `workspace: {host: https://…}` under that target.

Validate the configuration:
```bash
databricks bundle validate          # dev target
```
Expected output: `Name: tjx_lakeflow_pov_native`, `Target: dev`, your user and the deploy path, followed by `Validation OK!` (warnings about unused sync patterns are harmless).

---

## 5. First deployment (dev), step by step

### Step 1: Deploy the bundle (about 1 min)
```bash
databricks bundle deploy
```
- Uploads the SQL files to `/Workspace/Users/<you>/.bundle/tjx_lakeflow_pov_native/dev/files`.
- Creates the pipeline, jobs and dashboard.
- In **dev**, bundle *development mode* prefixes resource names with `[dev <your_name>]` and pauses triggers, so nothing runs by itself.

### Step 2: Create the schemas and generate the data (about 2 min)
```bash
databricks bundle run setup
```

| Task | What it does |
|---|---|
| `create_schemas` (`src/setup/00_create_schemas.sql`) | Creates the 5 schemas, the volume `raw` and three ops tables. It seeds the freshness SLAs: sales and receipts 240 min (critical); stores and products 7 days |
| `generate_baseline_csv` (`src/setup/10_generate_baseline.sql`) | Writes 14 days of CSV in pure SQL: about 2.8M POS rows, 60 stores, 500 products and 70K receipts, with planted defects (§7) |

Job parameters let you change the volume: `databricks bundle run setup --params days=30,rows_per_day=1000000`.

### Step 3: Run the pipeline job (about 3–4 min the first time)
```bash
databricks bundle run native_run
```
Watch it in **Jobs & Pipelines → `[dev …] tjx-pov | run (freshness gate -> pipeline) [dev]`**. The task order is:

| # | Task | Expected |
|---|---|---|
| 1 | `freshness_gate` | **Succeeded** (data is a few minutes old, well inside the 4 h SLA) |
| 2 | `medallion_pipeline` | **Succeeded**. Open it to see the graph: 5 Bronze, 4 Silver and 9 Gold datasets |
| 3 | `apply_governance_tags` | **Succeeded**. Tags are on every table |
| 4 | `standards_check` | **Succeeded**: `STANDARDS CHECK PASSED` |
| 5 | `observability_views` | **Succeeded**. Creates or refreshes `v_pipeline_events`, `v_pipeline_runs`, `v_table_runs` and `v_data_quality`. Runs even if the pipeline failed (`run_if: ALL_DONE`) |
| 6 | `servicenow_incident_view` | **Succeeded**. Refreshes `v_servicenow_incidents` (one ServiceNow-ready JSON payload per failed table). Also runs on failure |

> **More than 4 hours after setup, the freshness gate fails. That's by design.** The landing files are now "stale", which demonstrates TC-1.2. To run anyway on old demo data, use `databricks bundle run native_run --params sla_override_minutes=100000`. Alternatively, land fresh data with `databricks bundle run scenario_append_10k`.

### Step 4: Optional on-demand SQL (run in the SQL editor when needed)
These are plain SQL files, not jobs. Open each one in the SQL editor (or as a query) and fill in the named parameters:

| File | Parameters | What it does |
|---|---|---|
| `src/ops/impact_analysis.sql` | `catalog`, `env` | TC-4.2: lists every downstream table and column fed by `store_nbr`, from UC lineage. Run it a few minutes after the first pipeline run, because lineage needs time to appear |
| `src/ops/rbac_grants.sql` | `catalog`, `env`, `developers_group`, `operations_group`, `readers_group` | TC-4.4: Unity Catalog grants per role and environment. Requires **account-level** groups (otherwise `PRINCIPAL_DOES_NOT_EXIST`). Run it as a catalog owner or admin |

### Step 5: Open the dashboard
Go to **Dashboards → TJX PoV - Pipeline Operations [dev]**. It has two pages: *Pipeline operations* and *Data quality & freshness*.

---

## 6. Verify everything worked

Run these in the SQL editor (replace `<catalog>`). The expected values are for the default data volume.

```sql
-- Row counts through the layers
SELECT 'bronze.sales_txn' t, count(*) n FROM <catalog>.tjx_dev_bronze.sales_txn UNION ALL
SELECT 'bronze.sales_txn_quarantine', count(*) FROM <catalog>.tjx_dev_bronze.sales_txn_quarantine UNION ALL
SELECT 'silver.sales_txn', count(*) FROM <catalog>.tjx_dev_silver.sales_txn UNION ALL
SELECT 'gold.fct_daily_store_sales', count(*) FROM <catalog>.tjx_dev_gold.fct_daily_store_sales;
-- expect roughly: 2.80M / 11.6K / 2.79M / 424K

-- Reconciliation gate: Bronze distinct - blocked = Silver
SELECT * FROM <catalog>.tjx_dev_gold.dq_sales_reconciliation;

-- Data-quality results per rule (from the event log)
SELECT table_name, expectation, sum(passed_records) passed, sum(failed_records) failed
FROM <catalog>.tjx_dev_ops.v_data_quality GROUP BY ALL ORDER BY failed DESC;

-- Governance tags applied
SELECT table_name, tag_name, tag_value FROM <catalog>.information_schema.table_tags
WHERE schema_name LIKE 'tjx_dev_%' ORDER BY 1, 2;

-- EU FLASH baseline: no breaches on clean data
SELECT sales_date, net_sales_variance_pct, is_breach FROM <catalog>.tjx_dev_gold.dq_eu_flash_variance ORDER BY 1;
```

---

## 7. Run the demo scenarios

**Planted defects in the baseline data:**

| Defect | Caught by |
|---|---|
| ~0.5% duplicate transactions in a re-sent file | AUTO CDC dedup in Silver + `dq_unique_keys` |
| null `store_nbr`, lowercase `completed`, negative qty | Bronze DROP expectations → `sales_txn_quarantine` |
| orphan `product_id = 9999` | `dq_referential_integrity` |
| `north america` / `NORTH AMERICA` region spellings | Bronze WARN rule + Silver standardisation |
| ~1% late-arriving transactions | `SEQUENCE BY` + business-day (`load_date`) logic |

**Scenario jobs** (run each one, then `databricks bundle run native_run`, adding `--params sla_override_minutes=100000` if the data is stale):

| Scenario | Command | What you'll see | TC |
|---|---|---|---|
| Stale source | `databricks bundle run native_run --params sla_override_minutes=1` | Gate fails, pipeline **skipped**, email sent | 1.2 |
| Incremental 10k | `databricks bundle run scenario_append_10k` | Bronze reads only 10,000 rows. Dims `NO_OP`. Fact MV incremental | 3.2 |
| EU FLASH anomaly | `databricks bundle run scenario_eu_flash_anomaly` | Update **fails** on `eu_flash_daily_summary` (+44% vs 7-day avg). The report keeps its last good data | 2.2 |
| Targeted recovery | Block the batch + refresh selection (see `docs/TEST_CASES.md` TC-1.3) | Only Silver sales + 6 Gold tables run. Bronze `EXCLUDED` | 1.3 |
| Store master changes | `databricks bundle run scenario_store_changes` | SCD2 history for stores 5 and 12. 3-digit store 105 flagged | 4.2 / SCD2 |

`docs/DEMO_SCRIPT.md` has a timed, 45-minute run-of-show for these. `docs/TEST_CASES.md` has the evidence for each test case.

---

## 8. Promote to stg and prd

```bash
databricks bundle deploy -t stg && databricks bundle run setup -t stg && databricks bundle run native_run -t stg
databricks bundle deploy -t prd && databricks bundle run setup -t prd && databricks bundle run native_run -t prd
```

| | dev | stg | prd |
|---|---|---|---|
| Bundle mode | `development` (names prefixed, triggers paused, pipeline in development mode) | `production` | `production` |
| Deployed to | your user folder | the deployer's folder (the CI SP) | the deployer's folder (the CI SP) |
| Schemas | `tjx_dev_*` | `tjx_stg_*` | `tjx_prd_*` |
| Job permissions | you | developers **CAN_VIEW**, operations **CAN_RUN** | same + readers CAN_VIEW |
| Runs as | you | deployer | **service principal** (`run_as`, see §9) |
| Trigger | manual | file arrival (configured `PAUSED`; unpause in the UI) | file arrival (set `pause_status: UNPAUSED`) |

---

## 9. Service principals (new or existing)

The service principal (SP) is used by **GitHub Actions** to deploy, and by **prd jobs** to run (`run_as`). People never log in as it.

### 9.1 Create a new SP
1. Account console → **User management → Service principals → Add**. For a Databricks-managed SP, name it e.g. `sp-tjx-lakeflow-pov`. For an Entra ID SP, choose *Microsoft Entra ID managed* and paste the app registration's Application ID.
2. **Workspaces → `<workspace>` → Permissions → Add** the SP with role **User**.
3. In the workspace, on the SP's page: enable the **Workspace access** and **Databricks SQL access** entitlements. Give it **Can use** on the SQL warehouse.

### 9.2 Use an existing SP
1. Get its **Application ID**. Check whether it's already in the workspace: `databricks service-principals list --filter "applicationId eq '<app-id>'"`.
2. If it's missing, add it to the workspace (9.1 step 2) and enable the entitlements (9.1 step 3).
3. Review what it already has before adding more. If it's shared with other workloads, a dedicated SP gives a cleaner audit trail.

### 9.3 Grants (both cases)
```sql
GRANT USE CATALOG, CREATE SCHEMA ON CATALOG <catalog> TO `<app-id>`;
GRANT SELECT ON TABLE system.access.column_lineage TO `<app-id>`;
```
Let the **SP run `setup -t stg` and `setup -t prd`**, so it owns those schemas and needs nothing else.

### 9.4 Credentials for CI (pick one)

| SP type | Option | Setup |
|---|---|---|
| Databricks-managed | OAuth secret | SP → *Secrets → Generate secret* → GitHub secrets `DATABRICKS_CLIENT_ID` / `DATABRICKS_CLIENT_SECRET` (this is what the workflows expect) |
| Databricks-managed | **GitHub OIDC (no secret, recommended)** | Account console → SP → *Federation policy*. Issuer `https://token.actions.githubusercontent.com`; subject e.g. `repo:<org>/<repo>:environment:production`. In the workflow, set `permissions: id-token: write` and `DATABRICKS_AUTH_TYPE: github-oidc` |
| Entra ID | Entra client secret | GitHub secrets `ARM_TENANT_ID`, `ARM_CLIENT_ID`, `ARM_CLIENT_SECRET` + `DATABRICKS_HOST` (CLI `azure-client-secret` auth) |
| Entra ID | Entra federated credential for GitHub | App registration → *Federated credentials → GitHub Actions*; then use `azure/login@v2` with OIDC |

### 9.5 Make prd run as the SP
1. In `databricks.yml` → `targets.prd`, uncomment `run_as: service_principal_name: <app-id>`.
2. Whoever deploys prd needs the **Service Principal: User** role on that SP (Account console → SP → Permissions). If the SP deploys itself from CI, it already has it.
3. Check: `databricks bundle validate -t prd`, then deploy and run. The job run's **Run as** field shows the SP.

---

## 10. CI/CD with GitHub Actions

1. Push the repo to GitHub.
2. Add the repo **secrets** (`DATABRICKS_HOST` plus credentials from §9.4) and the **variable** `TJX_CATALOG`.
3. **Settings → Branches → Branch protection on `main`**:
   - require a pull request
   - require the status check **`pr-checks`**
4. Optional: create a GitHub **environment** `production` with required reviewers. The prd deploy will wait for approval.

**`pr.yml`** runs on every pull request:

| Step | What it does |
|---|---|
| 1. Static standards gate | `python3 ci/check_standards.py`. Fails if a table lacks a COMMENT, `tjx.owner`, `tjx.custodian`, ≥1 `CONSTRAINT … EXPECT`, or (Bronze) `_source_file` |
| 2. Custodian check | Each custodian must be an active workspace user (SCIM lookup) |
| 3. Validate + deploy to stg | `databricks bundle validate/deploy -t stg` |
| 4. Slim CI | `ci/changed_tables.py` reads the SQL dependency graph and returns the tables **defined in the changed files plus everything downstream**. Only those are refreshed (`refresh_selection`). If no pipeline SQL changed, it runs a *validate-only* update |
| 5. Runtime standards check | `databricks bundle run ci_checks -t stg`: tags and descriptions are present on the deployed tables |
| 6. PR comment | Posts the results to the PR |

**`main.yml`** runs on merge to `main`: standards gate → `deploy -t prd` → `run native_run -t prd`.

Try the gates locally:
```bash
python3 ci/check_standards.py
python3 ci/changed_tables.py --catalog <catalog> --env stg src/native/silver/sales_txn.sql
```

---

## 11. Day-2 operations

| Task | How |
|---|---|
| Change a freshness SLA | `UPDATE <catalog>.tjx_<env>_ops.source_freshness_sla SET sla_minutes = 120 WHERE source_name = 'sales';` (no deploy) |
| Add a feed to the freshness check | `INSERT INTO … source_freshness_sla VALUES ('<folder>', 240, TRUE, '<team>');` |
| Block a bad source batch | `INSERT INTO <catalog>.tjx_<env>_ops.blocked_source_files VALUES ('/Volumes/<catalog>/tjx_<env>_landing/raw/sales/load_date=…/batch=…', '<ticket>', current_user(), current_timestamp());`, then full-refresh the selection `silver.sales_txn` and refresh its downstream Gold tables |
| Re-run one table + downstream | Pipeline UI → **Select tables for refresh**, or `POST /api/2.0/pipelines/<id>/updates {"refresh_selection": [...]}` |
| Rebuild one table from scratch | `{"full_refresh_selection": ["<catalog>.tjx_<env>_silver.sales_txn"]}` |
| Full rebuild of everything | Pipeline UI → **Full refresh all** (re-reads every landing file) |
| Add a new source table | Copy `src/native/bronze/sales_txn.sql` as a pattern → new Bronze + Silver SQL file → open a PR (the standards gate enforces comments, owners and tests) |
| Add a data-quality rule | Add one `CONSTRAINT <name> EXPECT (<condition>) [ON VIOLATION DROP ROW | FAIL UPDATE]` line, then deploy |
| Find who owns a table / what a column change breaks | Catalog Explorer → *Details* (tags) and *Lineage*; or run `src/ops/impact_analysis.sql` |
| Send failures to ServiceNow | Use the view `v_servicenow_incidents`: (a) ServiceNow pulls it via the SQL Statement API, or (b) a SQL alert on it with a webhook notification destination |

---

## 12. Concepts explained

Each concept below says what it is, why it matters for TJX, and where this repo uses it.

### 12.1 Lakeflow Spark Declarative Pipelines (SDP)
**What:** a declarative framework for building data pipelines. It was formerly called Delta Live Tables (DLT), and the engine is now part of open-source Apache Spark 4.1 as *Spark Declarative Pipelines*. You declare **what** each table contains (a SQL query). The engine then decides **how and in what order** to build them:
- dependency resolution
- incremental processing
- retries
- checkpoints
- data-quality enforcement
- auto-scaling

**Why it matters:** this replaces Talend's hand-built job sequencing, truncate-and-reload logic and external DQ scripts.

**In this repo:** one pipeline, `resources/native_pipeline.yml`, loads every file in `src/native/**` and `src/gold/**`.

### 12.2 The pipeline graph and dependency inference
**What:** SDP parses every `CREATE … AS SELECT … FROM x` statement and builds a graph: an edge from `x` to the new table. Tables run in dependency order, and independent branches run in parallel. You never write a DAG.

**Behaviour you can rely on:**
- A table starts only after all of its inputs have finished in that update.
- If a table fails, its downstream tables are not updated.
- Unrelated branches keep going.

**In this repo:** `gold.fct_daily_store_sales` and `gold.eu_flash_daily_summary` both read `silver.sales_txn`. Silver is built once and consumed twice (TC-1.1).

### 12.3 Streaming tables
**What:** a Delta table fed by a **stream**. Each update processes **only new input since the last update** and remembers its position (a *checkpoint*).

```sql
CREATE OR REFRESH STREAMING TABLE ${bronze_schema}.sales_txn
AS SELECT … FROM STREAM read_files('/Volumes/…/raw/sales', format => 'csv', …);
```
- `STREAM(...)` / `STREAM read_files(...)` means "read incrementally".
- Data is appended. Rows already written are not reprocessed, unless you run a **full refresh**, which clears the table and its checkpoint and rereads everything.

**Use for:** ingestion (Bronze), append-only feeds, and AUTO CDC targets.

**In this repo:**
- every Bronze table
- `silver.store_receipts`
- the AUTO CDC targets `silver.sales_txn`, `dim_store` and `dim_product`

### 12.4 Materialized views (MVs)
**What:** a table whose contents are **always the result of its query**. It looks like a view but is stored as data.

```sql
CREATE OR REFRESH MATERIALIZED VIEW ${gold_schema}.fct_daily_store_sales AS SELECT … GROUP BY ALL;
```
On serverless, each refresh the engine chooses the cheapest correct technique and **logs the choice** in the event log (`planning_information`, shown in `v_table_runs.refresh_technique`):

| Technique | Meaning |
|---|---|
| `NO_OP` | No input changed, so nothing to do |
| `ROW_BASED` / `GROUP_AGGREGATE` / `GENERIC_AGGREGATE` | **Incremental**: only changed rows or groups are recomputed |
| `COMPLETE_RECOMPUTE` | Full recompute. This is chosen when the query can't be incrementalized, e.g. scalar subqueries or `current_date()`, or when it is simply cheaper |

**Use for:** Silver/Gold transformations, joins and aggregates. They handle updates and deletes in the inputs correctly, which append-only streaming tables don't.

**In this repo:** every Gold table. The sales fact refreshed with `GROUP_AGGREGATE` in the incremental test (TC-3.2). The tiny `dq_*` gates use `COMPLETE_RECOMPUTE`, and that is expected.

### 12.5 Flows
**What:** a *flow* is the unit of work that writes into a target table. Most tables have one implicit flow (their `AS SELECT`). You can also declare flows explicitly with `CREATE FLOW`, for example to write several sources into one table or to apply CDC.

The event log reports progress, row counts and DQ per flow. AUTO CDC flows show up as their own nodes, e.g. `sales_txn_dedup` and `dim_store_scd2`.

**In this repo:** three explicit AUTO CDC flows in `src/native/silver/*.sql`.

### 12.6 AUTO CDC (formerly APPLY CHANGES)
**What:** a declarative statement that **upserts** a stream of changes into a target table by key. It replaces hand-written `MERGE`, `ROW_NUMBER()` dedup and SCD2 "expire and insert" logic.

```sql
CREATE OR REFRESH STREAMING TABLE ${silver_schema}.dim_store;          -- target (schema inferred)
CREATE FLOW dim_store_scd2 AS AUTO CDC INTO ${silver_schema}.dim_store
FROM STREAM(stores_standardised)
KEYS (store_nbr)                                   -- business key
SEQUENCE BY STRUCT(load_date, _file_mod_ts)        -- which version is newest (handles late / out-of-order data)
COLUMNS * EXCEPT (_source_file, _file_mod_ts)      -- columns to keep
STORED AS SCD TYPE 2                               -- keep history
TRACK HISTORY ON * EXCEPT (load_date);             -- which column changes create a new version
```

| Clause | Meaning |
|---|---|
| `KEYS` | Columns identifying one entity (a txn, a store) |
| `SEQUENCE BY` | Orders the versions. The highest one wins (SCD1) or becomes current (SCD2). A `STRUCT(...)` sorts by its fields in order, which gives a tie-breaker. **Late or out-of-order rows are placed correctly** |
| `STORED AS SCD TYPE 1` | Keep only the latest version: an upsert. Used for **dedup** of `sales_txn` and for `dim_product` |
| `STORED AS SCD TYPE 2` | Keep every version, with columns **`__START_AT`** and **`__END_AT`** (the `SEQUENCE BY` values). The current row has `__END_AT IS NULL` |
| `TRACK HISTORY ON` | Only changes to these columns create a new SCD2 version |
| `APPLY AS DELETE WHEN` (not used here) | A condition that marks a change as a delete |

**In this repo:** SCD2 is 7 lines against 25 for the hand-written pattern (`docs/comparisons/`). Dedup removed 13,951 duplicates with no ROW_NUMBER code.

### 12.7 Auto Loader and `read_files`
**What:** Auto Loader is Databricks' incremental file ingestion. Used in a streaming table as `STREAM read_files(...)`, it discovers **new files** in a directory or volume, processes each file exactly once, and tracks that in its checkpoint. It scales to millions of files.

```sql
FROM STREAM read_files(
  '/Volumes/${catalog}/${landing_schema}/raw/sales',
  format => 'csv', header => true,
  schema => 'txn_id STRING, txn_ts TIMESTAMP, …, load_date DATE, batch STRING',
  rescuedDataColumn => '_rescued_data')
```

| Option | Meaning |
|---|---|
| `format` | `csv`, `json`, `parquet`, `avro`, `text`, `binaryFile`… |
| `header` | The first CSV line holds the column names |
| `schema` | Explicit schema: types are enforced and drift is controlled (used here) |
| `schemaHints` (alternative) | Infer the schema but force specific column types |
| Partition columns | Folders named `key=value` (`load_date=2026-12-07/batch=main`) automatically become columns |
| `_metadata` | A hidden column with `file_path`, `file_modification_time`, `file_size`… We copy it into `_source_file` and `_file_mod_ts` for lineage, sequencing and batch blocking |

Without `STREAM`, `read_files(...)` is a one-off batch read. The freshness gate uses `read_files(..., format => 'binaryFile')` to **list file metadata only**, without reading the contents.

**In this repo:** every Bronze table. Only the new 10,000-row file was read in TC-3.2.

### 12.8 Rescued data column
**What:** when a value doesn't fit the declared schema (a wrong type, an extra column or a case mismatch), Auto Loader **doesn't fail and doesn't silently drop it**. It puts the offending values as JSON into the rescued data column (`_rescued_data`), and the row still loads.

**Why it matters:** source schema drift becomes visible and recoverable instead of breaking the Monday run.

**In this repo:** `bronze.sales_txn` has `rescuedDataColumn => '_rescued_data'` plus a WARN expectation `no_rescued_data EXPECT (_rescued_data IS NULL)`, so any drift is counted on the dashboard.

### 12.9 Expectations (data-quality rules)
**What:** row-level SQL rules declared with the table. The engine evaluates them as it writes, and records pass/fail counts in the event log.

```sql
CONSTRAINT store_nbr_not_null EXPECT (store_nbr IS NOT NULL) ON VIOLATION DROP ROW
```

| Action | Effect | Used for |
|---|---|---|
| *(none)*, i.e. **warn** | Row is kept and the violation is counted | Monitoring: `store_nbr_2_digit`, `region_accepted` in Bronze |
| `ON VIOLATION DROP ROW` | Row is not written and is counted | Keeping bad rows out of Bronze/Silver |
| `ON VIOLATION FAIL UPDATE` | The update fails. **The table is not refreshed and keeps its last good data** | Data contracts: the EU FLASH variance, unique surrogate keys |

**Multi-row checks** (uniqueness, referential integrity, reconciliation) are written as a small MV that computes a count, with an expectation on that count. See `src/gold/90_dq_checks.sql`.

**Failing before publishing:** the EU FLASH table only refreshes if `eu_flash_variance_within_10pct` passes. When it doesn't, the update fails and leadership never sees the bad number (TC-2.2).

### 12.10 Quarantine pattern
**What:** `DROP ROW` alone loses the bad row. The quarantine pattern keeps it: a second streaming table reads the same source and keeps only the rows that break a rule, plus the names of the rules they failed.

**In this repo:** `bronze.sales_txn_quarantine` holds `failed_rules` (an array), `_source_file` and `_quarantined_at`. The source team gets an actionable list.

### 12.11 Temporary (private) views
**What:** `CREATE TEMPORARY VIEW` inside a pipeline defines an intermediate step that is **not published** to Unity Catalog. It keeps the logic modular without creating extra tables.

**In this repo:**
- `sales_txn_incoming` removes ops-blocked batches.
- `stores_standardised` fixes region capitalisation.

Both feed the AUTO CDC flows.

### 12.12 Pipeline parameters
**What:** key/value pairs in the pipeline's `configuration`. They're referenced in SQL as `${key}` and substituted when the pipeline runs.

**In this repo:**
- `${catalog}`, `${bronze_schema}`, `${silver_schema}`, `${gold_schema}`, `${ops_schema}`, `${landing_schema}`, `${owner_team}`, `${custodian}`
- **The same SQL deploys to dev, stg and prd**, because the bundle sets different values per target.

### 12.13 Publishing to multiple schemas
**What:** one pipeline can write tables into several schemas, by fully qualifying them as `schema.table` (or `catalog.schema.table`). The pipeline's default `schema` setting is only the fallback.

**In this repo:** one pipeline writes Bronze, Silver and Gold into three schemas, so all dependencies stay in one graph.

### 12.14 Pipeline event log
**What:** a structured log of everything the pipeline does:
- updates, with start, end and state
- per-flow progress and row counts
- expectation results
- refresh-technique choices
- errors

With the bundle setting `event_log: {catalog, schema, name}`, it's **published as a Unity Catalog table** (`tjx_<env>_ops.event_log_native`), so you can query it with SQL.

**In this repo:** every ops view, the dashboard and the ServiceNow payload are SQL over this table (TC-1.4).

### 12.15 Serverless pipelines, updates and refresh options
**Serverless:** Databricks manages and auto-scales the compute. It's billed per use, and **incremental MV refresh requires serverless**.

**An *update*** is one run of the pipeline. There are several ways to start one:

| Update type | What runs |
|---|---|
| Normal (`{}`) | Every table, incrementally |
| `full_refresh: true` | Every table, from scratch (streaming tables are cleared and reread) |
| `refresh_selection: [t1, t2]` | **Only** these tables, incrementally. Everything else shows `EXCLUDED` |
| `full_refresh_selection: [t1]` | Only these tables, from scratch |
| `validate_only: true` | Parses and plans the whole graph without processing data. A fast syntax and dependency check, used in CI |

**Retries:** by default, a failed update is retried several times. This repo sets `pipelines.numUpdateRetryAttempts: "0"`, because a data-contract failure is deterministic and retrying only burns compute.

**Development mode** (dev target): faster iteration, cluster reuse, and no automatic retries.

### 12.16 Liquid clustering (`CLUSTER BY` / `CLUSTER BY AUTO`)
**What:** Delta's replacement for partitioning and Z-ORDER. `CLUSTER BY (cols)` co-locates data on those columns. `CLUSTER BY AUTO` lets Databricks choose and evolve the clustering keys from your query patterns.

**In this repo:**
- `CLUSTER BY AUTO` on the high-volume Bronze/Silver tables
- `CLUSTER BY (sales_date, banner_code)` on the sales fact

### 12.17 Lakeflow Jobs: SQL tasks, dependencies, triggers
- **SQL file task:** runs a `.sql` file on a SQL warehouse. Job parameters are available in the file as **named parameter markers** `:catalog`, `:env` and so on. Task-level parameters can pass dynamic values such as `{{job.run_id}}`.
- **Task dependencies** (`depends_on`): a task runs only if its upstream tasks succeeded. That's how a failed freshness gate **skips** the pipeline.
- **File-arrival trigger:** starts the job when new files land in the volume path, with a minimum interval between runs.
- **Queueing + `max_concurrent_runs: 1`:** overlapping triggers wait instead of colliding.
- **Notifications:** email (or webhook destinations such as ServiceNow, Teams or Slack) on failure.
- **Repair run:** re-runs only the failed tasks of a job run.

### 12.18 SQL scripting
**What:** procedural SQL. It's used here so the ops logic stays in SQL with no Python. The constructs used are:

| Construct | Use in this repo |
|---|---|
| `BEGIN … END` compound block | Wraps multiple statements |
| `DECLARE` / `SET` | Variables |
| `FOR row AS SELECT … DO … END FOR`, `WHILE` | Loop over the SLA table, schemas, tables and days |
| `EXECUTE IMMEDIATE` | Dynamic SQL (paths and names built at run time) |
| `IDENTIFIER(expr)` | Use a string expression as a table or schema name safely |
| `SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = …` | Fail the task with a clear message (freshness and standards gates) |
| `DECLARE CONTINUE HANDLER FOR SQLEXCEPTION` | Treat a missing folder as MISSING instead of an error |

> **Tip:** build dynamic SQL strings with **double quotes** outside and single quotes inside (`"… '" || v || "' …"`). Doubling single quotes (`''`) inside a single-quoted string did not survive in our testing.

### 12.19 Unity Catalog governance: comments, tags, lineage, grants
- **Comments:** table descriptions (`COMMENT '…'`) appear in Catalog Explorer and in catalog tools such as Alation.
- **Tags:** key/value labels on tables (`ALTER … SET TAGS`). `apply_governance.sql` sets `tjx_owner`, `tjx_custodian`, `tjx_layer` and `tjx_env`. They're searchable and queryable in `information_schema.table_tags`.
- **Table properties:** `TBLPROPERTIES ('tjx.owner' = …)` in the code. This is the source of truth that the CI gate checks.
- **Lineage:** UC records **table- and column-level lineage automatically** for pipelines, jobs, notebooks, SQL and dashboards. It's visible in Catalog Explorer and queryable in `system.access.table_lineage` / `column_lineage` (`impact_analysis.sql`, TC-4.2). It appears a few minutes after a run.
- **Grants:** `GRANT <privilege> ON <securable> TO <principal>`, with privileges inherited from catalog to schema to table. They require **account-level** principals (`rbac_grants.sql`, TC-4.4).

### 12.20 Declarative Automation Bundles (DABs)
**What:** infrastructure as code for Databricks. `databricks.yml` + `resources/*.yml` declare the pipeline, jobs, dashboard, variables, targets and permissions. `databricks bundle deploy -t <target>` makes the workspace match the files.

| Concept | In this repo |
|---|---|
| **Targets** | `dev`, `stg`, `prd`. The same code with different variables, mode, root path and permissions |
| **Modes** | `development` (prefixes names, pauses triggers) vs `production` |
| **Variables** | `${var.catalog}` etc., overridable with `--var` |
| **Substitutions** | `${bundle.target}`, `${workspace.current_user.userName}`, `${resources.pipelines.native.id}` |
| **Permissions** | Top-level `permissions` apply to every job and pipeline in the target (`CAN_VIEW`, `CAN_RUN`, `CAN_MANAGE`) |
| **run_as** | The identity jobs and pipelines execute as (the prd service principal) |
| **Commands** | `validate`, `deploy`, `run <key>`, `summary`, `destroy` |

### 12.21 AI/BI dashboards in a bundle
The dashboard JSON (`dashboards/*.lvdash.json`) uses **unqualified** view names. The bundle sets `dataset_catalog` and `dataset_schema` per target, so one file works in every environment and every customer workspace.

---

## 13. Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `FRESHNESS GATE FAILED - stale critical source(s)` | Working as designed. Land new data, or run with `--params sla_override_minutes=100000` |
| `Source IP address … is blocked by Databricks IP ACL` | Your machine (or GitHub runner) isn't on the workspace IP allow-list. Use the VPN, or allow-list the runner range |
| Pipeline fails on `eu_flash_variance_within_10pct` | An EU FLASH anomaly was caught. Inspect `gold.dq_eu_flash_variance`, then recover (§11) |
| `PRINCIPAL_DOES_NOT_EXIST` in `rbac_grants` | Groups must be **account-level**. Workspace-local groups can't receive UC grants |
| `impact_analysis.sql` returns no rows | Lineage needs a few minutes after the first run, and needs `system.access` enabled |
| `[PARSE_SYNTAX_ERROR]` in your own dynamic SQL | See the quoting tip in §12.18 |
| `dq_*` MVs always `COMPLETE_RECOMPUTE` | Expected: scalar subqueries and `current_date()` can't be incrementalized. The data is tiny |
| `standards_check` fails after you add a table | Add a `COMMENT` and `TBLPROPERTIES ('tjx.owner', 'tjx.custodian')`. Tags are applied automatically on the next run |
| Deploy warns "root path writable by all workspace users" | Don't deploy stg/prd to `/Workspace/Shared`. The repo uses the deployer's own folder |
| dev job never triggers on file arrival | Development mode pauses triggers. Run it manually, or use stg/prd |
| `cannot create pipeline … not a valid integer` | Pipeline `configuration` values must be plain strings, e.g. `"0"` |

---

## 14. Teardown

```bash
for t in dev stg prd; do databricks bundle destroy -t $t --auto-approve; done
```
```sql
-- per environment (bundle destroy removes the pipeline + its tables, jobs, dashboard; the SQL-created objects stay):
DROP SCHEMA IF EXISTS <catalog>.tjx_dev_gold   CASCADE;
DROP SCHEMA IF EXISTS <catalog>.tjx_dev_silver CASCADE;
DROP SCHEMA IF EXISTS <catalog>.tjx_dev_bronze CASCADE;
DROP SCHEMA IF EXISTS <catalog>.tjx_dev_ops    CASCADE;
DROP SCHEMA IF EXISTS <catalog>.tjx_dev_landing CASCADE;
```

---

## 15. File reference

| Path | Purpose |
|---|---|
| `databricks.yml` | Bundle: variables, dev/stg/prd targets, permissions, run_as |
| `resources/setup_job.yml` | `setup` job + 3 scenario jobs |
| `resources/native_pipeline.yml` | The SDP pipeline: libraries, parameters, event log, notifications |
| `resources/native_job.yml` | `native_run` job: freshness gate → pipeline → tags → standards, plus ops views (always run); file-arrival trigger |
| `resources/ci_job.yml` | `ci_checks`, used by the PR workflow on stg |
| `resources/dashboard.yml` | Ops dashboard |
| `src/setup/00_create_schemas.sql` | Schemas, volume, ops tables, SLA seed |
| `src/setup/10_generate_baseline.sql` | Synthetic CSV generator (pure SQL) |
| `src/setup/20/30/40_*.sql` | Scenarios: append 10k, EU FLASH anomaly, store master changes |
| `src/native/bronze/*.sql` | Bronze streaming tables (Auto Loader, expectations, quarantine) |
| `src/native/silver/*.sql` | Silver: temporary views + AUTO CDC flows (SCD1, SCD2) |
| `src/gold/*.sql` | Gold MVs + DQ gates |
| `src/ops/freshness_gate.sql` | TC-1.2 freshness gate |
| `src/ops/apply_governance.sql` / `standards_check.sql` | UC tags / runtime standards gate |
| `src/ops/observability_views.sql` / `servicenow_payload.sql` | Ops views / ServiceNow JSON |
| `src/ops/impact_analysis.sql` | Lineage impact analysis (`store_nbr`) |
| `src/ops/rbac_grants.sql` | UC grants per role and environment |
| `dashboards/tjx_pipeline_ops.lvdash.json` | AI/BI dashboard definition |
| `ci/check_standards.py` / `ci/changed_tables.py` | Static standards gate / slim-CI table selector |
| `.github/workflows/pr.yml` / `main.yml` | PR checks + stg / promotion to prd |
| `docs/TEST_CASES.md` / `DEMO_SCRIPT.md` / `DBT_vs_SDP.md` | Evidence per test case / timed demo / comparison report |
