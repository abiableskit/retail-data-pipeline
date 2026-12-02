# 🏗️ Retail Data Pipeline: ELT with Python, DuckDB and dbt

A batch **ELT pipeline** that takes messy daily order exports from an online shop and turns them into a tested, analytics-ready **star schema**. It uses the same layered approach as a modern data stack (landing → raw → staging → marts), runs entirely on a laptop, and feeds the [Sales Analytics Dashboard](https://github.com/abiableskit/sales-analytics-dashboard).

![Python](https://img.shields.io/badge/python-3.11%2B-blue) ![dbt](https://img.shields.io/badge/dbt-1.9%2B-FF694B) ![DuckDB](https://img.shields.io/badge/DuckDB-warehouse-FFF000)

## Architecture
```mermaid
flowchart LR
    S[Source system<br/>daily JSONL exports] -->|extract| L[(landing/)]
    L -->|validate + load<br/>pipeline/ingest.py| R[(raw.orders)]
    L -->|bad records| Q[(raw.quarantine)]
    R -->|dbt| STG[staging<br/>stg_orders · stg_products]
    STG -->|dbt| M[marts<br/>fct_orders · dim_customers<br/>dim_products · agg_daily_sales]
    M --> D[Sales Analytics Dashboard]
```

## What it handles
The simulated source produces the kinds of problems real data has, and each stage deals with them:

| Problem in the source data | Where it is handled | How |
|---|---|---|
| Corrupted JSON lines | Ingestion | Sent to `raw.quarantine` with the reason; the rest of the file still loads |
| Missing customer IDs, negative quantities | Ingestion | Schema validation, then quarantine |
| 3 different timestamp formats | Ingestion | Parsed into a single `TIMESTAMP` type |
| Orders re-sent with an updated status | `stg_orders` | Window function keeps the latest version of each order |
| `north`, ` North `, `NORTH` | `stg_orders` | Trimmed and case-normalised |
| SKUs missing from the product catalog | dbt test | `relationships` test raises a **warning**, and the rows are excluded from the facts |
| Re-running the same files | Ingestion | A load manifest makes runs **idempotent** |

## Results of a full run
```
Raw rows               40,869
Quarantined rows       374     (195 missing customer_id · 113 bad quantity · 66 malformed JSON)
Orders in fct_orders   40,387
Customers              14,034
dbt build              PASS=29  WARN=1 (87 unknown SKUs flagged)  ERROR=0
```

## Engineering highlights
- **Incremental model**: `fct_orders` only processes newly loaded rows and uses `delete+insert` on `order_id`, so updated orders replace the old version
- **30 dbt nodes with 22 data tests**: `unique`, `not_null`, `accepted_values`, `relationships`, a custom generic test (`is_positive`) and singular tests, including one that **reconciles the aggregate mart with the fact table**
- **Atomic, idempotent loads**: each file's rows, quarantine entries and manifest entry are committed in one transaction
- **Performance**: bulk-loading through DataFrames made ingestion of about 41K records **about 30× faster** than row-by-row inserts (75s down to 2.4s)
- **Observability**: timed, logged steps and a run report with quarantine reasons
- **Automation**: GitHub Actions runs the tests, a full pipeline run and an idempotency re-run on every push, plus a nightly schedule; the warehouse is uploaded as a build artifact
- **Containerised**: `docker run` executes the whole pipeline

## Quick start
```bash
python -m venv .venv && source .venv/bin/activate
make install
make run          # generate → ingest → dbt build → report  (about 15 seconds)
make test
make docs         # dbt documentation site with a lineage graph
```
Docker:
```bash
docker build -t retail-pipeline . && docker run -v $(pwd)/data:/data retail-pipeline
```
Query the warehouse:
```bash
duckdb data/warehouse.duckdb "select region, sum(revenue) from marts.agg_daily_sales group by 1 order by 2 desc"
```

## Project structure
```
pipeline/
  source.py     # simulated source system (messy on purpose)
  ingest.py     # validated, idempotent extract-load into raw
  run.py        # orchestrator CLI: generate | ingest | transform | report | all
transform/      # dbt project
  models/staging/  stg_orders, stg_products (+ tests)
  models/marts/    fct_orders (incremental), dim_customers, dim_products, agg_daily_sales, sales_orders
  tests/           singular reconciliation and business-rule tests
  macros/          custom generic test, schema naming
tests/          # pytest: validation, ingestion idempotency, end-to-end incremental run
```

## Possible next steps
Orchestrate with Airflow or Dagster · land files in S3 or GCS and load into BigQuery or Snowflake · dbt snapshots for slowly changing dimensions (SCD2) · source freshness alerts · Great Expectations profiling
