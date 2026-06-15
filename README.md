# End-to-End Data Engineering E-Commerce Pipeline

A modern ELT pipeline for e-commerce analytics built with dbt, Snowflake, and Apache Airflow. Raw CSV data is loaded into Snowflake, cleaned and modelled through a medallion architecture, and served as a dimensional model ready for BI tools like Power BI or Tableau.

---

## Tech Stack

| Component | Technology |
|---|---|
| Data Warehouse | Snowflake |
| Transformation | dbt-core + dbt-snowflake |
| Orchestration | Apache Airflow |
| Containerisation | Docker Compose |
| Local Dev DB | DuckDB |

---

## Assumptions & Design Considerations

This pipeline is built on **dbt + Snowflake**, designed for daily batch processing of e-commerce transactional data into analytics-ready marts.

### Assumptions

- **Data Volume:** ~5M+ new rows per day across all source tables, with `order_items` being the highest-volume table. 
- **Ingestion:** Source data lands locally by 6:00 AM daily, partitioned by date under `data/raw/<table>/YYYY-MM-DD/`, and loaded into the Snowflake RAW schema by `scripts/ingest_to_snowflake.py` before dbt runs.
- **Processing:** dbt runs once daily in batch mode. Staging views normalise typos, mixed casing, duplicate rows, and inconsistent date formats before data reaches fact and dimension tables. Fact tables use incremental materialisation to avoid full rebuilds on every run.
- **Use Case:** Designed for data analysts querying `dim_` / `fct_` marts each 
  morning via Power BI for reporting and dashboard workloads. All data is T-1 
  (yesterday's activity available next morning) — this is not a real-time pipeline.

### Design Considerations

This architecture is suited for **small-to-medium scale** e-commerce platforms 
running daily batch workloads on Snowflake.

For higher-volume scenarios or tighter SLAs, the following optimisations should 
be considered:

- **Clustering keys** — as data grows, adding Snowflake clustering keys on `order_date` in `fct_order_items` and `fct_orders` will reduce micro-partition scanning costs on large date-range queries.
- **Warehouse sizing** — Snowflake virtual warehouse size should be reviewed as row counts grow; auto-scaling or a dedicated warehouse per workload type may improve cost-efficiency.
- **Late-arriving data** — the current incremental watermark (`_ingested_at`) captures all rows from each day's file. If source systems backfill historical dates, a reprocessing strategy (e.g. `dbt run --full-refresh` for the affected partition) should be defined.

---

## Architecture
![Alt text](imgs/ecommerce-dbt-project.png)


```
Daily CSV files  (data/raw/<table>/YYYY-MM-DD/)
        │
        ▼  scripts/ingest_to_snowflake.py 
        │
        ▼
  RAW schema (Snowflake)  ── orders_raw, order_items_raw, payments_raw, reviews_raw
        │                    customers + products remain as dbt seeds
        ▼
  STAGING schema ──────────── Incremental models: clean, normalise, deduplicate
        │                    (only new rows processed each run)
        ▼
  MARTS schema ────────────── Incremental facts + full-refresh dimensions
        │
        ▼
  BI Layer (Power BI / Tableau)
```

---

## Data Model

The project follows a **medallion (3-layer) architecture**:

### Staging Layer (`STAGING` schema)

Cleans and normalises raw data. One model per source entity. Transactional models (`stg_orders`, `stg_order_items`, `stg_payments`, `stg_reviews`) are **incremental** — only new rows from each day's ingestion are processed. Reference models (`stg_customers`, `stg_products`) are views backed by dbt seeds.

| Model | Description |
|---|---|
| `stg_customers` | Normalises names and state abbreviations, deduplicates |
| `stg_orders` | Parses 7+ date formats, normalises statuses and channels |
| `stg_products` | Standardises categories (handles 40+ typos), calculates margins |
| `stg_payments` | Validates payment types and statuses, enforces 1:1 with orders |
| `stg_reviews` | Validates ratings (1–5) and sentiment, enforces 1:1 with orders |
| `stg_order_items` | Generates surrogate keys, calculates line totals and discount % |

### Marts Layer (`MARTS` schema — Tables)

Dimensional model optimised for analytics and BI consumption.

**Fact Tables**

| Model | Grain | Description |
|---|---|---|
| `fct_order_items` | One row per line item | Central fact: quantities, prices, discounts, profit |
| `fct_orders` | One row per order | Order totals, payment, review, and shipping metrics |

**Dimension Tables**

| Model | Description |
|---|---|
| `dim_customers` | Customer attributes + derived segment (No Orders / One-Time / Repeat / Loyal) |
| `dim_products` | Product attributes + price band, margin, missing-data flag |
| `dim_date` | Calendar spine with year/quarter/month/week/day attributes and `is_weekend` |

---

## Project Structure

```
dwh-project/
├── data/
│   └── raw/                        # Date-partitioned daily file drops (gitignored)
│       ├── orders/2026-06-14/orders.csv
│       ├── order_items/...
│       ├── payments/...
│       └── reviews/...
├── scripts/
│   └── ingest_to_snowflake.py      # Loads daily partitions into Snowflake RAW
├── dags/
│   └── ecommerce_pipeline_dag.py   # Airflow DAG
├── ecommerce_pipeline/             # dbt project root
│   ├── models/
│   │   ├── staging/                # Incremental staging models + sources.yml + schema.yml
│   │   └── marts/                  # Fact & dimension tables + schema.yml
│   ├── seeds/                      # Static reference CSVs (customers, products)
│   ├── macros/                     # Custom dbt macros
│   ├── snapshots/
│   ├── tests/
│   ├── dbt_project.yml
│   └── packages.yml
├── docker-compose.yml              # Airflow + PostgreSQL services
├── Dockerfile                      # Airflow image with dbt pre-installed
├── .env.example                    # Required environment variables
└── README.md
```

---

## Getting Started

### Prerequisites

- Docker and Docker Compose
- A Snowflake account with a warehouse, database, and role ready

### 1. Configure environment variables

```bash
cp .env.example .env
# Edit .env and fill in your Snowflake credentials
```

### 2. Start Airflow

```bash
docker-compose up airflow-init   # Initialise Airflow DB (first time only)
docker-compose up -d             # Start scheduler + webserver
```

Airflow UI will be available at `http://localhost:8080` .

### 3. Load the initial data partition

```bash
# Place CSV files in data/raw/<table>/YYYY-MM-DD/ then run:
python scripts/ingest_to_snowflake.py --date 2026-06-14
```

### 4. Run dbt manually (optional)

```bash
cd ecommerce_pipeline

dbt deps                          # Install packages
dbt seed --select customers products  # Load reference tables into RAW schema
dbt run --full-refresh            # First run: build all models from scratch
dbt test                          # Validate all layers

# On subsequent days, after ingesting the new partition:
dbt run                           # Incremental run — only processes new rows
```

---

## DAG Orchestration

**DAG ID:** `ecommerce_pipeline`  
**Schedule:** Daily at 06:00 UTC  
**Catchup:** Disabled | **Max active runs:** 1

```
ingest_raw_files   (scripts/ingest_to_snowflake.py --date {{ ds }})
    └── source_freshness   (dbt source freshness check)
            └── dbt_deps
                    └── seed_reference   (customers + products seeds only)
                            └── [staging models in parallel]
                                    stg_customers, stg_orders, stg_products,
                                    stg_payments, stg_reviews, stg_order_items
                                        └── test_staging
                                                └── [mart models in parallel]
                                                        dim_date, dim_customers, dim_products,
                                                        fct_orders, fct_order_items
                                                            └── test_marts
```

---

## Data Quality & Testing

- **Built-in dbt tests:** `unique`, `not_null`, `relationships`, `accepted_values` on all key columns
- **dbt_expectations:** Regex validation, numeric range checks, set membership tests
- **Data quality flags:** Models expose `has_missing_data` and `is_discounted` columns so downstream consumers can filter suspect rows without losing them
- **Test sequencing:** Staging tests must pass before mart models build; mart tests validate the final layer

---

## Environment Variables

| Variable | Description | Default |
|---|---|---|
| `SNOWFLAKE_ACCOUNT` | Snowflake account identifier | — |
| `SNOWFLAKE_USER` | Snowflake username | — |
| `SNOWFLAKE_PASSWORD` | Snowflake password | — |
| `SNOWFLAKE_ROLE` | Role to use | `ACCOUNTADMIN` |
| `SNOWFLAKE_WAREHOUSE` | Virtual warehouse | `COMPUTE_WH` |
| `SNOWFLAKE_DATABASE` | Target database | `ECOMMERCE` |
| `SNOWFLAKE_SCHEMA` | Default schema | `PROD` |
