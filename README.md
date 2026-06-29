# End-to-End Data Engineering E-Commerce Pipeline

A production-grade ELT pipeline for e-commerce analytics built with dbt, Snowflake, and Apache Airflow. A Python data generator simulates daily batch activity, CSVs are loaded into Snowflake RAW in append mode, cleaned and modelled through a medallion architecture, and served as a dimensional model ready for BI tools like Power BI or Tableau.

---

## Tech Stack

| Component | Technology |
|---|---|
| Data Warehouse | Snowflake |
| Transformation | dbt-core + dbt-snowflake |
| Orchestration | Apache Airflow (Docker) |
| Containerisation | Docker Compose |
| Data Generation | Python + Faker |

---

## Architecture

![Pipeline Architecture](imgs/ecommerce-dbt-project.png)

---

## How It Works

Each day the pipeline runs in four stages:

1. **Generate** — `scripts/generator.py` creates realistic CSV files for the day: orders, order items, payments, reviews, new customers, and new products. Referential integrity is guaranteed by reading previously generated IDs from local date-partitioned CSVs.
2. **Ingest** — `scripts/ingest_to_snowflake.py` appends each CSV into the corresponding `*_RAW` table in Snowflake's `RAW` schema, adding an `_ingested_at` timestamp for watermarking.
3. **Transform** — dbt processes only new rows (incremental models for transactional tables) and rebuilds reference dimensions (customers, products, date) from the full history.
4. **Test** — dbt tests run after each layer. Staging tests must pass before marts build.

---

## Data Model

The project follows a **medallion (3-layer) architecture**.

### Raw Layer (`RAW` schema)

Six append-only tables populated daily by the ingest script.

| Table | Description |
|---|---|
| `ORDERS_RAW` | One row per order placed |
| `ORDER_ITEMS_RAW` | One row per line item within an order |
| `PAYMENTS_RAW` | One payment per order (1:1) |
| `REVIEWS_RAW` | One review per order (~35% of orders) |
| `CUSTOMERS_RAW` | New customer signups per day |
| `PRODUCTS_RAW` | New product catalog entries per day |

### Staging Layer (`STAGING` schema)

Cleans and normalises raw data — typos, mixed casing, inconsistent date formats, duplicate rows. One model per source entity.

| Model | Materialisation | Description |
|---|---|---|
| `stg_orders` | Incremental | Parses 7+ date formats, normalises statuses and channels |
| `stg_order_items` | Incremental | Generates surrogate keys, calculates line totals and discount % |
| `stg_payments` | Incremental | Normalises payment types and statuses, enforces 1:1 with orders |
| `stg_reviews` | Incremental | Validates ratings (1–5), derives sentiment, handles verified_purchase variants |
| `stg_customers` | View | Normalises names and state abbreviations, deduplicates across all history |
| `stg_products` | View | Standardises categories (40+ typo variants), calculates gross margin |

Transactional models filter on `_ingested_at > max(ingested_at)` so each run processes only new rows. `stg_customers` and `stg_products` are views so they always deduplicate across the full accumulated history.

### Marts Layer (`PROD` schema)

Dimensional model optimised for BI consumption.

**Fact Tables (incremental)**

| Model | Grain | Description |
|---|---|---|
| `fct_order_items` | One row per line item | Central fact: quantity, unit price, discounts, line cost, gross profit |
| `fct_orders` | One row per order | Order totals, payment attributes, review attributes, shipping metrics |

**Dimension Tables (full-refresh)**

| Model | Description |
|---|---|
| `dim_customers` | Customer attributes + derived segment (No Orders / One-Time / Repeat / Loyal) |
| `dim_products` | Catalog attributes + price band, margin %, missing-data flag |
| `dim_date` | Calendar spine with year / quarter / month / week / day attributes and `is_weekend` |

---

## Project Structure

```
dwh-project/
├── data/                               # Date-partitioned daily file drops (gitignored)
│   ├── orders/2026-06-27/orders.csv
│   ├── order_items/2026-06-27/
│   ├── payments/2026-06-27/
│   ├── reviews/2026-06-27/
│   ├── customers/2026-06-27/
│   └── products/2026-06-27/
├── scripts/
│   ├── generator.py                    # Generates realistic daily CSV files
│   └── ingest_to_snowflake.py          # Appends daily partitions into Snowflake RAW
├── dags/
│   └── ecommerce_pipeline_dag.py       # Airflow DAG (daily at 06:00 UTC)
├── ecommerce_pipeline/                 # dbt project root
│   ├── models/
│   │   ├── staging/                    # Incremental + view staging models
│   │   │   ├── sources.yml             # RAW source definitions + freshness checks
│   │   │   └── schema.yml              # Column-level tests for all staging models
│   │   └── marts/                      # Fact & dimension tables
│   │       └── schema.yml
│   ├── macros/
│   │   ├── generate_schema_name.sql
│   │   └── parse_messy_date.sql
│   ├── packages.yml                    # dbt-expectations
│   └── dbt_project.yml
├── docker-compose.yml                  # Airflow + PostgreSQL services
├── Dockerfile                          # Airflow image with dbt pre-installed
├── requirements.txt                    # Python dependencies for scripts
├── .env.example                        # Required environment variables template
└── README.md
```

---

## Getting Started

### Prerequisites

- Docker and Docker Compose
- A Snowflake account with a database, warehouse, and role

### 1. Clone and configure

```bash
git clone <repo-url>
cd dwh-project
cp .env.example .env
# Fill in your Snowflake credentials in .env
```

### 2. Start Airflow

```bash
docker-compose up airflow-init   # Initialise Airflow DB (first time only)
docker-compose up -d             # Start scheduler + webserver
```

Airflow UI: `http://localhost:8080` (user: `admin`, password: `admin`)

### 3. Bootstrap the first day manually

```bash
# Generate today's data
python scripts/generator.py --date 2026-06-27

# Load into Snowflake RAW
python scripts/ingest_to_snowflake.py --date 2026-06-27

# Build all dbt models from scratch (first run)
cd ecommerce_pipeline
dbt deps
dbt run --full-refresh
dbt test
```

### 4. Let the DAG take over

From the next day onwards, enable the `ecommerce_pipeline` DAG in Airflow. It runs daily at 06:00 UTC and handles generation, ingestion, and transformation automatically.

---

## DAG Orchestration

**DAG ID:** `ecommerce_pipeline`
**Schedule:** Daily at 06:00 UTC
**Catchup:** Disabled | **Max active runs:** 1

```
generate_data        (generator.py --date {{ ds }})
  └── ingest_raw_files   (ingest_to_snowflake.py --date {{ ds }})
        └── source_freshness   (dbt source freshness check)
              └── dbt_deps
                    └── [staging models — parallel]
                          stg_customers, stg_orders, stg_products,
                          stg_payments, stg_reviews, stg_order_items
                            └── test_staging
                                  └── [mart models — parallel]
                                        dim_date, dim_customers, dim_products,
                                        fct_orders, fct_order_items
                                          └── test_marts
```

---

## Data Generation

`scripts/generator.py` simulates realistic production-grade volumes and intentional messiness that the staging layer normalises:

| Table | Daily Volume |
|---|---|
| Orders | 800–1,200 |
| Order items | ~3,500–5,000 (2–6 items/order) |
| Payments | 1:1 with orders |
| Reviews | ~35% of orders (~300–420) |
| New customers | 50–100 |
| New products | 5–15 |

Messiness introduced: mixed date formats (7 variants), typos in statuses/channels/payment types/categories, mixed casing, nullable fields.

Run for a specific date or override order volume:
```bash
python scripts/generator.py --date 2026-06-28
python scripts/generator.py --date 2026-06-28 --orders 1000
```

---

## Data Quality & Testing

- **dbt built-in tests:** `unique`, `not_null`, `relationships`, `accepted_values` on all key columns across both layers
- **dbt_expectations:** Numeric range checks, regex validation (`payment_id` format), set membership
- **Source freshness:** All 6 RAW tables have freshness checks — warn after 25h, error after 49h
- **Quality flags:** Models expose `has_missing_data` and `is_discounted` columns so downstream consumers can filter suspect rows without dropping them
- **Test sequencing:** Staging tests gate mart builds; mart tests validate the final layer

---

## Scalability & Production Readiness
 
This project is designed with scale in mind. Below are the decisions made to ensure the pipeline remains performant and reliable as data volumes grow.
 
### Ingestion Layer
 
- **Chunked loading over full-file reads:** For large CSV files (GBs), the ingest script avoids loading entire files into memory. Data is processed in chunks and streamed into Snowflake, keeping memory footprint constant regardless of file size.
- **Snowflake COPY INTO over row-by-row inserts:** Bulk loading via `COPY INTO` from a Snowflake stage is orders of magnitude faster than inserting row-by-row and is Snowflake's recommended pattern for large file ingestion.
### Transformation Layer (dbt + Snowflake)
 
- **Incremental models over full refresh:** All transactional models (`stg_orders`, `fct_orders`, `fct_order_items`, etc.) use `materialized='incremental'` with a watermark on `_ingested_at`. Only new rows are processed each run — the pipeline does not reprocess the entire history daily, keeping compute costs low as the dataset grows.
- **Views for reference tables:** `stg_customers` and `stg_products` are views that always deduplicate across full history without materialising redundant data.
- **Clustering keys on Snowflake tables:** Fact tables are clustered on high-cardinality filter columns (`order_date`, `_ingested_at`) to enable partition pruning and avoid full table scans on large datasets.
- **Pushdown predicates:** dbt incremental logic filters at the SQL level, letting Snowflake's query optimiser prune micro-partitions before scanning — critical for tables with hundreds of millions of rows.
### Orchestration Layer (Airflow)
 
- **Parallel task execution:** Staging models and mart models run in parallel task groups rather than sequentially. A failure in one table (e.g. `stg_reviews`) does not block unrelated tables (e.g. `stg_orders`) from processing.
- **Retries with backoff:** All tasks are configured with `retries=3` and `retry_delay` to handle transient failures (network blips, Snowflake warehouse cold starts) without manual intervention.
- **Execution timeouts:** Tasks have `execution_timeout` set to prevent hung tasks from blocking the entire DAG indefinitely.
- **`catchup=False` + `max_active_runs=1`:** Prevents runaway backfill cascades and ensures only one pipeline instance runs at a time, avoiding race conditions on Snowflake tables.
### Warehouse Sizing Strategy
 
| Workload | Warehouse Size | Rationale |
|---|---|---|
| Ingestion (COPY INTO) | X-Small | Low compute, I/O bound |
| dbt transformations | Small–Medium | Scales with daily volume |
| BI / reporting queries | X-Small | Concurrent, short-lived queries |
 
Separate warehouses per workload ensure a heavy dbt run does not compete with live dashboard queries for compute resources.
 
### What Would Change at 10× Scale
 
| Current | At Scale |
|---|---|
| Python + Faker CSV generator | Real source system connectors (Fivetran, Airbyte) |
| Local CSV files | S3/GCS data lake with partitioned Parquet |
| Snowflake X-Small warehouse | Auto-scaling warehouse clusters |
| Single Airflow instance (Docker) | Managed Airflow (MWAA or Astronomer) |
| Daily batch | Near-real-time with Kafka + micro-batch |
 
---

## Assumptions & Design Decisions

- **T-1 pipeline:** Data is available next morning. Not a real-time system.
- **Append-only RAW:** Each day's CSV is appended to RAW tables. Deduplication happens at the staging layer via `ROW_NUMBER() OVER (PARTITION BY <pk> ORDER BY ingested_at DESC)`.
- **Incremental watermark:** `_ingested_at::TIMESTAMP_NTZ > max(ingested_at)` — safe because `_ingested_at` is set at load time (UTC) by the ingest script.
- **Late-arriving data:** If a historical partition is reloaded, it will produce duplicates in RAW. Run `dbt run --full-refresh --select <model>` to reprocess.
- **Customers/products as views:** These reference tables need full cross-history dedup to pick the latest version of each record, so they remain views over the full accumulated RAW table rather than incremental tables.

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
| `SNOWFLAKE_SCHEMA` | dbt target schema | `PROD` |
