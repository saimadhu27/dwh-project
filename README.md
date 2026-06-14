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
| dbt Packages | dbt_expectations, dbt_date |
| Local Dev DB | DuckDB |

---

## Architecture

```
CSV Seeds (raw data)
        │
        ▼
  RAW schema (Snowflake)
        │
        ▼
  STAGING schema ──── Views: clean, normalise, deduplicate
        │
        ▼
  MARTS schema ─────── Tables: dimensional model (facts + dims)
        │
        ▼
  BI Layer (Power BI / Tableau)
```

---

## Data Model

The project follows a **medallion (3-layer) architecture**:

### Staging Layer (`STAGING` schema — Views)

Cleans and normalises raw seed data. One model per source entity.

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
├── dags/
│   └── ecommerce_pipeline_dag.py   # Airflow DAG
├── ecommerce_pipeline/             # dbt project root
│   ├── models/
│   │   ├── staging/                # Staging views + schema.yml
│   │   └── marts/                  # Fact & dimension tables + schema.yml
│   ├── seeds/                      # Raw CSV source files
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

### 3. Run dbt manually (optional)

```bash
cd ecommerce_pipeline

dbt deps                 # Install packages
dbt seed                 # Load CSV files into RAW schema
dbt run --select staging # Build staging views
dbt test --select staging
dbt run --select marts   # Build mart tables
dbt test --select marts
```

---

## DAG Orchestration

**DAG ID:** `ecommerce_pipeline`  
**Schedule:** Daily at 06:00 UTC  
**Catchup:** Disabled | **Max active runs:** 1

```
dbt_deps
    └── seed_all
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
