"""
Airflow DAG: ecommerce_pipeline

Orchestrates the daily ingestion + dbt pipeline on Snowflake.

Task execution order:
  generate_data             # generate date-partitioned CSV files for the logical date
    -> ingest_raw_files     # append CSVs into Snowflake RAW (append mode)
      -> source_freshness   # dbt source freshness check
      -> dbt_deps
        -> stg_* models  [6 tasks, parallel]
            stg_orders / stg_order_items / stg_payments / stg_reviews: incremental
            stg_customers / stg_products: views (full dedup across all history)
          -> test_staging
            -> dim_* / fct_* models  [5 tasks, parallel]
                fct_orders / fct_order_items: incremental; dim_*: full-refresh tables
              -> mart_revenue_summary  # full-refresh; depends on fct_orders + fct_order_items + dim_products
                -> test_marts
"""

from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

DBT_BIN      = "/home/airflow/.local/bin/dbt"
PROJECT_DIR  = "/opt/airflow/ecommerce_pipeline"
PROFILES_DIR = "/opt/airflow/dbt_profiles"
SCRIPTS_DIR  = "/opt/airflow/scripts"
DBT_TARGET   = "prod"

SNOWFLAKE_ENV = {
    "SNOWFLAKE_ACCOUNT":   os.environ.get("SNOWFLAKE_ACCOUNT", ""),
    "SNOWFLAKE_USER":      os.environ.get("SNOWFLAKE_USER", ""),
    "SNOWFLAKE_PASSWORD":  os.environ.get("SNOWFLAKE_PASSWORD", ""),
    "SNOWFLAKE_ROLE":      os.environ.get("SNOWFLAKE_ROLE", "SYSADMIN"),
    "SNOWFLAKE_WAREHOUSE": os.environ.get("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
    "SNOWFLAKE_DATABASE":  os.environ.get("SNOWFLAKE_DATABASE", "ECOMMERCE"),
    "SNOWFLAKE_SCHEMA":    os.environ.get("SNOWFLAKE_SCHEMA", "PROD"),
}

# Flags come AFTER the subcommand, not before it
DBT_FLAGS = (
    f"--project-dir {PROJECT_DIR} "
    f"--profiles-dir {PROFILES_DIR} "
    f"--target {DBT_TARGET} "
    "--no-use-colors"
)

default_args = {
    "owner":            "data-engineering",
    "depends_on_past":  False,
    "email_on_failure": False,
    "email_on_retry":   False,
    "retries":          1,
    "retry_delay":      timedelta(minutes=5),
}

with DAG(
    dag_id="ecommerce_pipeline",
    description="ingest CSVs → RAW → dbt incremental staging → test → marts → test on Snowflake",
    schedule_interval="0 16 * * *",
    start_date=datetime(2025, 1, 1),
    catchup=False,
    default_args=default_args,
    tags=["dbt", "snowflake", "ecommerce"],
    max_active_runs=1,
) as dag:

    def dbt_task(task_id: str, dbt_subcommand: str) -> BashOperator:
        # subcommand first, then flags: `dbt run --select x --project-dir ...`
        return BashOperator(
            task_id=task_id,
            bash_command=f"{DBT_BIN} {dbt_subcommand} {DBT_FLAGS}",
            env={**os.environ, **SNOWFLAKE_ENV},
            append_env=False,
        )

    # Layer 0: generate CSV files for the logical date
    # {{ ds }} is the Airflow logical date (YYYY-MM-DD of the day being processed)
    generate_data = BashOperator(
        task_id="generate_data",
        bash_command=f"python {SCRIPTS_DIR}/generator.py --date {{{{ ds }}}}",
        env={**os.environ, **SNOWFLAKE_ENV},
        append_env=False,
    )

    # Layer 0b: append the generated CSV partition into Snowflake RAW
    ingest_raw_files = BashOperator(
        task_id="ingest_raw_files",
        bash_command=f"python {SCRIPTS_DIR}/ingest_to_snowflake.py --date {{{{ ds }}}}",
        env={**os.environ, **SNOWFLAKE_ENV},
        append_env=False,
    )

    # Layer 0b: verify source freshness before proceeding
    source_freshness = dbt_task("source_freshness", "source freshness")

    # Layer 1: install packages
    deps = dbt_task("dbt_deps", "deps")

    # Layer 2: staging models (run in parallel)
    # Transactional models are incremental; customers/products are views with full dedup.
    stg_customers   = dbt_task("run_stg_customers",   "run --select stg_customers")
    stg_orders      = dbt_task("run_stg_orders",      "run --select stg_orders")
    stg_products    = dbt_task("run_stg_products",    "run --select stg_products")
    stg_payments    = dbt_task("run_stg_payments",    "run --select stg_payments")
    stg_reviews     = dbt_task("run_stg_reviews",     "run --select stg_reviews")
    stg_order_items = dbt_task("run_stg_order_items", "run --select stg_order_items")

    staging_models = [
        stg_customers, stg_orders, stg_products,
        stg_payments, stg_reviews, stg_order_items,
    ]

    # Layer 2b: test staging before building marts
    test_staging = dbt_task("test_staging", "test --select staging")

    # Layer 3: mart models (run in parallel)
    # fct_orders and fct_order_items are incremental; dim_* are full-refresh tables.
    dim_date        = dbt_task("run_dim_date",        "run --select dim_date")
    dim_customers   = dbt_task("run_dim_customers",   "run --select dim_customers")
    dim_products    = dbt_task("run_dim_products",    "run --select dim_products")
    fct_orders      = dbt_task("run_fct_orders",      "run --select fct_orders")
    fct_order_items = dbt_task("run_fct_order_items", "run --select fct_order_items")

    mart_models = [dim_date, dim_customers, dim_products, fct_orders, fct_order_items]

    # Layer 3b: mart_revenue_summary depends on fct_orders + fct_order_items + dim_products
    mart_revenue_summary = dbt_task(
        "run_mart_revenue_summary", "run --select mart_revenue_summary"
    )

    # Layer 3c: test marts
    test_marts = dbt_task("test_marts", "test --select marts")

    # Dependency chain
    generate_data >> ingest_raw_files >> source_freshness >> deps >> staging_models >> test_staging >> mart_models >> mart_revenue_summary >> test_marts