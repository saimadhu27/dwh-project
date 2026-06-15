"""
Airflow DAG: ecommerce_pipeline

Orchestrates the daily ingestion + dbt pipeline on Snowflake.

Task execution order:
  ingest_raw_files          # load date-partitioned CSVs into Snowflake RAW
    -> source_freshness     # dbt source freshness check
    -> dbt_deps
      -> seed_reference     # dbt seed: customers + products (static reference data)
        -> stg_* models  [6 tasks, parallel]  -- transactional: incremental; reference: view
          -> test_staging
            -> dim_* / fct_* models  [5 tasks, parallel]  -- facts: incremental; dims: full-refresh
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
    schedule_interval="0 6 * * *",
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

    # Layer 0: ingest yesterday's CSV partition into Snowflake RAW
    # {{ ds }} is the Airflow logical date (the day being processed, i.e. yesterday for a daily DAG)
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

    # Layer 2: seed static reference tables (customers + products only)
    seed_reference = dbt_task("seed_reference", "seed --select customers products")

    # Layer 3: staging models (run in parallel)
    # Transactional models (orders, order_items, payments, reviews) are now incremental.
    # Reference models (customers, products) remain views backed by seeds.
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

    # Layer 3b: test staging before building marts
    test_staging = dbt_task("test_staging", "test --select staging")

    # Layer 4: mart models (run in parallel)
    # fct_orders and fct_order_items are incremental; dim_* are full-refresh tables.
    dim_date        = dbt_task("run_dim_date",        "run --select dim_date")
    dim_customers   = dbt_task("run_dim_customers",   "run --select dim_customers")
    dim_products    = dbt_task("run_dim_products",    "run --select dim_products")
    fct_orders      = dbt_task("run_fct_orders",      "run --select fct_orders")
    fct_order_items = dbt_task("run_fct_order_items", "run --select fct_order_items")

    mart_models = [dim_date, dim_customers, dim_products, fct_orders, fct_order_items]

    # Layer 4b: test marts
    test_marts = dbt_task("test_marts", "test --select marts")

    # Dependency chain
    ingest_raw_files >> source_freshness >> deps >> seed_reference >> staging_models >> test_staging >> mart_models >> test_marts