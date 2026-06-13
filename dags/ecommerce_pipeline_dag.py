"""
Airflow DAG: ecommerce_pipeline

Orchestrates the dbt + Snowflake ecommerce pipeline daily.

Task execution order:
  dbt_deps
    -> seed_all
    -> stg_* models  [6 tasks, parallel]
    -> test_staging
    -> dim_* / fct_* models  [5 tasks, parallel]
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
    description="dbt seed → staging → test → marts → test on Snowflake",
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

    # Layer 0: install packages
    deps = dbt_task("dbt_deps", "deps")

    # Layer 1: load raw CSV seeds
    seed_all = dbt_task("seed_all", "seed")

    # Layer 2: staging views (run in parallel)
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

    # Layer 3: mart tables (run in parallel)
    dim_date        = dbt_task("run_dim_date",        "run --select dim_date")
    dim_customers   = dbt_task("run_dim_customers",   "run --select dim_customers")
    dim_products    = dbt_task("run_dim_products",    "run --select dim_products")
    fct_orders      = dbt_task("run_fct_orders",      "run --select fct_orders")
    fct_order_items = dbt_task("run_fct_order_items", "run --select fct_order_items")

    mart_models = [dim_date, dim_customers, dim_products, fct_orders, fct_order_items]

    # Layer 3b: test marts
    test_marts = dbt_task("test_marts", "test --select marts")

    # Dependency chain
    deps >> seed_all >> staging_models >> test_staging >> mart_models >> test_marts