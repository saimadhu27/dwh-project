"""
ingest_to_snowflake.py

Loads date-partitioned CSV files from data/raw/<table>/<date>/ into
Snowflake RAW schema as append-only tables. Adds _ingested_at metadata
column so dbt incremental models can use it as a watermark.

Usage:
    python scripts/ingest_to_snowflake.py              # loads yesterday's partition
    python scripts/ingest_to_snowflake.py --date 2026-06-14
    python scripts/ingest_to_snowflake.py --date 2026-06-14 --table orders
"""

import argparse
import os
import sys
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import snowflake.connector
from dotenv import load_dotenv
from snowflake.connector.pandas_tools import write_pandas

# Tables that land as daily files. Customers and products remain as dbt seeds.
TRANSACTIONAL_TABLES = ["orders", "order_items", "payments", "reviews", "customers", "products"]

# When running locally: PROJECT_ROOT is the repo root (two levels up from scripts/).
# When running inside Docker (/opt/airflow/scripts/): data is at /opt/airflow/data/.
_repo_root = Path(__file__).resolve().parent.parent
PROJECT_ROOT = Path("/opt/airflow") if Path("/opt/airflow").exists() else _repo_root
DATA_ROOT = PROJECT_ROOT / "data" 


def get_snowflake_conn():
    load_dotenv(_repo_root / ".env")
    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        role=os.environ.get("SNOWFLAKE_ROLE", "SYSADMIN"),
        warehouse=os.environ.get("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"),
        database=os.environ["SNOWFLAKE_DATABASE"],
        schema="RAW",
    )


def ensure_table(cursor, table_name: str, df: pd.DataFrame):
    """Create the raw table if it doesn't exist, inferring columns from the DataFrame."""
    type_map = {
        "int64": "NUMBER",
        "float64": "FLOAT",
        "bool": "BOOLEAN",
        "object": "VARCHAR",
        "datetime64[ns]": "TIMESTAMP_NTZ",
        "datetime64[us]": "TIMESTAMP_NTZ",
        "datetime64[ns, UTC]": "TIMESTAMP_NTZ",
        "datetime64[us, UTC]": "TIMESTAMP_NTZ",
    }
    col_defs = []
    for col, dtype in df.dtypes.items():
        sf_type = type_map.get(str(dtype), "VARCHAR")
        col_defs.append(f'  "{col.upper()}" {sf_type}')
    ddl = f'CREATE TABLE IF NOT EXISTS "{table_name.upper()}_RAW" (\n' + ",\n".join(col_defs) + "\n)"
    cursor.execute(ddl)


def load_partition(conn, table_name: str, partition_date: str):
    csv_path = DATA_ROOT / table_name / partition_date / f"{table_name}.csv"
    if not csv_path.exists():
        print(f"  [SKIP] {csv_path} not found")
        return 0

    df = pd.read_csv(csv_path)  # read everything as str to preserve raw values
    df["_run_date"] = partition_date
    df["_ingested_at"] = str(datetime.now(timezone.utc).replace(tzinfo=None))

    # Snowflake write_pandas requires uppercase column names
    df.columns = [c.upper() for c in df.columns]
    target_table = f"{table_name.upper()}_RAW"

    with conn.cursor() as cur:
        ensure_table(cur, table_name, df)
        # Backfill _RUN_DATE column if the table was created before it was added.
        cur.execute(
            f'ALTER TABLE RAW."{target_table}" ADD COLUMN IF NOT EXISTS "_RUN_DATE" VARCHAR'
        )
        cur.execute(
            f'ALTER TABLE RAW."{target_table}" ADD COLUMN IF NOT EXISTS "_INGESTED_AT" VARCHAR'
        )
        # Delete-insert makes ingestion idempotent: reruns for the same date
        # replace the partition rather than appending duplicates.
        cur.execute(f'DELETE FROM RAW."{target_table}" WHERE "_RUN_DATE" = %s', (partition_date,))

    success, nchunks, nrows, _ = write_pandas(
        conn,
        df,
        table_name=target_table,
        schema="RAW",
        auto_create_table=False,
        overwrite=False,
        quote_identifiers=True,
    )
    if not success:
        raise RuntimeError(f"write_pandas failed for {target_table}")

    print(f"  [OK] {target_table}: {nrows} rows loaded ({partition_date})")
    return nrows


def main():
    parser = argparse.ArgumentParser(description="Ingest daily CSV partitions into Snowflake RAW schema")
    parser.add_argument(
        "--date",
        default=str(date.today() - timedelta(days=1)),
        help="Partition date in YYYY-MM-DD format (default: yesterday)",
    )
    parser.add_argument(
        "--table",
        choices=TRANSACTIONAL_TABLES,
        default=None,
        help="Load only this table (default: all transactional tables)",
    )
    args = parser.parse_args()

    partition_date = args.date
    tables = [args.table] if args.table else TRANSACTIONAL_TABLES

    print(f"Ingesting partition {partition_date} → Snowflake RAW schema")
    conn = get_snowflake_conn()
    total_rows = 0
    errors = []
    try:
        for table in tables:
            try:
                total_rows += load_partition(conn, table, partition_date)
            except Exception as e:
                errors.append((table, str(e)))
                print(f"  [ERROR] {table}: {e}", file=sys.stderr)
    finally:
        conn.close()

    print(f"\nDone. {total_rows} total rows loaded.")
    if errors:
        print(f"{len(errors)} table(s) failed: {[t for t, _ in errors]}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
