FROM apache/airflow:2.9.3

RUN pip install --no-cache-dir dbt-core dbt-snowflake
