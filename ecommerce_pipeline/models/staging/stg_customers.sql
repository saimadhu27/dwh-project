{{ config(materialized='view') }}

with raw_customers as (
    select *
    from {{ source('raw', 'customers_raw') }}
),

normalized_customers as (
    select
        customer_id,
        UPPER(LEFT(first_name, 1)) || LOWER(SUBSTRING(first_name, 2, LENGTH(first_name))) as first_name,
        UPPER(LEFT(last_name, 1))  || LOWER(SUBSTRING(last_name, 2, LENGTH(last_name)))   as last_name,
        email,
        phone,
        city,
        CASE UPPER(TRIM(state))
            WHEN 'FLORIDA'    THEN 'Florida'
            WHEN 'FL'         THEN 'Florida'
            WHEN 'CA'         THEN 'California'
            WHEN 'CALIFORNIA' THEN 'California'
            WHEN 'CALIF.'     THEN 'California'
            WHEN 'NY'         THEN 'New York'
            WHEN 'N.Y.'       THEN 'New York'
            WHEN 'NEW YORK'   THEN 'New York'
            WHEN 'TEXAS'      THEN 'Texas'
            WHEN 'TX'         THEN 'Texas'
            WHEN 'COLORADO'   THEN 'Colorado'
            WHEN 'CO'         THEN 'Colorado'
            WHEN 'WASHINGTON' THEN 'Washington'
            WHEN 'WA'         THEN 'Washington'
            WHEN 'ILLINOIS'   THEN 'Illinois'
            WHEN 'IL'         THEN 'Illinois'
            WHEN 'GA'         THEN 'Georgia'
            WHEN 'GEORGIA'    THEN 'Georgia'
            ELSE state
        END AS state,
        zip_code,
        coalesce(
            TRY_TO_DATE(signup_date),
            TRY_TO_DATE(signup_date, 'MM/DD/YYYY'),
            TRY_TO_DATE(signup_date, 'DD-MM-YYYY'),
            TRY_TO_DATE(signup_date, 'DD MON YYYY'),
            TRY_TO_DATE(signup_date, 'DD MMMM YYYY'),
            TRY_TO_DATE(signup_date, 'MM-DD-YYYY'),
            TRY_TO_DATE(signup_date, 'YYYY/MM/DD')
        ) as signup_date,
        signup_date as signup_date_raw,
        CAST(CAST(age AS FLOAT) AS INTEGER)         as age,
        _ingested_at::TIMESTAMP_NTZ          as ingested_at
    from raw_customers
),

deduped as (
    select
        *,
        row_number() over (
            partition by customer_id
            order by ingested_at desc
        ) as row_num
    from normalized_customers
)

select
    customer_id,
    first_name,
    last_name,
    email,
    phone,
    city,
    state,
    zip_code,
    signup_date,
    signup_date_raw,
    age,
    ingested_at
from deduped
where row_num = 1
