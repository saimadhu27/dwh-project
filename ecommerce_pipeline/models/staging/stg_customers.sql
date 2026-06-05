{{ config(materialized='table')}}

with raw_customers as (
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
        age
    from {{ ref('customers')}}
),


normalized_customers as (
    select 
        customer_id,
        UPPER(LEFT(first_name,  1)) + LOWER(SUBSTRING(first_name, 2, LEN(first_name))) as first_name,
        UPPER(LEFT(last_name,  1)) + LOWER(SUBSTRING(last_name, 2, LEN(last_name))) as last_name,
        email,
        phone,
        city,
        CASE UPPER(TRIM(state))
            WHEN 'FLORIDA' THEN 'Florida'
            WHEN 'FL' THEN 'Florida'
            WHEN 'CA' THEN 'California'
            WHEN 'CALIFORNIA' THEN 'California'
            WHEN 'CALIF.' THEN 'California'
            WHEN 'NY' THEN 'New York'
            WHEN 'N.Y.' THEN 'New York'
            WHEN 'NEW YORK' THEN 'New York'
            WHEN 'TEXAS' THEN 'Texas'
            WHEN 'TX' THEN 'Texas'
            WHEN 'COLORADO' THEN 'Colorado'
            WHEN 'CO' THEN 'Colorado'
            WHEN 'WASHINGTON' THEN 'Washington'
            WHEN 'WA' THEN 'Washington'
            WHEN 'ILLINOIS' THEN 'Illinois'
            WHEN 'IL' THEN 'Illinois'
            WHEN 'GA' THEN 'Georgia'
            WHEN 'GEORGIA' THEN 'Georgia'
            ELSE state
        END AS state,
        zip_code,
        coalesce(
            try_cast(signup_date as date),
            try_cast(signup_date as timestamp)::date,
            try_cast(strptime(signup_date, '%m/%d/%Y') as date),
            try_cast(strptime(signup_date, '%d-%m-%Y') as date),
            try_cast(strptime(signup_date, '%d %b %Y') as date),
            try_cast(strptime(signup_date, '%d %B %Y') as date),
            try_cast(strptime(signup_date, '%m-%d-%Y') as date),
            try_cast(strptime(signup_date, '%Y/%m/%d') as date)
        ) as signup_date,
    from raw_customers
)

select *
from normalized_customers
