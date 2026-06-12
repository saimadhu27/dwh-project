{{ config(materialized='table') }}

-- Customer dimension. Grain: one row per customer.
-- Descriptive attributes + slowly-changing segment.
-- Lifetime spend / order counts are intentionally NOT included —
-- compute those in Power BI as DAX measures over fct_order_items
-- so they respond to filters. customer_segment is kept because it's
-- a useful static slicer.

with customers as (
    -- source contains exact duplicate rows for ~30 customers; dedupe defensively.
    select distinct * from {{ ref('stg_customers') }}
),

orders as (
    select distinct * from {{ ref('stg_orders') }}
),

order_counts as (

    select
        customer_id,
        count(distinct order_id) as total_orders,
        min(order_date) as first_order_date
    from orders
    group by customer_id

),

final as (

    select
        c.customer_id,
        c.first_name,
        c.last_name,
        c.first_name || ' ' || c.last_name as full_name,
        c.email,
        c.phone,
        c.city,
        c.state,
        c.zip_code,
        c.signup_date,
        date_trunc('month', c.signup_date)::date as signup_cohort_month,
        oc.first_order_date,

        case
            when oc.total_orders is null then 'No Orders'
            when oc.total_orders = 1 then 'One-Time'
            when oc.total_orders between 2 and 4 then 'Repeat'
            else 'Loyal'
        end as customer_segment

    from customers c
    left join order_counts oc
        on c.customer_id = oc.customer_id

)

select * from final