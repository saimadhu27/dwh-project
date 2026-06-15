{{
  config(
    materialized='incremental',
    unique_key='order_id',
    on_schema_change='sync_all_columns'
  )
}}

-- Order-grain fact. Grain: one row per order.
-- Payments and reviews are both 1:1 with orders in this dataset,
-- so their attributes are folded in here rather than separate facts.
-- Power BI relationships:
--   order_id    -> fct_order_items.order_id (1:many)
--   customer_id -> dim_customers.customer_id
--   order_date  -> dim_date.date_day

with orders as (
    -- source contains exact duplicate rows for ~40 orders; dedupe defensively.
    -- (Proper fix: dedupe in stg_orders.)
    select distinct * from {{ ref('stg_orders') }}
    {% if is_incremental() %}
      where order_date > (select max(order_date) from {{ this }})
    {% endif %}
),

payments as (
    select * from {{ ref('stg_payments') }}
),

reviews as (
    select * from {{ ref('stg_reviews') }}
),

final as (

    select
        -- keys
        o.order_id,
        o.customer_id,

        -- dates
        o.order_date,
        o.ship_date,
        o.delivery_date,

        -- order attributes
        o.order_status,
        o.channel,

        -- measures
        o.discount_amount as order_level_discount,
        o.order_total,
        o.days_to_ship,
        o.days_to_delivery,

        -- payment attributes (1:1)
        p.payment_type,
        p.payment_status,
        p.is_successful as payment_successful,
        p.amount as payment_amount,
        p.payment_date,

        -- review attributes (1:1, null when no review)
        r.review_id,
        r.rating as review_rating,
        r.sentiment as review_sentiment,
        r.is_verified_purchase,
        r.review_date,
        case when r.review_id is not null then true else false end as has_review

    from orders o
    left join payments p
        on o.order_id = p.order_id
    left join reviews r
        on o.order_id = r.order_id

)

select * from final