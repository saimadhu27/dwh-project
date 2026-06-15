{{
  config(
    materialized='incremental',
    unique_key='order_item_id',
    on_schema_change='sync_all_columns'
  )
}}

-- Central fact table. Grain: one row per order line item.
-- Power BI relationships:
--   order_date  -> dim_date.date_day (active)
--   product_id  -> dim_products.product_id
--   customer_id -> dim_customers.customer_id
--   order_id    -> fct_orders.order_id

with order_items as (
    select * from {{ ref('stg_order_items') }}
),

orders as (
    -- source contains exact duplicate rows for ~40 orders; dedupe defensively.
    select distinct * from {{ ref('stg_orders') }}
    {% if is_incremental() %}
      where order_date > (select max(order_date) from {{ this }})
    {% endif %}
),

products as (
    select * from {{ ref('stg_products') }}
),

final as (

    select
        -- keys
        oi.order_item_id,
        oi.order_id,
        oi.line_item_number,
        oi.product_id,
        o.customer_id,

        -- date keys (relate to dim_date)
        o.order_date,
        o.ship_date,
        o.delivery_date,

        -- degenerate dimensions (order context, useful as slicers)
        o.order_status,
        o.channel as order_channel,

        -- discount attributes (slicers for discount analysis)
        oi.is_discounted,
        oi.discount_pct,
        case
            when oi.discount_pct is null or oi.discount_pct = 0 then '0% (none)'
            when oi.discount_pct <= 0.10 then '1-10%'
            when oi.discount_pct <= 0.20 then '11-20%'
            when oi.discount_pct <= 0.30 then '21-30%'
            else '30%+'
        end as discount_band,

        -- measures (numeric columns Power BI will aggregate)
        oi.quantity,
        oi.unit_price,
        oi.line_discount,
        oi.gross_line_total,
        oi.net_line_total,
        round(p.cost * oi.quantity, 2) as line_cost,
        round(oi.net_line_total - (p.cost * oi.quantity), 2) as line_gross_profit,

        -- data quality flag (from the product side; stg_order_items has no such flag)
        p.has_missing_data as product_has_missing_data

    from order_items oi
    left join orders o
        on oi.order_id = o.order_id
    left join products p
        on oi.product_id = p.product_id

)

select * from final