{{
  config(
    materialized='table',
    on_schema_change='sync_all_columns'
  )
}}

-- Executive summary fact. Grain: one row per order_date x channel x category.
-- Answers: "How's the business doing and where's it coming from?"
-- All revenue, margin, discount, and satisfaction metrics in one surface.
-- Power BI: no joins needed — slice by date, channel, or category directly.

with order_items as (
    select * from {{ ref('fct_order_items') }}
),

orders as (
    select
        order_id,
        order_level_discount,
        order_total
    from {{ ref('fct_orders') }}
),

products as (
    select
        product_id,
        category
    from {{ ref('dim_products') }}
),

-- pre-compute each order's gross line total so we can prorate the
-- order-level discount down to each line by its share of the order
order_gross as (
    select
        order_id,
        sum(gross_line_total) as order_gross_total
    from order_items
    group by order_id
),

-- join everything at the line-item grain before aggregating
line_enriched as (

    select
        oi.order_id,
        oi.order_item_id,
        oi.product_id,
        oi.customer_id,
        oi.order_date,
        oi.order_channel,
        p.category,

        oi.quantity,
        oi.gross_line_total,
        oi.line_discount,
        oi.net_line_total,
        oi.line_cost,
        oi.line_gross_profit,

        -- prorate order-level discount to this line by its share of order gross
        round(
            coalesce(o.order_level_discount, 0)
            * oi.gross_line_total
            / nullif(og.order_gross_total, 0),
            2
        ) as prorated_order_discount,

        fo.review_rating

    from order_items oi
    left join orders o          on oi.order_id   = o.order_id
    left join order_gross og    on oi.order_id   = og.order_id
    left join products p        on oi.product_id = p.product_id
    -- pull review_rating from fct_orders (1:1 with order)
    left join {{ ref('fct_orders') }} fo on oi.order_id = fo.order_id

),

final as (

    select
        -- grain keys
        order_date,
        order_channel                               as channel,
        coalesce(category, 'Unknown')               as category,

        -- volume
        count(distinct order_id)                    as order_count,
        count(distinct customer_id)                 as customer_count,
        sum(quantity)                               as units_sold,

        -- revenue stack
        round(sum(gross_line_total), 2)             as gross_revenue,
        round(sum(line_discount), 2)                as total_line_discounts,
        round(sum(prorated_order_discount), 2)      as total_order_discounts,
        round(
            sum(gross_line_total)
            - sum(line_discount)
            - sum(prorated_order_discount),
            2
        )                                           as net_revenue,

        -- profitability
        round(sum(line_cost), 2)                    as total_cogs,
        round(sum(line_gross_profit), 2)            as gross_profit,
        round(
            sum(line_gross_profit)
            / nullif(
                sum(gross_line_total)
                - sum(line_discount)
                - sum(prorated_order_discount),
                0
            ),
            4
        )                                           as gross_margin_pct,

        -- discount health
        round(
            sum(line_discount + prorated_order_discount)
            / nullif(sum(gross_line_total), 0),
            4
        )                                           as total_discount_rate,

        -- average order value (net, per order)
        round(
            (sum(gross_line_total)
             - sum(line_discount)
             - sum(prorated_order_discount))
            / nullif(count(distinct order_id), 0),
            2
        )                                           as avg_order_value,

        -- satisfaction
        round(avg(review_rating), 2)                as avg_review_rating,
        count(case when review_rating is not null then 1 end) as reviewed_order_count

    from line_enriched
    where order_date is not null
      and order_channel is not null
    group by 1, 2, 3

)

select * from final
