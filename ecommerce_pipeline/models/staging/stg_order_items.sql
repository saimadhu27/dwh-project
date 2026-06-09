{{ config(materialized='view') }}
with raw_order_items as (

    select * from {{ ref('order_items') }}

),

normalized_order_items as (

    select
        order_id,
        line_item as line_item_number,

        -- surrogate key: unique identifier per order line
        {{ dbt_utils.generate_surrogate_key(['order_id', 'line_item']) }}
                                                                as order_item_id,
        
        product_id,
        quantity,
        unit_price,
        coalesce(line_discount, 0) as line_discount,
        round(unit_price * quantity, 2) as gross_line_total,
        round(
            (unit_price * quantity) - coalesce(line_discount, 0), 2
        )    as net_line_total,

        -- discount as a % of gross total (for analysis)
        round(
            coalesce(line_discount, 0)
            / nullif(unit_price * quantity, 0),
            4
        ) as discount_pct,

        -- flags
        case
            when line_discount is not null and line_discount > 0 then true
            else false
        end as is_discounted,

        case
            when quantity  is null then true
            when unit_price is null then true
            else false
        end as has_missing_data

    from raw_order_items

)

select * from normalized_order_items