{{ config(materialized='table') }}

-- Product dimension. Grain: one row per product.
-- Descriptive/catalog attributes only. Sales metrics (units sold,
-- revenue) are computed in Power BI as measures over fct_order_items.

with products as (
    select * from {{ ref('stg_products') }}
),

final as (

    select
        product_id,
        product_name,
        category,
        sku,
        brand,

        -- catalog economics (per-unit, not aggregated — fine in a dim)
        price,
        cost,
        gross_margin,
        margin_pct,

        -- price band: useful slicer for discount analysis
        case
            when price is null then 'Unknown'
            when price < 25 then 'Under $25'
            when price < 100 then '$25-$99'
            when price < 250 then '$100-$249'
            else '$250+'
        end as price_band,

        stock_qty,
        weight_kg,
        avg_rating as catalog_avg_rating,
        has_missing_data

    from products

)

select * from final