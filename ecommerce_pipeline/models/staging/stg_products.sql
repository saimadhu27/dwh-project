{{ config(materialized='view') }}

with raw_products as (

    select * from {{ ref('products') }}

),

normalized_products as (

    select
        product_id,
        product_name,
        case upper(trim(category))
            when 'ELECTRONICS'      then 'Electronics'
            when 'ELECTRONIS'       then 'Electronics'
            when 'ELECTORNICS'      then 'Electronics'
            when 'ELECRONICS'       then 'Electronics'
            when 'TOYS'             then 'Toys'
            when 'TOY''S'           then 'Toys'
            when 'TOYZ'             then 'Toys'
            when 'TOIS'             then 'Toys'      -- new: found in products.csv
            when 'CLOTHING'         then 'Clothing'
            when 'CLOTING'          then 'Clothing'
            when 'CLOTHNG'          then 'Clothing'
            when 'CLOTHEING'        then 'Clothing'
            when 'AUTOMOTIVE'       then 'Automotive'
            when 'AUTOMOTVE'        then 'Automotive'
            when 'AUTOMATIVE'       then 'Automotive'
            when 'AUTO'             then 'Automotive'
            when 'BEAUTY'           then 'Beauty'
            when 'BEUTY'            then 'Beauty'
            when 'BEAUTI'           then 'Beauty'
            when 'BEAUTTY'          then 'Beauty'
            when 'SPORTS'           then 'Sports'
            when 'SPORT'            then 'Sports'
            when 'SPORST'           then 'Sports'
            when 'SPROTS'           then 'Sports'
            when 'BOOKS'            then 'Books'
            when 'BOKS'             then 'Books'
            when 'BOOKSS'           then 'Books'
            when 'BOOK'             then 'Books'     -- new: found in products.csv
            when 'HOME AND GARDEN'  then 'Home & Garden'
            when 'HOME & GARDEN'    then 'Home & Garden'
            when 'HOME&GARDEN'      then 'Home & Garden'
            when 'HOME & GARDN'     then 'Home & Garden'
            when 'FOOD & GROCERY'   then 'Food & Grocery'
            when 'FOOD & GROCREY'   then 'Food & Grocery'
            when 'FOOD AND GROCERY' then 'Food & Grocery'
            when 'FOOD&GROCERY'     then 'Food & Grocery'
            when 'OFFICE SUPPLIES'  then 'Office Supplies'
            when 'OFFICE SUPPLY'    then 'Office Supplies'
            when 'OFFICE SUPPLEIS'  then 'Office Supplies'
            when 'OFICE SUPPLIES'   then 'Office Supplies'
            else 'Unknown'
        end as category,
        sku,
        price,
        cost,
        round(price - cost, 2)                      as gross_margin,
        round((price - cost) / nullif(price, 0), 4) as margin_pct,

        stock_qty,
        brand,
        weight_kg,
        avg_rating,

        -- metadata flag
        -- 6 rows have no SKU, 4 no price, 10 no cost (verified against products.csv)
        case
            when price is null then true
            when cost  is null then true
            when sku   is null then true
            else false
        end as has_missing_data

    from raw_products

)

select * from normalized_products