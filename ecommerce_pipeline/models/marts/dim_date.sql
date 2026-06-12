{{ config(materialized='table') }}

-- Calendar dimension spanning the full range of order dates (with buffer).
-- Power BI: mark this as the official Date table and relate
-- date_day -> fct_order_items.order_date (active relationship).

with bounds as (

    select
        date_trunc('year', min(order_date)) as start_date,
        date_trunc('year', max(order_date)) + interval 1 year - interval 1 day as end_date
    from {{ ref('stg_orders') }}
    where order_date is not null

),

date_spine as (

    select
        unnest(generate_series(b.start_date, b.end_date, interval 1 day))::date as date_day
    from bounds b

),

final as (

    select
        date_day,

        -- year / quarter / month
        extract(year from date_day) as year,
        extract(quarter from date_day) as quarter,
        'Q' || extract(quarter from date_day) as quarter_name,
        extract(month from date_day) as month_number,
        strftime(date_day, '%B') as month_name,
        strftime(date_day, '%b') as month_name_short,
        date_trunc('month', date_day)::date as first_day_of_month,

        -- combined keys for sorting in BI
        extract(year from date_day) * 100 + extract(month from date_day) as year_month_number,
        strftime(date_day, '%Y-%m') as year_month,

        -- week
        extract(week from date_day) as week_of_year,
        date_trunc('week', date_day)::date as first_day_of_week,

        -- day
        extract(day from date_day) as day_of_month,
        isodow(date_day) as day_of_week_number,   -- 1 = Monday ... 7 = Sunday
        strftime(date_day, '%A') as day_name,
        strftime(date_day, '%a') as day_name_short,

        -- flags
        case when isodow(date_day) in (6, 7) then true else false end as is_weekend

    from date_spine

)

select * from final