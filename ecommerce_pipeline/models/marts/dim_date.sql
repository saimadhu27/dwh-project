{{ config(materialized='table') }}

-- Calendar dimension spanning the full range of order dates (with buffer).
-- Power BI: mark this as the official Date table and relate
-- date_day -> fct_order_items.order_date (active relationship).

with bounds as (

    select
        DATE_TRUNC('year', min(order_date)) as start_date,
        DATEADD('day', -1, DATEADD('year', 1, DATE_TRUNC('year', max(order_date)))) as end_date
    from {{ ref('stg_orders') }}
    where order_date is not null

),

date_spine as (

    select date_day
    from (
        select DATEADD('day', seq4(), (select start_date from bounds))::date as date_day
        from table(generator(rowcount => 3653))  -- up to ~10 years
    )
    where date_day <= (select end_date from bounds)

),

final as (

    select
        date_day,

        -- year / quarter / month
        extract(year from date_day) as year,
        extract(quarter from date_day) as quarter,
        'Q' || extract(quarter from date_day) as quarter_name,
        extract(month from date_day) as month_number,
        TO_VARCHAR(date_day, 'MMMM') as month_name,
        TO_VARCHAR(date_day, 'MON') as month_name_short,
        DATE_TRUNC('month', date_day)::date as first_day_of_month,

        -- combined keys for sorting in BI
        extract(year from date_day) * 100 + extract(month from date_day) as year_month_number,
        TO_VARCHAR(date_day, 'YYYY-MM') as year_month,

        -- week
        extract(week from date_day) as week_of_year,
        DATE_TRUNC('week', date_day)::date as first_day_of_week,

        -- day
        extract(day from date_day) as day_of_month,
        DAYOFWEEKISO(date_day) as day_of_week_number,   -- 1 = Monday ... 7 = Sunday
        DAYNAME(date_day) as day_name,
        TO_VARCHAR(date_day, 'DY') as day_name_short,

        -- flags
        case when DAYOFWEEKISO(date_day) in (6, 7) then true else false end as is_weekend

    from date_spine

)

select * from final
