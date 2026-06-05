{{ config(materialized='view') }}

with raw_orders as (
    select
        order_id,
        customer_id,
        order_date,
        ship_date,
        delivery_date,
        status,
        channel,
        discount_amount,
        order_total
    from {{ ref('orders') }}
),

normalized_orders as (
    select
        order_id,
        customer_id,
        coalesce(
            try_cast(order_date as date),
            try_cast(order_date as timestamp)::date,
            try_cast(strptime(order_date, '%m/%d/%Y') as date),
            try_cast(strptime(order_date, '%d-%m-%Y') as date),
            try_cast(strptime(order_date, '%d %b %Y') as date),
            try_cast(strptime(order_date, '%d %B %Y') as date),
            try_cast(strptime(order_date, '%m-%d-%Y') as date),
            try_cast(strptime(order_date, '%Y/%m/%d') as date)
        ) as order_date,
        coalesce(
            try_cast(ship_date as date),
            try_cast(ship_date as timestamp)::date,
            try_cast(strptime(ship_date, '%m/%d/%Y') as date),
            try_cast(strptime(ship_date, '%d-%m-%Y') as date),
            try_cast(strptime(ship_date, '%d %b %Y') as date),
            try_cast(strptime(ship_date, '%d %B %Y') as date),
            try_cast(strptime(ship_date, '%m-%d-%Y') as date),
            try_cast(strptime(ship_date, '%Y/%m/%d') as date)
        ) as ship_date,
        coalesce(
            try_cast(delivery_date as date),
            try_cast(delivery_date as timestamp)::date,
            try_cast(strptime(delivery_date, '%m/%d/%Y') as date),
            try_cast(strptime(delivery_date, '%d-%m-%Y') as date),
            try_cast(strptime(delivery_date, '%d %b %Y') as date),
            try_cast(strptime(delivery_date, '%d %B %Y') as date),
            try_cast(strptime(delivery_date, '%m-%d-%Y') as date),
            try_cast(strptime(delivery_date, '%Y/%m/%d') as date)
        ) as delivery_date,
        case
            when status_clean in ('pending', 'pendng') then 'pending'
            when status_clean in ('processing') then 'processing'
            when status_clean in ('shipped', 'shiped', 'shippd') then 'shipped'
            when status_clean in ('delivered', 'deliverd', 'delvered', 'delviry', 'delieved') then 'delivered'
            when status_clean in ('cancelled', 'canceled', 'cancel') then 'cancelled'
            else 'unknown'
        end as order_status,
        case
            when channel_clean in ('mobile', 'phone') then 'mobile'
            when channel_clean in ('web', 'website') then 'web'
            when channel_clean in ('in-store', 'instore', 'store', 'in store') then 'in-store'
            else 'other'
        end as order_channel,
        try_cast(nullif(trim(discount_amount), '') as double) as discount_amount,
        try_cast(nullif(trim(order_total), '') as double) as order_total
    from (
        select
            *,
            lower(trim(status)) as status_clean,
            lower(trim(channel)) as channel_clean
        from raw_orders
    ) raw
),

final_orders as (
    select
        order_id,
        customer_id,
        order_date,
        ship_date,
        delivery_date,
        order_status,
        order_channel as channel,
        discount_amount,
        order_total,
        case
            when order_total is not null and discount_amount is not null then order_total - discount_amount
            else order_total
        end as net_order_value,
        case
            when order_date is not null and ship_date is not null then cast(ship_date - order_date as integer)
            else null
        end as days_to_ship,
        case
            when ship_date is not null and delivery_date is not null then cast(delivery_date - ship_date as integer)
            else null
        end as days_to_delivery
    from normalized_orders
)

select * from final_orders
