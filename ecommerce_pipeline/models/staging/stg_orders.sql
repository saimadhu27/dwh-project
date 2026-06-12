{{ config(materialized='view') }}

with raw_orders as (
    select *
    from {{ ref('orders') }}
),

deduped_orders as (
    select *,
        row_number() over (partition by order_id order by order_id) as row_num
    from raw_orders
),

normalized_orders as (
    select
        order_id,
        customer_id,
        coalesce(
            try_cast(order_date as date),
            try_cast(order_date as timestamp)::date,
            try_cast(try_strptime(order_date, '%Y-%m-%dT%H:%M:%SZ') as date),
            try_cast(try_strptime(order_date, '%m/%d/%Y') as date),
            try_cast(try_strptime(order_date, '%d-%m-%Y') as date),
            try_cast(try_strptime(order_date, '%m-%d-%Y') as date),
            try_cast(try_strptime(order_date, '%d %b %Y') as date),
            try_cast(try_strptime(order_date, '%d %B %Y') as date),
            try_cast(try_strptime(order_date, '%Y/%m/%d') as date)
        ) as order_date,
        coalesce(
            try_cast(ship_date as date),
            try_cast(ship_date as timestamp)::date,
            try_cast(try_strptime(ship_date, '%m/%d/%Y') as date),
            try_cast(try_strptime(ship_date, '%d-%m-%Y') as date),
            try_cast(try_strptime(ship_date, '%d %b %Y') as date),
            try_cast(try_strptime(ship_date, '%d %B %Y') as date),
            try_cast(try_strptime(ship_date, '%m-%d-%Y') as date),
            try_cast(try_strptime(ship_date, '%Y/%m/%d') as date)
        ) as ship_date,
        coalesce(
            try_cast(delivery_date as date),
            try_cast(delivery_date as timestamp)::date,
            try_cast(try_strptime(delivery_date, '%m/%d/%Y') as date),
            try_cast(try_strptime(delivery_date, '%d-%m-%Y') as date),
            try_cast(try_strptime(delivery_date, '%d %b %Y') as date),
            try_cast(try_strptime(delivery_date, '%d %B %Y') as date),
            try_cast(try_strptime(delivery_date, '%m-%d-%Y') as date),
            try_cast(try_strptime(delivery_date, '%Y/%m/%d') as date)
        ) as delivery_date,
        case
            when status_clean in ('pending', 'pendng') then 'pending'
            when status_clean in ('processing') then 'processing'
            when status_clean in ('shipped', 'shiped', 'shippd') then 'shipped'
            when status_clean in ('delivered', 'deliverd', 'delvered', 'delviry', 'delieved') then 'delivered'
            when status_clean in ('cancelled', 'canceled', 'cancel') then 'cancelled'
            when status_clean in ('returned', 'Returned', 'RETURNED', 'returnd', 'rturned') then 'returned'
            else 'unknown'
        end as order_status,
        case
            when channel_clean in ('mobile', 'phone') then 'mobile'
            when channel_clean in ('web', 'website') then 'web'
            when channel_clean in ('in-store', 'instore', 'store', 'in store') then 'in-store'
            else 'other'
        end as order_channel,
        discount_amount,
        order_total,
        order_date as order_date_raw,
        ship_date as ship_date_raw,
        delivery_date as delivery_date_raw
    from (
        select
            *,
            lower(trim(status)) as status_clean,
            lower(trim(channel)) as channel_clean
        from deduped_orders
        where row_num = 1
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
