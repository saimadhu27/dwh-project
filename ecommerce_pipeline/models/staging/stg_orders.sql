{{
  config(
    materialized='incremental',
    unique_key='order_id',
    on_schema_change='sync_all_columns'
  )
}}

with raw_orders as (
    select *
    from {{ source('raw', 'orders_raw') }}
    {% if is_incremental() %}
      where _ingested_at::timestamp_ntz > (select max(ingested_at) from {{ this }})
    {% endif %}
),

deduped_orders as (
    select *,
        row_number() over (partition by order_id order by _ingested_at desc) as row_num
    from raw_orders
),

normalized_orders as (
    select
        order_id,
        customer_id,
        coalesce(
            TRY_TO_DATE(order_date),
            TRY_TO_DATE(order_date, 'YYYY-MM-DD"T"HH24:MI:SS"Z"'),
            TRY_TO_DATE(order_date, 'MM/DD/YYYY'),
            TRY_TO_DATE(order_date, 'DD-MM-YYYY'),
            TRY_TO_DATE(order_date, 'MM-DD-YYYY'),
            TRY_TO_DATE(order_date, 'DD MON YYYY'),
            TRY_TO_DATE(order_date, 'DD MMMM YYYY'),
            TRY_TO_DATE(order_date, 'YYYY/MM/DD')
        ) as order_date,
        coalesce(
            TRY_TO_DATE(ship_date),
            TRY_TO_DATE(ship_date, 'MM/DD/YYYY'),
            TRY_TO_DATE(ship_date, 'DD-MM-YYYY'),
            TRY_TO_DATE(ship_date, 'DD MON YYYY'),
            TRY_TO_DATE(ship_date, 'DD MMMM YYYY'),
            TRY_TO_DATE(ship_date, 'MM-DD-YYYY'),
            TRY_TO_DATE(ship_date, 'YYYY/MM/DD')
        ) as ship_date,
        coalesce(
            TRY_TO_DATE(delivery_date),
            TRY_TO_DATE(delivery_date, 'MM/DD/YYYY'),
            TRY_TO_DATE(delivery_date, 'DD-MM-YYYY'),
            TRY_TO_DATE(delivery_date, 'DD MON YYYY'),
            TRY_TO_DATE(delivery_date, 'DD MMMM YYYY'),
            TRY_TO_DATE(delivery_date, 'MM-DD-YYYY'),
            TRY_TO_DATE(delivery_date, 'YYYY/MM/DD')
        ) as delivery_date,
        case
            when status_clean in ('pending', 'pendng') then 'pending'
            when status_clean in ('processing') then 'processing'
            when status_clean in ('shipped', 'shiped', 'shippd') then 'shipped'
            when status_clean in ('delivered', 'deliverd', 'delvered', 'delviry', 'delieved') then 'delivered'
            when status_clean in ('cancelled', 'canceled', 'cancel') then 'cancelled'
            when status_clean in ('returned', 'returnd', 'rturned') then 'returned'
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
        order_date     as order_date_raw,
        ship_date      as ship_date_raw,
        delivery_date  as delivery_date_raw,
        _ingested_at::TIMESTAMP_NTZ as ingested_at
    from (
        select
            *,
            lower(trim(status))  as status_clean,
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
            when order_date is not null and ship_date is not null
                then DATEDIFF('day', order_date, ship_date)
            else null
        end as days_to_ship,
        case
            when ship_date is not null and delivery_date is not null
                then DATEDIFF('day', ship_date, delivery_date)
            else null
        end as days_to_delivery,
        order_date_raw,
        ship_date_raw,
        delivery_date_raw,
        ingested_at
    from normalized_orders
)

select * from final_orders
