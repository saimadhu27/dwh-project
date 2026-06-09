{{ config(materialized='view') }}

with raw_payments as (

    select * from {{ ref('payments') }}

),

normalized_payments as (

    select
        payment_id,
        order_id,
        -- payment type standardization
        -- raw data has typos + mixed formats (e.g. 'Credt Card', 'credit_card', 'CreditCard')
        case upper(trim(replace(payment_type, '_', ' ')))
            when 'CREDIT CARD'   then 'Credit Card'
            when 'CREDITCARD'    then 'Credit Card'
            when 'CREDT CARD'    then 'Credit Card'
            when 'CREDIT CRD'    then 'Credit Card'
            when 'DEBIT CARD'    then 'Debit Card'
            when 'DEBITCARD'     then 'Debit Card'
            when 'DEBT CARD'     then 'Debit Card'
            when 'PAYPAL'        then 'PayPal'
            when 'PAY PAL'       then 'PayPal'
            when 'PAYPALL'       then 'PayPal'
            when 'CASH'          then 'Cash'
            when 'CAS'           then 'Cash'
            when 'BANK TRANSFER' then 'Bank Transfer'
            when 'BANKTRANSFER'  then 'Bank Transfer'
            when 'BANK TRANSFR'  then 'Bank Transfer'
            else 'Unknown'
        end as payment_type,

        amount,
        -- currency standardization
        -- raw data has '$', 'Usd', 'US Dollar', 'USD' — all USD
        'USD'  as currency,

        -- payment status standardization
        -- raw data has casing issues and typos (e.g. 'succes', 'SUCCESS', 'failed')
        case upper(trim(payment_status))
            when 'SUCCESS' then 'Success'
            when 'SUCCES'  then 'Success'
            when 'FAILED'  then 'Failed'
            when 'PENDING' then 'Pending'
            else 'Unknown'
        end  as payment_status,

        -- date standardization
        -- raw data has multiple formats:
        --   '28 Sep 2022', '2024-07-18T10:52:02Z', '10-01-2024', '2023/07/22', '02/22/2023'
        -- DuckDB's try_strptime attempts each format and returns the first match
        coalesce(
            try_strptime(payment_date, '%d %b %Y'),         -- '28 Sep 2022'
            try_strptime(payment_date, '%Y-%m-%dT%H:%M:%SZ'),-- '2024-07-18T10:52:02Z'
            try_strptime(payment_date, '%Y-%m-%d %H:%M:%S'), -- '2023-02-18 18:55:56'
            try_strptime(payment_date, '%Y/%m/%d'),          -- '2023/07/22'
            try_strptime(payment_date, '%d-%m-%Y'),          -- '18-05-2024'
            try_strptime(payment_date, '%m/%d/%Y'),          -- '02/22/2023'
            try_strptime(payment_date, '%Y-%m-%d')           -- fallback ISO
        )::date as payment_date,

        payment_date as payment_date_raw,

        transaction_ref,

        -- derived flags
        case
            when upper(trim(payment_status)) in ('SUCCESS', 'SUCCES') then true
            else false
        end as is_successful,

        case
            when amount is null then true
            when payment_date is null then true
            when payment_status is null then true
            else false
        end as has_missing_data

    from raw_payments

)

select * from normalized_payments