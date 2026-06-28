{{
  config(
    materialized='incremental',
    unique_key='review_id',
    on_schema_change='sync_all_columns'
  )
}}

with raw_reviews as (

    select *
    from {{ source('raw', 'reviews_raw') }}
    {% if is_incremental() %}
      where _ingested_at::timestamp_ntz > (select max(ingested_at) from {{ this }})
    {% endif %}

),

normalized_reviews as (

    select
        review_id,
        order_id,
        rating,

        -- sentiment bucket derived from rating
        case
            when rating >= 4 then 'Positive'
            when rating  = 3 then 'Neutral'
            when rating <= 2 then 'Negative'
        end as sentiment,

        -- comment (NULL where customer left no text)
        nullif(trim(comment), '') as comment,

        case
            when comment is null or trim(comment) = '' then false
            else true
        end as has_comment,

        -- helpful votes (NULL treated as 0 — no votes recorded)
        coalesce(helpful_votes, 0) as helpful_votes,

        -- verified_purchase standardization
        case upper(trim(verified_purchase))
            when 'YES'   then true
            when 'TRUE'  then true
            when '1'     then true
            when 'NO'    then false
            when 'FALSE' then false
            when '0'     then false
            else null
        end as is_verified_purchase,

        -- date standardization
        coalesce(
            TRY_TO_DATE(review_date, 'YYYY-MM-DD HH24:MI:SS'),
            TRY_TO_DATE(review_date, 'YYYY-MM-DD"T"HH24:MI:SS"Z"'),
            TRY_TO_DATE(review_date, 'YYYY/MM/DD'),
            TRY_TO_DATE(review_date, 'DD MON YYYY'),
            TRY_TO_DATE(review_date, 'MM/DD/YYYY'),
            TRY_TO_DATE(review_date, 'DD-MM-YYYY'),
            TRY_TO_DATE(review_date)
        ) as review_date,

        review_date as review_date_raw,

        -- flags
        case
            when rating            is null then true
            when review_date       is null then true
            when verified_purchase is null then true
            else false
        end as has_missing_data,

        _ingested_at::TIMESTAMP_NTZ as ingested_at

    from raw_reviews

)

select * from normalized_reviews
