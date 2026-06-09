{{ config(materialized='view') }}

with raw_reviews as (

    select * from {{ ref('reviews') }}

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
        -- raw data has: 'yes','Yes','no','No','TRUE','FALSE','1','0'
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
        -- formats found: '2022-01-07 20:31:31', '06-06-2022', '2023-05-23T11:41:18Z',
        --                '06/28/2024', '19 Jun 2024', '2022/01/24'
        coalesce(
            try_strptime(review_date, '%Y-%m-%d %H:%M:%S'),    -- '2022-01-07 20:31:31'
            try_strptime(review_date, '%Y-%m-%dT%H:%M:%SZ'),   -- '2023-05-23T11:41:18Z'
            try_strptime(review_date, '%Y/%m/%d'),              -- '2022/01/24'
            try_strptime(review_date, '%d %b %Y'),              -- '19 Jun 2024'
            try_strptime(review_date, '%m/%d/%Y'),              -- '06/28/2024'
            try_strptime(review_date, '%d-%m-%Y'),              -- '06-06-2022'
            try_strptime(review_date, '%Y-%m-%d')               -- fallback ISO
        )::date as review_date,

        review_date as review_date_raw,

        -- flags
        case
            when rating           is null then true
            when review_date      is null then true
            when verified_purchase is null then true
            else false
        end as has_missing_data

    from raw_reviews

)

select * from normalized_reviews