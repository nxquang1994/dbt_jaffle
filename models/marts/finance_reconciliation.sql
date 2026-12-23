{{ config(materialized='view') }}

with finance as (
    select * from {{ ref('finance_daily_revenue') }}
),

ours as (
    select *
    from {{ ref('fact_daily_revenue') }}
    where order_date between (select min(order_date) from finance)
                         and (select max(order_date) from finance)
)

select
    order_date,
    payment_method,
    coalesce(o.order_count, 0)   as our_order_count,
    coalesce(f.order_count, 0)   as finance_order_count,
    coalesce(o.amount, 0)        as our_amount,
    coalesce(f.amount, 0)        as finance_amount,
    our_order_count - finance_order_count  as order_count_diff,
    our_amount - finance_amount            as amount_diff
from finance f
full outer join ours o using (order_date, payment_method)