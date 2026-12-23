with finance_payments as (
    select *
    from {{ ref('int_payments_enriched') }}
    where payment_status = 'success'
     and not is_payment_deleted
     and not is_order_missing
     and not is_order_deleted
     and not is_returned
     and not is_test_customer
)

select 
    cast(order_time as date) as order_date,
    payment_method,
    count(distinct order_id)    as order_count,
    cast(sum(amount) as decimal(18,2)) as amount
from finance_payments
group by 1, 2

