
{{ config(materialized='table') }}

-- Get last version of each customer
with customers as (   
    select customer_id, is_test
    from {{ ref('customers_snapshot') }}
    qualify row_number() over (
        partition by customer_id order by dbt_valid_from desc
    ) = 1
)

-- select latest version of payments, its orders(latest version), its customer(latest version)
select
    p.payment_id,
    p.order_id,
    o.user_id    as customer_id,
    o.order_time,
    p.payment_method,
    p.amount,
    p.status     as payment_status,
    o.status     as order_status,
    p.is_deleted                     as is_payment_deleted,
    coalesce(o.is_deleted, false)    as is_order_deleted,
    coalesce(o.status = 'returned', false) as is_returned,
    coalesce(c.is_test, false)       as is_test_customer,
    o.order_id is null               as is_order_missing,
    c.customer_id is null            as is_customer_missing
from {{ ref('int_payments_current') }} p
left join {{ ref('int_orders_current') }} o on o.order_id = p.order_id
left join customers c on c.customer_id = o.user_id