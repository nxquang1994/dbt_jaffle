{{ config(
    materialized='incremental',
    unique_key='payment_id',
    incremental_strategy='delete+insert'
) }}

with new_events as (
    select * from {{ ref('int_payments_events') }}
    {% if is_incremental() %}
      where _loaded_at > (select max(_loaded_at) from {{ this }})
    {% endif %}
),

latest as (
    select *
    from new_events
    qualify row_number() over (partition by payment_id order by lsn desc) = 1
)

select
    l.payment_id,
    l.order_id,
    l.payment_method,
    l.amount,
    l.op = 'd'     as is_deleted,
    l.lsn,
    l.source_ts    as payment_time,
    l.status,
    l.updated_at,   
    l._loaded_at
from latest l
{% if is_incremental() %}
left join {{ this }} cur on cur.payment_id = l.payment_id
where cur.payment_id is null or l.lsn > cur.lsn
{% endif %}