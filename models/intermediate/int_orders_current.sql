{{ config(
    materialized='incremental',
    unique_key='order_id',
    incremental_strategy='delete+insert'
) }}

with new_events as (
    select * from {{ ref('int_orders_events') }}
    {% if is_incremental() %}
      where _loaded_at > (select max(_loaded_at) from {{ this }})
    {% endif %}
),

latest as (
    select *
    from new_events
    qualify row_number() over (partition by order_id order by lsn desc) = 1
)

select
    l.order_id,
    l.user_id,
    l.status,
    l.op = 'd'     as is_deleted,
    l.lsn,
    l.created_at   as order_time,
    l.updated_at,
    l._loaded_at
from latest l
{% if is_incremental() %}
left join {{ this }} cur on cur.order_id = l.order_id
where cur.order_id is null or l.lsn > cur.lsn
{% endif %}
    