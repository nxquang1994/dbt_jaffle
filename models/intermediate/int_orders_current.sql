{{ 
    config(
        materialized='incremental',
        unique_key='order_id',
        incremental_strategy='delete+insert'
    )
 }}

 with new_events as (
    select * from {{ ref('int_orders_events') }}
    {% if is_incremental() %}
      and loaded_at >= coalesce((select max(loaded_at) from {{ this }}), '1900-01-01')
    {% endif %}
 ),

 latest as (
    select * from new_events
    qualify row_number() over(partition by order_id order by lsn) = 1
 )

 select 
    l.order_id, l.user_id, l.status,
    l.op = 'd'    as is_deleted,
    l.lsn,
    l.source_ts   as order_time,
    l.updated_at,
    l._loaded_at
 from latest l
 {% if is_incremental() %}
    left join {{ this }} curr on (
        l.order_id = curr.order_id
        and (l.lsn > curr.lsn or curr.order_id is null)
    )
 {% endif %}
