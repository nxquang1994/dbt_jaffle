{{ config(materialized='view') }}

-- One row per CDC event on orders, cleaned and deduplicated.
-- Duplicates are the same event delivered twice by Kafka (same event_id, same values),
-- so we keep the first copy that arrived.
-- To get the latest state of an order, order by lsn (change order), not kafka_offset (arrival order).

with source_orders as (
    select * from {{ source('raw', 'orders_events') }}
),

cleaned_orders_events as (
    select
        trim(event_id)                    as event_id,
        cast(kafka_offset as bigint)      as kafka_offset,
        op,
        cast(lsn as bigint)               as lsn,
        cast(source_ts as timestamp)      as source_ts,
        cast(ingested_at as timestamp)    as ingested_at,
        cast(id as bigint)                as order_id,
        cast(user_id as bigint)           as user_id,
        nullif(trim(status), '')          as status,
        cast(created_at as timestamp)     as created_at,
        cast(updated_at as timestamp)     as updated_at,
        _batch,
        _source_file,
        _loaded_at
    from source_orders
)

select * from cleaned_orders_events
qualify row_number() over (partition by event_id order by ingested_at, kafka_offset) = 1
