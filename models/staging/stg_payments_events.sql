{{ config(materialized='view') }}

-- One row per CDC event on payments, cleaned and deduplicated.
-- Duplicates are the same event delivered twice by Kafka (same event_id, same values),
-- so we keep the first copy that arrived.
-- To get the latest state of a payment, order by lsn (change order), not kafka_offset (arrival order).
-- TODO: add gateway once batch 2 is loaded (the column does not exist in batch 1).

with source_payments as (
    select * from {{ source('raw', 'payments_events') }}
),

cleaned_payments_events as (
    select
        trim(event_id)                          as event_id,
        cast(kafka_offset as bigint)            as kafka_offset,
        op,
        cast(lsn as bigint)                     as lsn,
        cast(source_ts as timestamp)            as source_ts,
        cast(ingested_at as timestamp)          as ingested_at,
        cast(id as bigint)                      as payment_id,
        cast(order_id as bigint)                as order_id,
        nullif(trim(payment_method), '')        as payment_method,
        amount                                  as amount_cents,
        cast(amount / 100 as decimal(18, 2))    as amount,
        nullif(trim(status), '')                as status,
        cast(created_at as timestamp)           as created_at,
        cast(updated_at as timestamp)           as updated_at,
        _batch,
        _source_file,
        _loaded_at
    from source_payments
)

select * from cleaned_payments_events
qualify row_number() over (partition by event_id order by ingested_at, kafka_offset) = 1
