{{ config(
    materialized='table',
    schema='silver',
    tags=['silver']
) }}

select
    kafka_topic,
    kafka_partition,
    kafka_offset,
    kafka_timestamp,
    loaded_at,

    json_extract_scalar(raw_value, '$.id') as vending_machine_id,
    cast(
        replace(json_extract_scalar(raw_value, '$.timestamp'), 'T', ' ')
        as timestamp(6)
    ) as event_time,
    json_extract_scalar(raw_value, '$.value.message_type') as message_type,
    json_extract_scalar(raw_value, '$.value.city') as city,
    cast(json_extract_scalar(raw_value, '$.value.sum_paid') as double) as sum_paid,
    cast(json_extract_scalar(raw_value, '$.value.sum_refund') as double) as sum_refund,
    json_extract_scalar(raw_value, '$.value.errors') as error_message,
    json_extract_scalar(raw_value, '$.value.info') as info_message,

    cast(
        json_extract(raw_value, '$.value.products')
        as array(varchar)
    ) as products
from {{ source('bronze', 'vending_events') }}