{{ config(
    materialized='table',
    schema='gold',
    tags=['gold']
) }}

select
    cast(event_time as date) as event_date,
    vending_machine_id,
    city,

    count(*) as events_count,
    count_if(message_type = 'Paid') as paid_events_count,
    count_if(message_type = 'Refunded') as refund_message_count,
    count_if(message_type in ('Failed', 'Problem')) as bad_events_count,

    sum(case when message_type = 'Paid' then coalesce(sum_paid, 0) else 0 end) as revenue,
    sum(case when message_type = 'Refunded' then coalesce(sum_refund, 0) else 0 end) as refund_amount,

    sum(case when message_type = 'Paid' then coalesce(sum_paid, 0) else 0 end) - sum(case when message_type = 'Refunded' then coalesce(sum_refund, 0) else 0 end) as net_revenue,
    max(event_time) as last_event_time

from {{ ref('stg_vending_events') }}

group by cast(event_time as date), vending_machine_id, city