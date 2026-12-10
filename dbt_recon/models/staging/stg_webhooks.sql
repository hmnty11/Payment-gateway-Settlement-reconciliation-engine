with 
source as (
    select * from {{ source('payment_silver', 'silver_webhooks') }}
),

renamed as(

    select
    -----------ids
    cast(event_id as string) as event_id,
    cast(user_id as string) as user_id,
    cast(transaction_id as string) as transaction_id,
    cast(reference_id as string) as reference_id,
    cast(trace_id as string) as trace_id,

    ---------timestamp
    cast(timestamp as timestamp) as event_timestamp,
    cast(timestamp as date) as event_date,

    ---------numeric
    cast(amount as decimal(18,2)) as amount,
    ---------others
    cast(environment as string) as environment,
    cast(ip_address as string) as ip_address,
    cast(event_status as string) as event_status,
    cast(gateway_name as string) as gateway_name,
    cast(payment_method as string ) as payment_method,
    cast(currency as string) as currency,
    cast(status_code as int) as status_code,
    cast(approval_code as string) as approval_code,
    cast(log_level as string) as log_level

from source

)
select * from renamed
