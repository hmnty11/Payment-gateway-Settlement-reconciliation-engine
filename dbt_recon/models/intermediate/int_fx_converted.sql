with 
webhooks as (

    select* from {{ ref('stg_webhooks') }}
),

fx_rates as (

    select * from {{ ref('fx_rates') }}
),

converted as (
    select 

    cast(web.currency as string) as source_currency,
    cast(web.amount as decimal(18,2)) as original_amount,

    --------applied_reference_fx_rate
    case 
        when web.currency = 'IDR' then cast(1.0000 as decimal(12,4))
        else cast(fx.exchange_rate as decimal(12,4))
    end as applied_reference_fx_rate,
    
    --------expected_gross_idr
    cast(round(web.amount * applied_reference_fx_rate) as decimal(18,2)) as expected_gross_idr,

    --------contracted_fee_rate & contracted_fee_idr
    case 
        when fx.payment_method = 'credit_card' then cast(0.0290 as decimal(6,4))
        when fx.payment_method = 'e_wallet' then cast(0.0150 as decimal(6,4))
        when fx.payment_method = 'qris' then cast(0.0070 as decimal(6,4))
        when fx.payment_method = 'bank_transfer' then cast(0.0050 as decimal(6,4))
    end as contracted_fee_rate,

    cast((expected_gross_idr * contracted_fee_rate) as decimal(18,2)) as contracted_fee_idr

    --------expected_net_idr
    cast((expected_gross_idr - contracted_fee_idr) as decimal(18,2)) as expected_net_idr

    from webhooks as web 
    left join fx_rates as fx 
    on web.currency = fx.base_currency and fx.target_currency = 'IDR'

),

final as(
    select 
    cast(transaction_id as string) as transaction_id,
    cast(event_id as string) as event_id,
    cast(user_id as string) as user_id
    cast(reference_id as string) as reference_id
    cast(gateway_name as string) as gateway_name
    cast(payment_method as string) as payment_method
    cast(event_status as string) as event_status
    cast(event_timestamp as timestamp) as event_timestamp
    cast(event_date as date) as event_date
    cast(source_currency as string) as source_currency
    cast(original_amount as decimal(18,2)) as original_amount
    cast(applied_reference_fx_rate as decimal(12,4)) as applied_reference_fx_rate
    cast(expected_gross_idr as decimal(18,2)) as expected_gross_idr
    cast(contracted_fee_rate as decimal(6,4)) as contracted_fee_rate
    cast(contracted_fee_idr as decimal(18,2)) as contracted_fee_idr
    cast(expected_net_idr as decimal(18,2))
from converted
)
select * from final