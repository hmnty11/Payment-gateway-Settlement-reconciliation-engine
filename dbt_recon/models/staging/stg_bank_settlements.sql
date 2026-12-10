with 
source as(

    select * from {{ source('payment_silver', 'silver_settlements') }}
),

renamed as (
    
    select 

    --------ids 
    cast(settlement_id as string) as settlement_id,
    cast(transaction_id as string) as transaction_id,

    --------dates 
    cast(transaction_date as date) as transaction_date,
    cast(settlement_date as date) as settlement_date,

    ---------numerical
    cast(gross_amount as decimal(18,2)) as gross_amount,
    cast(fee_amount as decimal(18,2)) as fee_amount,
    cast(net_settled_amount as decimal(18,2)) as net_settled_amount,
    cast(applied_fx_rate as decimal(12,4)) as applied_fx_rate,

    --------others
    cast(settlement_currency as string) as settlement_currency,
    cast(bank_name as string) as bank_name

from source
)
select * from renamed