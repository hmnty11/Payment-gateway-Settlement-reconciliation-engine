with
internal_tx as (
    select * from {{ ref('int_fx_converted') }}
),

bank_settlements as (
    select * from {{ ref('stg_bank_settlements') }}
),

joined as (
    select
        coalesce(inter.transaction_id, bank.transaction_id) as transaction_id,
        inter.event_id,
        bank.settlement_id,
        inter.user_id,
        inter.reference_id,
        inter.gateway_name,
        inter.payment_method,
        bank.bank_name,
        inter.event_status as internal_status,
        inter.event_timestamp,
        inter.event_date,
        bank.transaction_date,
        bank.settlement_date,
        inter.source_currency,
        inter.original_amount,
        inter.applied_reference_fx_rate as reference_fx_rate,
        bank.applied_fx_rate as bank_applied_fx_rate,
        inter.expected_gross_idr,
        inter.contracted_fee_idr,
        inter.expected_net_idr,
        bank.gross_amount as bank_gross_amount_idr,
        bank.fee_amount as bank_fee_amount_idr,
        bank.net_settled_amount as bank_net_settled_idr
    from internal_tx as inter
    full outer join bank_settlements as bank
        on inter.transaction_id = bank.transaction_id
),

variance_base as (
    select
        *,
        cast(
            abs(coalesce(expected_net_idr, 0) - coalesce(bank_net_settled_idr, 0))
            as decimal(18, 2)
        ) as variance_idr,
        case
            when source_currency = 'IDR' then cast(0.0500 as decimal(6, 4))
            else cast(1.0000 as decimal(6, 4))
        end as applicable_tolerance_pct,
        cast(
            datediff(settlement_date, coalesce(event_date, transaction_date))
            as int
        ) as settlement_lag_days
    from joined
),

calculated as (
    select
        *,
        case
            when expected_net_idr is null or expected_net_idr = 0
                then cast(null as decimal(10, 4))
            else cast(round((variance_idr / expected_net_idr) * 100, 4) as decimal(10, 4))
        end as variance_pct
    from variance_base
),

classified as (
    select
        *,
        case
            when event_id is null and settlement_id is not null
                then 'MISSING_IN_INTERNAL'
            when event_id is not null and settlement_id is null
                then 'UNSETTLED_INTERNAL'
            when internal_status != 'success'
                then 'STATUS_MISMATCH'
            when variance_idr = 0
                then 'EXACT_MATCH'
            when (
                source_currency = 'IDR'
                and (variance_pct <= applicable_tolerance_pct or variance_idr <= 100)
            )
            or (
                source_currency != 'IDR'
                and variance_pct <= applicable_tolerance_pct
            )
                then 'MATCHED_WITHIN_THRESHOLD'
            else 'AMOUNT_MISMATCH'
        end as reconciliation_status
    from calculated
),

final as (
    select
        cast(transaction_id as string) as transaction_id,
        cast(event_id as string) as event_id,
        cast(settlement_id as string) as settlement_id,
        cast(user_id as string) as user_id,
        cast(reference_id as string) as reference_id,
        cast(gateway_name as string) as gateway_name,
        cast(payment_method as string) as payment_method,
        cast(bank_name as string) as bank_name,
        cast(internal_status as string) as internal_status,
        cast(event_timestamp as timestamp) as event_timestamp,
        cast(transaction_date as date) as transaction_date,
        cast(settlement_date as date) as settlement_date,
        cast(settlement_lag_days as int) as settlement_lag_days,
        cast(source_currency as string) as source_currency,
        cast(original_amount as decimal(18, 2)) as original_amount,
        cast(reference_fx_rate as decimal(12, 4)) as reference_fx_rate,
        cast(bank_applied_fx_rate as decimal(12, 4)) as bank_applied_fx_rate,
        cast(expected_gross_idr as decimal(18, 2)) as expected_gross_idr,
        cast(contracted_fee_idr as decimal(18, 2)) as contracted_fee_idr,
        cast(expected_net_idr as decimal(18, 2)) as expected_net_idr,
        cast(bank_gross_amount_idr as decimal(18, 2)) as bank_gross_amount_idr,
        cast(bank_fee_amount_idr as decimal(18, 2)) as bank_fee_amount_idr,
        cast(bank_net_settled_idr as decimal(18, 2)) as bank_net_settled_idr,
        cast(variance_idr as decimal(18, 2)) as variance_idr,
        cast(variance_pct as decimal(10, 4)) as variance_pct,
        cast(applicable_tolerance_pct as decimal(6, 4)) as applicable_tolerance_pct,
        cast(reconciliation_status as string) as reconciliation_status,
        cast(
            reconciliation_status not in ('EXACT_MATCH', 'MATCHED_WITHIN_THRESHOLD')
            as boolean
        ) as is_discrepancy,
        cast(current_timestamp() as timestamp) as reconciled_at
    from classified
)

select * from final
