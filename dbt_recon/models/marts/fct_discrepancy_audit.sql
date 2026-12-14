with 

discrepancy as(
    select *,

    greatest(
        date_diff(
            current_date(), coalesce(cast(event_timestamp as date),settlement_date)
            )
            ,0) as days_outstanding

    from {{ ref('fct_reconciliation') }}
    where is_discrepancy = true
),

enriched as (
    select *,
    case 
        when reconciliation_status  in('STATUS_MISMATCH','MISSING_IN_INTERNAL') then 'CRITICAL'
        when reconciliation_status = 'AMOUNT_MISMATCH' then 'HIGH'
        when reconciliation_status = 'UNSETTLED_INTERNAL' and days_outstanding > 3 then 'MEDIUM'
        when reconciliation_status = 'UNSETTLED_INTERNAL' and days_outstanding <= 3 then 'LOW'
    end as discrepancy_severity,

    case
        when reconciliation_status = 'MISSING_IN_INTERNAL' then 'UNTRACKED_IN_INTERNAL'
        when reconciliation_status  in('STATUS_MISMATCH', 'AMOUNT_MISMATCH') then 'SETTLED_WITH_ANOMALY'
        when reconciliation_status = 'UNSETTLED_INTERNAL' and days_outstanding > 3 then 'OVER_3_DAYS_OVERDUE'
        when reconciliation_status = 'UNSETTLED_INTERNAL' and days_outstanding <= 3 then '0-3_DAYS_LATE_ARRIVING'
    end as aging_bucket,

    case
        when reconciliation_status = 'MISSING_IN_INTERNAL' then 'verify unknown bank mutation'
        when reconciliation_status = 'STATUS_MISMATCH' then 'check potentially refund and chargeback'
        when reconciliation_status = 'UNSETTLED_INTERNAL' then 'monitored bank cliring cycle'
        when reconciliation_status = 'AMOUNT_MISMATCH' then 'escalate tariff diference into gateway'
    end as audit_action_hint
    
    from discrepancy
),

final as (
    select
    transaction_id,
    event_id,
    settlement_id,
    gateway_name,
    bank_name,
    reconciliation_status,
    discrepancy_severity,
    aging_bucket,
    days_outstanding,
    expected_net_idr,
    bank_net_settled_idr,
    variance_idr,
    variance_pct,
    audit_action_hint,
    current_timestamp() as reconciled_at

    from enriched
)

select * from final
