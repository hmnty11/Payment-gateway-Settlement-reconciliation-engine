select recon.transaction_id, recon.reconciliation_status, recon.is_discrepancy, discre.transaction_id as audit_transaction_id
from {{ ref('fct_reconciliation') }} as recon left join {{ ref('fct_discrepancy_audit') }} as discre on 
recon.transaction_id = discre.transaction_id

where (recon.is_discrepancy = true and  isnull(discre.transaction_id)) or (recon.is_discrepancy = false and isnotnull(discre.transaction_id))


