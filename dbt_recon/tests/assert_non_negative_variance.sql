select transaction_id , variance_idr
from {{ ref('fct_reconciliation') }}
where variance_idr < 0 or isnull(variance_idr)
