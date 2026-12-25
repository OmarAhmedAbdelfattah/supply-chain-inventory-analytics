select
    supplier_id,
    supplier_name,
    promised_lead_days
from {{ ref('stg_erp__suppliers') }}
