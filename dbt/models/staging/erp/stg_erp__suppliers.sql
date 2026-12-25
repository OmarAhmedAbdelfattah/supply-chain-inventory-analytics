select distinct on (supplier_id)
    supplier_id,
    supplier_name,
    promised_lead_days::integer as promised_lead_days,
    updated_at::timestamp as updated_at
from {{ source('raw', 'erp_suppliers') }}
order by supplier_id asc, updated_at::timestamp desc
