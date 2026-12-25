select distinct on (po_line_id)
    po_line_id,
    po_id,
    line_number::integer as line_number,
    sku,
    warehouse_id,
    qty_ordered::integer as qty_ordered,
    unit_cost::numeric(12, 2) as unit_cost,
    promised_date::date as promised_date,
    status,
    created_at::timestamp as created_at,
    updated_at::timestamp as updated_at
from {{ source('raw', 'erp_po_lines') }}
order by po_line_id asc, updated_at::timestamp desc, _loaded_at desc
