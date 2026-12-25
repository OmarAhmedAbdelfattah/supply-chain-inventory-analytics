-- The extract re-reads rows at the watermark (>=), so the same version can arrive twice; latest wins.

select distinct on (po_id)
    po_id,
    supplier_id,
    warehouse_id,
    order_date::date as order_date,
    status,
    created_at::timestamp as created_at,
    updated_at::timestamp as updated_at
from {{ source('raw', 'erp_purchase_orders') }}
order by po_id asc, updated_at::timestamp desc, _loaded_at desc
