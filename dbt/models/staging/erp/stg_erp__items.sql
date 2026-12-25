select distinct on (sku)
    sku,
    item_name,
    category,
    supplier_id,
    unit_cost::numeric(12, 2) as unit_cost,
    unit_price::numeric(12, 2) as unit_price,
    case_pack::integer as case_pack,
    updated_at::timestamp as updated_at
from {{ source('raw', 'erp_items') }}
order by sku asc, updated_at::timestamp desc
