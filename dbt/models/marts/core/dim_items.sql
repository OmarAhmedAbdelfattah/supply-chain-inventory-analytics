select
    i.sku,
    i.item_name,
    i.category,
    i.supplier_id,
    s.supplier_name,
    i.unit_cost,
    i.unit_price,
    i.case_pack
from {{ ref('stg_erp__items') }} as i
left join {{ ref('stg_erp__suppliers') }} as s on i.supplier_id = s.supplier_id
