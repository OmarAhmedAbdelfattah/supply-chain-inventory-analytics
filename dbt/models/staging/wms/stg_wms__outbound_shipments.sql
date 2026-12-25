select distinct on (ship_date, warehouse_id, sku)
    ship_date::date as ship_date,
    warehouse_id,
    sku,
    qty_shipped::integer as qty_shipped,
    order_lines::integer as order_lines,
    _loaded_at::timestamptz as loaded_at
from {{ source('raw', 'wms_outbound_shipments') }}
order by ship_date asc, warehouse_id asc, sku asc, _loaded_at desc
