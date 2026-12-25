select distinct on (snapshot_date, warehouse_id, sku)
    snapshot_date::date as snapshot_date,
    warehouse_id,
    sku,
    on_hand_qty::integer as on_hand_qty,
    _loaded_at::timestamptz as loaded_at
from {{ source('raw', 'wms_stock_snapshots') }}
order by snapshot_date asc, warehouse_id asc, sku asc, _loaded_at desc
