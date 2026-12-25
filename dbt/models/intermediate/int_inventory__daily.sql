-- One row per day, warehouse and SKU: closing book stock, units shipped and units received.

with snapshots as (

    select * from {{ ref('stg_wms__stock_snapshots') }}

),

shipped as (

    select * from {{ ref('stg_wms__outbound_shipments') }}

),

received as (

    select
        receipt_date,
        warehouse_id,
        sku,
        sum(qty_received) as qty_received
    from {{ ref('stg_wms__goods_receipts') }}
    where not is_duplicate_scan
    group by receipt_date, warehouse_id, sku

)

select
    s.snapshot_date as stock_date,
    s.warehouse_id,
    s.sku,
    s.on_hand_qty,
    coalesce(o.qty_shipped, 0) as qty_shipped,
    coalesce(r.qty_received, 0) as qty_received,
    s.on_hand_qty = 0 as is_stockout,
    s.on_hand_qty < 0 as is_negative_stock,
    s.loaded_at
from snapshots as s
left join shipped as o
    on s.snapshot_date = o.ship_date and s.warehouse_id = o.warehouse_id and s.sku = o.sku
left join received as r
    on s.snapshot_date = r.receipt_date and s.warehouse_id = r.warehouse_id and s.sku = r.sku
