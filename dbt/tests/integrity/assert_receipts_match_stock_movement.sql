-- Book stock moves by receipts minus shipments: today's closing stock = yesterday's + received - shipped.

with daily as (

    select
        *,
        lag(on_hand_qty) over (partition by warehouse_id, sku order by stock_date) as previous_on_hand
    from {{ ref('fct_inventory_daily') }}

)

select
    stock_date,
    warehouse_id,
    sku,
    previous_on_hand,
    qty_received,
    qty_shipped,
    on_hand_qty
from daily
where previous_on_hand is not null and on_hand_qty <> previous_on_hand + qty_received - qty_shipped
