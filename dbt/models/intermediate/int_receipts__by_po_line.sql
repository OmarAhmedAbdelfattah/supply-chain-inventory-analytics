-- Receipt history per PO line, without second scans of the same physical receipt.

with receipts as (

    select *
    from {{ ref('stg_wms__goods_receipts') }}
    where receipt_type = 'po' and not is_duplicate_scan

),

ranked as (

    select
        *,
        row_number() over (partition by po_line_id order by received_at, receipt_id) as receipt_number
    from receipts

)

select
    po_line_id,
    count(*) as receipt_count,
    sum(qty_received) as qty_received,
    min(receipt_date) as first_receipt_date,
    max(receipt_date) as last_receipt_date,
    max(qty_received) filter (where receipt_number = 1) as first_receipt_qty
from ranked
group by po_line_id
