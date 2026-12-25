-- Two kinds of repeats: the same receipt id re-sent in a later file (delivery noise, dropped here) and
-- one physical receipt scanned twice under a new id (a real WMS error, flagged and kept for the DQ model).

with deduped as (

    select distinct on (receipt_id)
        receipt_id,
        po_id,
        po_line_id,
        sku,
        warehouse_id,
        qty_received::integer as qty_received,
        received_at::timestamp as received_at,
        receipt_type,
        _source_file as source_file,
        _loaded_at::timestamptz as loaded_at
    from {{ source('raw', 'wms_goods_receipts') }}
    order by receipt_id asc, _loaded_at asc

),

flagged as (

    select
        *,
        lag(received_at) over (
            partition by po_line_id, qty_received order by received_at, receipt_id
        ) as previous_same_receipt_at
    from deduped

)

select
    receipt_id,
    po_id,
    po_line_id,
    sku,
    warehouse_id,
    qty_received,
    received_at,
    received_at::date as receipt_date,
    receipt_type,
    coalesce(
        po_line_id is not null
        and received_at - previous_same_receipt_at <= {{ var('duplicate_scan_seconds') }} * interval '1 second',
        false
    ) as is_duplicate_scan,
    source_file,
    loaded_at
from flagged
