select distinct on (confirmation_id)
    confirmation_id,
    supplier_id,
    po_id,
    po_line_id,
    sku,
    qty_shipped::integer as qty_shipped,
    ship_date::date as ship_date,
    expected_arrival_date::date as expected_arrival_date,
    _loaded_at::timestamptz as loaded_at
from {{ source('raw', 'portal_shipment_confirmations') }}
order by confirmation_id asc, _loaded_at desc
