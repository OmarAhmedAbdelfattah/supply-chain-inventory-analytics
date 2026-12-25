-- Every received PO line was confirmed on the supplier portal first.

select l.po_line_id
from {{ ref('fct_po_lines') }} as l
left join {{ ref('stg_portal__shipment_confirmations') }} as c on l.po_line_id = c.po_line_id
where l.first_receipt_date is not null and c.po_line_id is null
