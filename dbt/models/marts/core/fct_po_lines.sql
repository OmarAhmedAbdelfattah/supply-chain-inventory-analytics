-- One row per PO line with its delivery outcome.
-- On time = first receipt on or before the promised date; in full = that first receipt was the whole
-- quantity; OTIF = both. Lines still open are only judged once their promised date has passed.

with lines as (

    select * from {{ ref('stg_erp__po_lines') }}

),

pos as (

    select * from {{ ref('stg_erp__purchase_orders') }}

),

receipts as (

    select * from {{ ref('int_receipts__by_po_line') }}

),

as_of as (

    select max(snapshot_date) as as_of_date from {{ ref('stg_wms__stock_snapshots') }}

)

select
    l.po_line_id,
    l.po_id,
    p.supplier_id,
    l.warehouse_id,
    l.sku,
    p.order_date,
    l.promised_date,
    l.promised_date - p.order_date as promised_lead_days,
    l.qty_ordered,
    l.unit_cost,
    l.qty_ordered * l.unit_cost as order_value,
    coalesce(r.qty_received, 0) as qty_received,
    coalesce(r.receipt_count, 0) as receipt_count,
    r.first_receipt_date,
    r.last_receipt_date,
    r.first_receipt_date - p.order_date as actual_lead_days,
    r.first_receipt_date - l.promised_date as days_late,
    l.status,
    r.first_receipt_date is not null or l.promised_date < a.as_of_date as is_due,
    r.first_receipt_date <= l.promised_date as is_on_time,
    r.first_receipt_qty >= l.qty_ordered as is_in_full,
    coalesce(r.first_receipt_date <= l.promised_date and r.first_receipt_qty >= l.qty_ordered, false) as is_otif,
    r.receipt_count > 1 or (r.first_receipt_qty < l.qty_ordered) as is_partial
from lines as l
inner join pos as p on l.po_id = p.po_id
left join receipts as r on l.po_line_id = r.po_line_id
cross join as_of as a
