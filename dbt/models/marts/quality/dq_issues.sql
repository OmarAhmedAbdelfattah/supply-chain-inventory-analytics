-- Data issues detected in the sources, one row per affected entity.

select
    'duplicate_receipt' as issue_type,
    receipt_id as entity_key,
    receipt_date as issue_date
from {{ ref('stg_wms__goods_receipts') }}
where is_duplicate_scan
union all
select
    'negative_stock' as issue_type,
    sku || '|' || warehouse_id as entity_key,
    min(stock_date) as issue_date
from {{ ref('fct_inventory_daily') }}
where is_negative_stock
group by sku, warehouse_id
union all
select
    'partial_delivery' as issue_type,
    po_line_id as entity_key,
    first_receipt_date as issue_date
from {{ ref('fct_po_lines') }}
where is_partial
