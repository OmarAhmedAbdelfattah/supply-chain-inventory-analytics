-- Safety stock covers demand and lead-time variability together:
--   SS  = z * sqrt(LT * sd_d^2 + d^2 * sd_LT^2)
--   ROP = d * LT + SS
-- d and sd_d are daily shipments over the last 90 days outside stock-outs (stock-out days would understate
-- demand); LT and sd_LT come from the supplier's received lines over the same window.

with daily as (

    select * from {{ ref('fct_inventory_daily') }}

),

as_of as (

    select max(stock_date) as as_of_date from daily

),

demand as (

    select
        d.warehouse_id,
        d.sku,
        avg(d.qty_shipped) as avg_daily_demand,
        stddev_samp(d.qty_shipped) as sd_daily_demand
    from daily as d
    cross join as_of as a
    where d.stock_date > a.as_of_date - 90 and not d.is_stockout
    group by d.warehouse_id, d.sku

),

lead_time as (

    select
        l.supplier_id,
        avg(l.actual_lead_days) as avg_lead_days,
        coalesce(stddev_samp(l.actual_lead_days), 0) as sd_lead_days
    from {{ ref('fct_po_lines') }} as l
    cross join as_of as a
    where l.first_receipt_date > a.as_of_date - 90
    group by l.supplier_id

),

current_stock as (

    select
        d.warehouse_id,
        d.sku,
        d.on_hand_qty
    from daily as d
    inner join as_of as a on d.stock_date = a.as_of_date

),

open_orders as (

    select
        warehouse_id,
        sku,
        sum(greatest(qty_ordered - qty_received, 0)) as qty_on_order
    from {{ ref('fct_po_lines') }}
    where status <> 'closed'
    group by warehouse_id, sku

),

calc as (

    select
        d.warehouse_id,
        d.sku,
        i.supplier_id,
        d.avg_daily_demand,
        d.sd_daily_demand,
        lt.avg_lead_days,
        lt.sd_lead_days,
        {{ var('service_level_z') }} * sqrt(
            lt.avg_lead_days * power(coalesce(d.sd_daily_demand, 0), 2)
            + power(d.avg_daily_demand, 2) * power(lt.sd_lead_days, 2)
        ) as safety_stock
    from demand as d
    inner join {{ ref('dim_items') }} as i on d.sku = i.sku
    inner join lead_time as lt on i.supplier_id = lt.supplier_id

)

select
    c.warehouse_id,
    c.sku,
    c.supplier_id,
    round(c.avg_daily_demand, 2) as avg_daily_demand,
    round(c.sd_daily_demand, 2) as sd_daily_demand,
    round(c.avg_lead_days, 1) as avg_lead_days,
    round(c.sd_lead_days, 2) as sd_lead_days,
    ceil(c.safety_stock) as safety_stock,
    ceil(c.avg_daily_demand * c.avg_lead_days + c.safety_stock) as reorder_point,
    s.on_hand_qty,
    coalesce(o.qty_on_order, 0) as qty_on_order,
    s.on_hand_qty + coalesce(o.qty_on_order, 0) <= ceil(c.avg_daily_demand * c.avg_lead_days + c.safety_stock)
        as reorder_now
from calc as c
left join current_stock as s on c.warehouse_id = s.warehouse_id and c.sku = s.sku
left join open_orders as o on c.warehouse_id = o.warehouse_id and c.sku = o.sku
