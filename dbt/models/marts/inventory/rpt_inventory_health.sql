-- Per warehouse and SKU over the loaded history: turnover, days of inventory, working capital and ABC/XYZ.
-- ABC: cumulative share of revenue (A up to 80%, B up to 95%). XYZ: coefficient of variation of weekly
-- shipments (X below 0.5, Y below 1.0, Z above), computed across warehouses per SKU.

with daily as (

    select * from {{ ref('fct_inventory_daily') }}

),

latest as (

    select max(stock_date) as as_of_date from daily

),

per_sku_wh as (

    select
        warehouse_id,
        sku,
        avg(greatest(on_hand_qty, 0) * unit_cost) as avg_stock_value,
        sum(cogs) as cogs,
        sum(revenue) as revenue,
        sum(qty_shipped) as units_shipped,
        count(*) as days_observed,
        count(*) filter (where is_stockout) as stockout_days
    from daily
    group by warehouse_id, sku

),

current_stock as (

    select
        d.warehouse_id,
        d.sku,
        d.on_hand_qty as current_on_hand,
        d.stock_value as current_stock_value
    from daily as d
    inner join latest as l on d.stock_date = l.as_of_date

),

weekly as (

    select
        sku,
        date_trunc('week', stock_date) as week_start,
        sum(qty_shipped) as units
    from daily
    group by sku, date_trunc('week', stock_date)

),

xyz as (

    select
        sku,
        stddev_samp(units) / nullif(avg(units), 0) as demand_cv
    from weekly
    group by sku

),

abc as (

    select
        sku,
        sum(revenue) as sku_revenue,
        sum(sum(revenue)) over (order by sum(revenue) desc, sku)
        / sum(sum(revenue)) over () as cumulative_share
    from daily
    group by sku

)

select
    p.warehouse_id,
    p.sku,
    i.category,
    i.supplier_id,
    c.current_on_hand,
    c.current_stock_value as working_capital,
    round(p.avg_stock_value, 2) as avg_stock_value,
    round(p.cogs, 2) as cogs,
    round(p.revenue, 2) as revenue,
    p.units_shipped,
    p.stockout_days,
    round(p.cogs * 365.0 / p.days_observed / nullif(p.avg_stock_value, 0), 2) as annual_turnover,
    round(p.avg_stock_value / nullif(p.cogs / p.days_observed, 0), 1) as days_of_inventory,
    case when a.cumulative_share <= 0.8 then 'A' when a.cumulative_share <= 0.95 then 'B' else 'C' end as abc_class,
    case when x.demand_cv < 0.5 then 'X' when x.demand_cv < 1.0 then 'Y' else 'Z' end as xyz_class,
    round(x.demand_cv, 3) as demand_cv
from per_sku_wh as p
inner join {{ ref('dim_items') }} as i on p.sku = i.sku
left join current_stock as c on p.warehouse_id = c.warehouse_id and p.sku = c.sku
left join abc as a on p.sku = a.sku
left join xyz as x on p.sku = x.sku
