select
    date_trunc('month', stock_date)::date as stock_month,
    warehouse_id,
    sku,
    count(*) filter (where is_stockout) as stockout_days,
    sum(est_lost_units) as est_lost_units,
    round(sum(est_lost_units * unit_price), 2) as est_lost_revenue,
    round(sum(est_lost_units * (unit_price - unit_cost)), 2) as est_lost_margin
from {{ ref('fct_inventory_daily') }}
group by 1, 2, 3
