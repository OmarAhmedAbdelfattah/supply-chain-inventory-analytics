{{
    config(
        materialized='incremental',
        unique_key=['stock_date', 'warehouse_id', 'sku'],
        incremental_strategy='delete+insert',
    )
}}

-- Daily stock position with value and the lost-sales estimate. Incremental on the latest snapshot load:
-- a re-delivered snapshot file moves the watermark and its rows are rebuilt.
-- Lost units on a stock-out day = the SKU's average daily shipments over the previous non-stock-out days
-- minus what still shipped that day.

with daily as (

    select * from {{ ref('int_inventory__daily') }}

),

baseline as (

    select
        d.*,
        avg(case when not d.is_stockout then d.qty_shipped end) over (
            partition by d.warehouse_id, d.sku order by d.stock_date
            rows between {{ var('baseline_days') }} preceding and 1 preceding
        ) as baseline_daily_demand
    from daily as d

)

select
    b.stock_date,
    b.warehouse_id,
    b.sku,
    b.on_hand_qty,
    b.qty_shipped,
    b.qty_received,
    b.is_stockout,
    b.is_negative_stock,
    round(b.baseline_daily_demand, 2) as baseline_daily_demand,
    case
        when b.is_stockout then greatest(round(coalesce(b.baseline_daily_demand, 0) - b.qty_shipped, 2), 0)
        else 0
    end as est_lost_units,
    i.unit_cost,
    i.unit_price,
    greatest(b.on_hand_qty, 0) * i.unit_cost as stock_value,
    b.qty_shipped * i.unit_cost as cogs,
    b.qty_shipped * i.unit_price as revenue,
    b.loaded_at
from baseline as b
inner join {{ ref('dim_items') }} as i on b.sku = i.sku
{% if is_incremental() %}
    where b.loaded_at > (select max(t.loaded_at) from {{ this }} as t)
{% endif %}
