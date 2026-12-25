-- The SUP-07 slip (orders placed in Q3 2026) must keep SUP-07 the worst supplier by
-- delay in that quarter, at least 10 days over its own first-half average.

with q3 as (

    select
        supplier_id,
        avg_delay_vs_promise,
        rank() over (order by avg_delay_vs_promise desc) as delay_rank
    from {{ ref('rpt_supplier_lead_time') }}
    where order_quarter = date '2026-07-01'

),

h1 as (

    select avg(avg_delay_vs_promise) as baseline_delay
    from {{ ref('rpt_supplier_lead_time') }}
    where supplier_id = 'SUP-07' and order_quarter in (date '2026-01-01', date '2026-04-01')

)

select
    q3.supplier_id,
    q3.delay_rank,
    q3.avg_delay_vs_promise,
    h1.baseline_delay
from q3
cross join h1
where q3.supplier_id = 'SUP-07' and (q3.delay_rank > 1 or q3.avg_delay_vs_promise < h1.baseline_delay + 10)
