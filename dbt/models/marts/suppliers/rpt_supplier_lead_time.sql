-- Lead time and its variability per supplier and quarter of the order date. CV = sd / mean.

select
    l.supplier_id,
    date_trunc('quarter', l.order_date)::date as order_quarter,
    count(*) as received_lines,
    max(s.promised_lead_days) as promised_lead_days,
    round(avg(l.actual_lead_days), 2) as avg_lead_days,
    round(stddev_samp(l.actual_lead_days), 2) as sd_lead_days,
    round(stddev_samp(l.actual_lead_days) / nullif(avg(l.actual_lead_days), 0), 3) as cv_lead_time,
    percentile_cont(0.9) within group (order by l.actual_lead_days) as p90_lead_days,
    round(avg(l.actual_lead_days) - max(s.promised_lead_days), 2) as avg_delay_vs_promise
from {{ ref('fct_po_lines') }} as l
inner join {{ ref('dim_suppliers') }} as s on l.supplier_id = s.supplier_id
where l.first_receipt_date is not null
group by l.supplier_id, date_trunc('quarter', l.order_date)::date
