-- OTIF per supplier and month of the promised date, for lines that were due.

select
    supplier_id,
    date_trunc('month', promised_date)::date as promised_month,
    count(*) as due_lines,
    count(*) filter (where is_on_time) as on_time_lines,
    count(*) filter (where is_in_full) as in_full_lines,
    count(*) filter (where is_otif) as otif_lines,
    round(100.0 * count(*) filter (where is_on_time) / count(*), 2) as on_time_pct,
    round(100.0 * count(*) filter (where is_in_full) / count(*), 2) as in_full_pct,
    round(100.0 * count(*) filter (where is_otif) / count(*), 2) as otif_pct,
    round(avg(days_late) filter (where days_late > 0), 2) as avg_days_late_when_late
from {{ ref('fct_po_lines') }}
where is_due
group by supplier_id, date_trunc('month', promised_date)::date
