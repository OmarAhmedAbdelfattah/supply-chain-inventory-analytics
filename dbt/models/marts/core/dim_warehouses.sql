select distinct
    warehouse_id,
    case warehouse_id
        when 'WH-CAI' then 'Cairo'
        when 'WH-ALX' then 'Alexandria'
        when 'WH-RUH' then 'Riyadh'
    end as city
from {{ ref('stg_wms__stock_snapshots') }}
