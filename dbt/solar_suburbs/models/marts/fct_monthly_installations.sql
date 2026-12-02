-- Fact table: one row per postcode, technology and month, with installations AND
-- capacity side by side (the staging model has them as separate rows: a "pivot").

select
    postcode || '|' || technology || '|' || {{ year_month('year', 'month') }} as installation_key,
    postcode,
    max(state)                                                        as state,
    technology,
    month_start,
    sum(case when measure = 'installations' then value end)          as installations,
    sum(case when measure = 'capacity' then value end)               as capacity,
    max(case when measure = 'capacity' then unit end)                 as capacity_unit,
    year
from {{ ref('stg_cer__installations') }}
group by postcode, technology, month_start, year, month
