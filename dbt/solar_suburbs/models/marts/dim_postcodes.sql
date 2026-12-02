-- One row per postcode: where it is and how far its solar story has come.

select
    postcode,
    max(state)                                                                   as state,
    sum(case when technology = 'solar_pv' then installations else 0 end)         as solar_installations_since_2011,
    sum(case when technology = 'solar_pv' then capacity else 0 end)              as solar_capacity_kw_since_2011,
    sum(case when technology = 'battery' then installations else 0 end)          as battery_installations,
    min(case when technology = 'solar_pv' and installations > 0 then month_start end) as first_solar_month
from {{ ref('fct_monthly_installations') }}
group by postcode
