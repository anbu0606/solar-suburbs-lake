-- The headline story: since CER started reporting batteries (July 2025), how many
-- home batteries were installed for every 100 rooftop solar systems, per state?
-- (Above 100 is possible: many batteries are added to homes that already had solar.)

with monthly as (

    select
        state,
        month_start,
        sum(case when technology = 'solar_pv' then installations else 0 end) as solar_installations,
        sum(case when technology = 'battery'  then installations else 0 end) as battery_installations
    from {{ ref('mart_state_monthly') }}
    where month_start >= date '2025-07-01'
    group by state, month_start

)

select
    state,
    month_start,
    solar_installations,
    battery_installations,
    case when solar_installations > 0
         then round(100.0 * battery_installations / solar_installations, 1) end as batteries_per_100_solar
from monthly
