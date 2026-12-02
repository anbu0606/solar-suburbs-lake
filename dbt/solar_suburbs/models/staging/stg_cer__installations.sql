-- Staging model: one row per dataset, postcode and month, with friendly names.
-- Rule of thumb: staging = clean up and rename, no joins, no aggregation.

with source as (

    select * from {{ source('solar_cleansed', 'installations_monthly') }}

)

select
    postcode,
    state,
    technology,
    measure,
    unit,
    year,
    month,
    {{ month_start('year', 'month') }} as month_start,  -- macro: works on Athena and Snowflake
    value,
    source_load_date
from source
