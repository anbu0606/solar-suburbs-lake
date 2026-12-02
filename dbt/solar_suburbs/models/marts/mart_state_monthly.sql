-- Reporting mart: installations and capacity per state, technology and month.
-- Partitioned by year (partition column must be the LAST column for Athena CTAS).
{{ config(partitioned_by=['year']) }}

select
    state,
    technology,
    month_start,
    sum(installations) as installations,
    sum(capacity)      as capacity,
    max(capacity_unit) as capacity_unit,
    year
from {{ ref('fct_monthly_installations') }}
group by state, technology, month_start, year
