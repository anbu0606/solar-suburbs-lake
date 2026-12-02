-- Singular test: returns rows only when something is wrong (dbt's rule for tests).
-- The state mart must add up to exactly the installations in the fact table.
with mart as (select coalesce(sum(installations), 0) as total from {{ ref('mart_state_monthly') }}),
     fact as (select coalesce(sum(installations), 0) as total from {{ ref('fct_monthly_installations') }})
select mart.total as mart_total, fact.total as fact_total
from mart cross join fact
where abs(mart.total - fact.total) > 0.5
