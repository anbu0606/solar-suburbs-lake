-- Installations and capacity can never be negative.
select installation_key, installations, capacity
from {{ ref('fct_monthly_installations') }}
where installations < 0 or capacity < 0
