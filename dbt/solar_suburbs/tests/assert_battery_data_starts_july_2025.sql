-- Warning only: CER battery reporting starts 1 July 2025. Earlier battery months
-- would mean the source changed, which a human should look at.
{{ config(severity='warn') }}

select installation_key, month_start, installations
from {{ ref('fct_monthly_installations') }}
where technology = 'battery'
  and month_start < date '2025-07-01'
  and installations > 0
