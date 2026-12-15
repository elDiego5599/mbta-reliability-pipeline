select *
from {{ ref('fct_schedule_adherence') }}
where adherence_status = 'valid'
  and abs(adherence_s) > {{ var('max_plausible_adherence_s') }}
