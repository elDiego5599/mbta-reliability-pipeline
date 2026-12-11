select *
from {{ ref('fct_schedule_adherence') }}
where adherence_status = 'valid'
  and abs(adherence_s) > 10800
