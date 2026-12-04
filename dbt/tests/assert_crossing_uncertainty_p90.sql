{{
    config(
        severity = 'warn',
        meta={
            'dagster': {
                'ref': {'name': 'int_stop_crossings', 'package_name': 'mbta_reliability'}
            }
        }
    )
}}

-- One row when the latest service date has no crossings, or when its p90
-- crossing uncertainty is above the limit. No rows when no trips were
-- observed.

with scheduled_observed as (
    select
        strptime(trip__start_date, '%Y%m%d')::date as service_date
    from {{ ref('stg_vehicle_positions') }}
    where trip__trip_id is not null
      and trip__start_date is not null
      and coalesce(trip__schedule_relationship, 'SCHEDULED') <> 'ADDED'
),

latest as (
    select max(service_date) as service_date
    from scheduled_observed
),

crossing_stats as (
    select
        crossings.service_date,
        cast(count(*) as bigint) as crossings,
        quantile_disc(crossings.crossing_uncertainty_s, 0.9) as p90_s
    from {{ ref('int_stop_crossings') }} as crossings
    inner join latest
        on latest.service_date = crossings.service_date
    group by crossings.service_date
)

select
    latest.service_date,
    coalesce(crossing_stats.crossings, cast(0 as bigint)) as crossings,
    crossing_stats.p90_s
from latest
left join crossing_stats
    on crossing_stats.service_date = latest.service_date
where latest.service_date is not null
  and (
      crossing_stats.crossings is null
      or crossing_stats.p90_s > {{ var('max_crossing_uncertainty_p90_s') }}
  )
