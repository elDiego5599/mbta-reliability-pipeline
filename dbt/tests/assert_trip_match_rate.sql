{{
    config(
        severity = 'error',
        meta={
            'dagster': {
                'ref': {'name': 'int_static_active_version', 'package_name': 'mbta_reliability'}
            }
        }
    )
}}

-- One row when the unmatched share on the latest service date is above the
-- floor, or when there are no scheduled observed trips.

with scheduled_observed as (
    select
        strptime(trip__start_date, '%Y%m%d')::date as service_date,
        trip__trip_id as trip_id
    from {{ ref('stg_vehicle_positions') }}
    where trip__trip_id is not null
      and trip__start_date is not null
      and coalesce(trip__schedule_relationship, 'SCHEDULED') <> 'ADDED'
),

latest as (
    select max(service_date) as service_date
    from scheduled_observed
),

observed_trips as (
    select distinct
        scheduled_observed.service_date,
        scheduled_observed.trip_id
    from scheduled_observed
    inner join latest
        on latest.service_date = scheduled_observed.service_date
),

active_trips as (
    select distinct
        trips.trip_id
    from {{ ref('stg_static__trips') }} as trips
    inner join {{ ref('int_static_active_version') }} as active
        on active.feed_version = trips.feed_version
    inner join latest
        on latest.service_date = active.service_date
),

matched as (
    select
        observed_trips.service_date,
        observed_trips.trip_id,
        active_trips.trip_id is not null as has_static_match
    from observed_trips
    left join active_trips
        on active_trips.trip_id = observed_trips.trip_id
),

result as (
    select
        cast(max(service_date) as date) as service_date,
        cast(count(*) as bigint) as trips,
        cast(count(*) filter (where not has_static_match) as bigint) as unmatched,
        cast(count(*) filter (where not has_static_match) as double)
            / nullif(cast(count(*) as double), 0) as unmatched_share
    from matched
)

select
    result.service_date,
    result.trips,
    result.unmatched,
    cast(result.unmatched_share as double) as unmatched_share
from result
where result.trips > 0
  and result.unmatched_share > 1 - {{ var('min_trip_match_rate') }}

union all

select
    cast(null as date) as service_date,
    cast(0 as bigint) as trips,
    cast(0 as bigint) as unmatched,
    cast(1.0 as double) as unmatched_share
where not exists (
    select 1
    from scheduled_observed
)
