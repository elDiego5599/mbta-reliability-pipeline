{{ config(enabled=var('fixture_build', false)) }}

/*
Hand-derived from the fixture: trip 04 reaches stop 2 at 7:42:30 instead of
7:40:30, so its stop 2 to 4 adherence is +120 seconds. At stop 2, trips 03
and 05 stay on schedule, making the adjacent headways 540 + 120 = 660 and
540 - 120 = 420 seconds. The 8:00 local hour has 60 minutes times 2 expected
polls, with two VehiclePositions polls omitted: coverage is 118 / 120.
The 7:00 local hour still counts the 120 second delay as on time.
*/

with checks as (
    select 'late trip adherence is +120 at stops 2 through 4' as failed_check
    where (
        select count(*)
        from {{ ref('fct_schedule_adherence') }}
        where trip_id = 'fixture-trip-04'
          and stop_sequence >= 2
          and adherence_s = 120
          and adherence_status = 'valid'
    ) <> 3

    union all

    select 'headway before late trip is 660 seconds' as failed_check
    where not exists (
        select 1
        from {{ ref('fct_headways') }}
        where trip_id = 'fixture-trip-04'
          and stop_sequence = 2
          and headway_s = 660
          and headway_status = 'valid'
    )

    union all

    select 'headway after late trip is 420 seconds' as failed_check
    where not exists (
        select 1
        from {{ ref('fct_headways') }}
        where trip_id = 'fixture-trip-05'
          and stop_sequence = 2
          and headway_s = 420
          and headway_status = 'valid'
    )

    union all

    select '8:00 local coverage reflects the two missing polls' as failed_check
    where not exists (
        select 1
        from {{ ref('agg_route_hour_reliability') }}
        where service_date = date '2026-11-25'
          and route_id = 'fixture-route'
          and local_hour = 8
          and headway_status = 'reported'
          and abs(vp_coverage - (118.0 / 120.0)) < 1e-12
    )

    union all

    select '7:00 local on-time share remains 1.0' as failed_check
    where not exists (
        select 1
        from {{ ref('agg_route_hour_reliability') }}
        where service_date = date '2026-11-25'
          and route_id = 'fixture-route'
          and local_hour = 7
          and headway_status = 'reported'
          and on_time_share = 1.0
    )
)

select failed_check
from checks
