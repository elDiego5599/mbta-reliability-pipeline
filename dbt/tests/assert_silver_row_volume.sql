{{
    config(
        severity = 'warn',
        meta={
            'dagster': {
                'ref': {'name': 'stg_fetch_log', 'package_name': 'mbta_reliability'}
            }
        }
    )
}}

-- One row per feed and closed hour whose current silver row volume is outside
-- the configured range around the same hour from the prior week.

with clock as (
    select
        max(attempt_at) as attempt_now
    from {{ ref('stg_fetch_log') }}
),

clock_bounds as (
    select
        cast(floor(attempt_now / 3600) * 3600 as bigint) as closed_hour_start
    from clock
),

date_bounds as (
    select
        clock_bounds.closed_hour_start
            - {{ var('quality_window_hours') }} * 3600
            - {{ var('volume_lookback_days') }} * 86400 as prior_range_start,
        clock_bounds.closed_hour_start - 1 as range_end
    from clock_bounds
),

vehicle_counts as (
    select
        'VehiclePositions' as feed,
        cast(floor(header_ts / 3600) * 3600 as bigint) as hour_start_ts,
        cast(count(*) as bigint) as row_count
    from {{ source('silver', 'vehicle_positions') }} as silver
    cross join date_bounds
    where silver.date >= make_timestamp(date_bounds.prior_range_start * 1000000)::date
      and silver.date <= make_timestamp(date_bounds.range_end * 1000000)::date
    group by cast(floor(header_ts / 3600) * 3600 as bigint)
),

trip_update_counts as (
    select
        'TripUpdates' as feed,
        cast(floor(header_ts / 3600) * 3600 as bigint) as hour_start_ts,
        cast(count(*) as bigint) as row_count
    from {{ source('silver', 'trip_updates') }} as silver
    cross join date_bounds
    where silver.date >= make_timestamp(date_bounds.prior_range_start * 1000000)::date
      and silver.date <= make_timestamp(date_bounds.range_end * 1000000)::date
    group by cast(floor(header_ts / 3600) * 3600 as bigint)
),

alert_counts as (
    select
        'Alerts' as feed,
        cast(floor(header_ts / 3600) * 3600 as bigint) as hour_start_ts,
        cast(count(*) as bigint) as row_count
    from {{ source('silver', 'alerts') }} as silver
    cross join date_bounds
    where silver.date >= make_timestamp(date_bounds.prior_range_start * 1000000)::date
      and silver.date <= make_timestamp(date_bounds.range_end * 1000000)::date
    group by cast(floor(header_ts / 3600) * 3600 as bigint)
),

hour_counts as (
    select * from vehicle_counts
    union all
    select * from trip_update_counts
    union all
    select * from alert_counts
),

feeds as (
{% for feed in var('poll_interval_s').keys() %}
    select '{{ feed }}' as feed
    {% if not loop.last %}union all{% endif %}
{% endfor %}
),

spine as (
    select
        feeds.feed,
        cast(hour_start.hour_start_ts as bigint) as hour_start_ts
    from feeds
    cross join clock_bounds
    cross join generate_series(
        clock_bounds.closed_hour_start - {{ var('quality_window_hours') }} * 3600,
        clock_bounds.closed_hour_start - 3600,
        3600
    ) as hour_start(hour_start_ts)
)

select
    spine.feed,
    spine.hour_start_ts,
    coalesce(hour_counts.row_count, cast(0 as bigint)) as current_rows,
    prior_counts.row_count as prior_rows,
    cast(coalesce(hour_counts.row_count, cast(0 as bigint)) as double)
        / cast(prior_counts.row_count as double) as ratio
from spine
left join hour_counts
    on hour_counts.feed = spine.feed
   and hour_counts.hour_start_ts = spine.hour_start_ts
left join hour_counts as prior_counts
    on prior_counts.feed = spine.feed
   and prior_counts.hour_start_ts =
       spine.hour_start_ts - {{ var('volume_lookback_days') }} * 86400
where prior_counts.row_count is not null
  and prior_counts.row_count > 0
  and (
      cast(coalesce(hour_counts.row_count, cast(0 as bigint)) as double)
          / cast(prior_counts.row_count as double)
          < 1 - {{ var('max_volume_deviation') }}
      or cast(coalesce(hour_counts.row_count, cast(0 as bigint)) as double)
          / cast(prior_counts.row_count as double)
          > 1 + {{ var('max_volume_deviation') }}
  )
