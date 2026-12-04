{{
    config(
        severity = 'warn',
        meta={
            'dagster': {
                'ref': {'name': 'int_feed_coverage', 'package_name': 'mbta_reliability'}
            }
        }
    )
}}

-- One row per feed and closed UTC hour below the coverage floor. If the
-- window has no rows, one failure row per feed so missing input cannot pass.

with clock as (
    select
        max(attempt_at) as attempt_now
    from {{ ref('stg_fetch_log') }}
),

clock_bounds as (
    select
        cast(floor(attempt_now / 3600) * 3600 as bigint) as closed_hour_start,
        cast(attempt_now as bigint) as attempt_now
    from clock
),

hourly as (
    select
        feed,
        cast(floor(minute_ts / 3600) * 3600 as bigint) as hour_start_ts,
        sum(fresh_successes) as fresh_successes,
        sum(expected_polls) as expected_polls,
        least(
            cast(1.0 as double),
            cast(sum(fresh_successes) as double) / nullif(cast(sum(expected_polls) as double), 0)
        ) as coverage
    from {{ ref('int_feed_coverage') }}
    cross join clock_bounds
    where cast(floor(minute_ts / 3600) * 3600 as bigint)
            >= clock_bounds.closed_hour_start - {{ var('quality_window_hours') }} * 3600
      and cast(floor(minute_ts / 3600) * 3600 as bigint)
            < clock_bounds.closed_hour_start
    group by feed, cast(floor(minute_ts / 3600) * 3600 as bigint)
),

feeds as (
{% for feed in var('poll_interval_s').keys() %}
    select '{{ feed }}' as feed
    {% if not loop.last %}union all{% endif %}
{% endfor %}
),

missing_input as (
    select not exists (
        select 1
        from hourly
    ) as is_missing
)

select
    hourly.feed,
    hourly.hour_start_ts,
    hourly.fresh_successes,
    hourly.expected_polls,
    hourly.coverage
from hourly
where hourly.coverage < {{ var('min_hour_coverage') }}

{% if var('poll_interval_s') %}
union all

select
    feeds.feed,
    cast(null as bigint) as hour_start_ts,
    cast(0 as bigint) as fresh_successes,
    cast(0 as bigint) as expected_polls,
    cast(0.0 as double) as coverage
from feeds
cross join missing_input
where missing_input.is_missing
{% endif %}
