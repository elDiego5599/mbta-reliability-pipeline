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

-- One row per feed when its stale share on the latest date is above the
-- limit, or when the feed has no attempts on that date.

with latest as (
    select max(snapshot_date) as snapshot_date
    from {{ ref('stg_fetch_log') }}
),

stale_counts as (
    select
        feed,
        cast(count(*) as bigint) as attempts,
        cast(count(*) filter (where coalesce(stale, false)) as bigint) as stale_attempts
    from {{ ref('stg_fetch_log') }} as stg_fetch_log
    cross join latest
    where latest.snapshot_date is not null
      and stg_fetch_log.snapshot_date = latest.snapshot_date
    group by feed
),

feeds as (
{% for feed in var('poll_interval_s').keys() %}
    select '{{ feed }}' as feed
    {% if not loop.last %}union all{% endif %}
{% endfor %}
)

select
    feeds.feed,
    latest.snapshot_date,
    coalesce(stale_counts.attempts, cast(0 as bigint)) as attempts,
    coalesce(stale_counts.stale_attempts, cast(0 as bigint)) as stale_attempts,
    cast(
        stale_counts.stale_attempts as double
    ) / nullif(cast(stale_counts.attempts as double), 0) as stale_share
from feeds
cross join latest
left join stale_counts
    on stale_counts.feed = feeds.feed
where latest.snapshot_date is null
   or stale_counts.attempts is null
   or cast(stale_counts.stale_attempts as double)
        / nullif(cast(stale_counts.attempts as double), 0)
        > {{ var('max_stale_share') }}
