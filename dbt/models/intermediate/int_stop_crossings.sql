-- One vehicle crossing a timepoint stop on a service date: grain and key
-- (service_date, trip_id, stop_sequence).

with reports as (
    select
        strptime(vp.trip__start_date, '%Y%m%d')::date as service_date,
        vp.trip__trip_id as trip_id,
        vp.vehicle__id,
        vp.current_stop_sequence,
        vp.current_status,
        vp.position__latitude,
        vp.position__longitude,
        vp.timestamp,
        vp.header_ts,
        vp.observation_ts,
        vp.observation_time_clamped,
        -- The sequence and status keys guard against a duplicate staging key.
        row_number() over (
            partition by
                vp.vehicle__id,
                vp.trip__trip_id,
                vp.trip__start_date
            order by
                vp.timestamp,
                vp.header_ts,
                vp.current_stop_sequence,
                vp.current_status
        ) as rn
    from {{ ref('stg_vehicle_positions') }} as vp
    where vp.trip__trip_id is not null
      and vp.trip__start_date is not null
      and vp.vehicle__id is not null
      and vp.current_stop_sequence is not null
      and vp.position__latitude is not null
      and vp.position__longitude is not null
      and vp.observation_ts is not null
      and (to_timestamp(vp.observation_ts) at time zone 'America/New_York')::date
          >= strptime(vp.trip__start_date, '%Y%m%d')::date
),

distinct_headers as (
    select distinct header_ts
    from {{ ref('stg_vehicle_positions') }}
    where header_ts is not null
),

header_lateness as (
    select
        header_ts,
        header_ts - coalesce(
            lag(header_ts) over (order by header_ts),
            header_ts
        ) as lateness_s
    from distinct_headers
),

reports_with_lateness as materialized (
    select
        reports.service_date,
        reports.trip_id,
        reports.vehicle__id,
        reports.current_stop_sequence,
        reports.current_status,
        reports.position__latitude,
        reports.position__longitude,
        reports.observation_ts,
        reports.observation_time_clamped,
        reports.rn,
        lag(reports.rn) over (
            partition by
                reports.service_date,
                reports.trip_id,
                reports.vehicle__id
            order by reports.rn
        ) as prev_rn,
        -- Lateness applies when the row's own header_ts gave its time. A
        -- clamped row that inherits an earlier header time gets 0 here; it is
        -- flagged through uses_clamped_report instead.
        case
            when reports.observation_ts = reports.header_ts
              and reports.header_ts <> reports.timestamp
                then header_lateness.lateness_s
            else 0
        end as lateness_s
    from reports
    left join header_lateness
        on header_lateness.header_ts = reports.header_ts
),

vehicles as (
    select distinct
        service_date,
        trip_id,
        vehicle__id
    from reports_with_lateness
),

seq_min_rn as (
    select
        service_date,
        trip_id,
        vehicle__id,
        current_stop_sequence as seq,
        min(rn) as min_rn
    from reports_with_lateness
    group by
        service_date,
        trip_id,
        vehicle__id,
        current_stop_sequence
),

checkpoint_paths as materialized (
    select
        service_date,
        trip_id,
        stop_sequence,
        stop_id,
        station_id,
        checkpoint_id,
        feed_version,
        route_id,
        direction_id,
        route_pattern_id,
        trip_source,
        is_last_stop
    from {{ ref('int_trip_paths') }}
    where checkpoint_id is not null
),

-- Compute after_rn (earliest report strictly after stop_sequence) in a single
-- suffix-minimum pass instead of a correlated lateral scan per stop.
after_stream as (
    select
        paths.service_date,
        paths.trip_id,
        vehicles.vehicle__id,
        paths.stop_sequence as seq,
        1 as is_stop,
        null::bigint as min_rn
    from checkpoint_paths as paths
    inner join vehicles
        on vehicles.service_date = paths.service_date
        and vehicles.trip_id = paths.trip_id
    where paths.is_last_stop = false
    union all
    select
        service_date,
        trip_id,
        vehicle__id,
        seq,
        0 as is_stop,
        min_rn
    from seq_min_rn
),

after_brackets as (
    select
        service_date,
        trip_id,
        seq as stop_sequence,
        vehicle__id,
        after_rn
    from (
        select
            service_date,
            trip_id,
            vehicle__id,
            seq,
            is_stop,
            min(min_rn) over (
                partition by service_date, trip_id, vehicle__id
                order by seq desc, is_stop desc
                rows between unbounded preceding and 1 preceding
            ) as after_rn
        from after_stream
    )
    where is_stop = 1
      and after_rn is not null
),

brackets_agg as (
    select
        b.service_date,
        b.trip_id,
        b.stop_sequence,
        b.vehicle__id,
        b.after_rn,
        max(r.rn) as before_rn,
        max(case when r.current_stop_sequence < b.stop_sequence then r.rn end) as lower_rn,
        max(case
            when r.current_stop_sequence = b.stop_sequence
             and r.current_status = 'STOPPED_AT'
            then r.rn
        end) as candidate_stopped_rn
    from after_brackets as b
    inner join reports_with_lateness as r
        on r.service_date = b.service_date
        and r.trip_id = b.trip_id
        and r.vehicle__id = b.vehicle__id
        and r.rn < b.after_rn
        and r.current_stop_sequence <= b.stop_sequence
    group by
        b.service_date,
        b.trip_id,
        b.stop_sequence,
        b.vehicle__id,
        b.after_rn
),

brackets as (
    select
        service_date,
        trip_id,
        stop_sequence,
        vehicle__id,
        after_rn,
        before_rn,
        case
            when candidate_stopped_rn > coalesce(lower_rn, 0)
                then candidate_stopped_rn
        end as stopped_rn,
        false as terminal_arrival
    from brackets_agg
),

terminal_brackets as (
    select
        paths.service_date,
        paths.trip_id,
        paths.stop_sequence,
        r.vehicle__id,
        null::bigint as after_rn,
        -- Coalesce sentinel -1 so arg_min does not skip null prev_rn when
        -- the earliest STOPPED_AT report has rn = 1.
        nullif(arg_min(coalesce(r.prev_rn, -1), r.rn), -1) as before_rn,
        min(r.rn) as stopped_rn,
        true as terminal_arrival
    from checkpoint_paths as paths
    inner join reports_with_lateness as r
        on r.service_date = paths.service_date
        and r.trip_id = paths.trip_id
        and r.current_stop_sequence = paths.stop_sequence
        and r.current_status = 'STOPPED_AT'
    where paths.is_last_stop = true
    group by
        paths.service_date,
        paths.trip_id,
        paths.stop_sequence,
        r.vehicle__id
    having nullif(arg_min(coalesce(r.prev_rn, -1), r.rn), -1) is not null
),

crossing_reports_normal as (
    select
        brackets.*,
        base_before.position__latitude as before_lat,
        base_before.position__longitude as before_lon,
        base_before.current_stop_sequence as before_seq,
        base_before.observation_ts as before_observation_ts,
        base_before.lateness_s as before_lateness_s,
        base_before.observation_time_clamped as before_clamped,
        after_report.position__latitude as after_lat,
        after_report.position__longitude as after_lon,
        after_report.current_stop_sequence as after_seq,
        after_report.observation_ts as after_observation_ts,
        after_report.lateness_s as after_lateness_s,
        after_report.observation_time_clamped as after_clamped,
        stopped_report.observation_ts as stopped_observation_ts,
        stopped_report.lateness_s as stopped_lateness_s,
        stopped_report.observation_time_clamped as stopped_clamped
    from brackets
    inner join reports_with_lateness as base_before
        on base_before.service_date = brackets.service_date
        and base_before.trip_id = brackets.trip_id
        and base_before.vehicle__id = brackets.vehicle__id
        and base_before.rn = brackets.before_rn
    inner join reports_with_lateness as after_report
        on after_report.service_date = brackets.service_date
        and after_report.trip_id = brackets.trip_id
        and after_report.vehicle__id = brackets.vehicle__id
        and after_report.rn = brackets.after_rn
    left join reports_with_lateness as stopped_report
        on stopped_report.service_date = brackets.service_date
        and stopped_report.trip_id = brackets.trip_id
        and stopped_report.vehicle__id = brackets.vehicle__id
        and stopped_report.rn = brackets.stopped_rn
),

terminal_crossing_reports as (
    select
        terminal_brackets.*,
        base_before.position__latitude as before_lat,
        base_before.position__longitude as before_lon,
        base_before.current_stop_sequence as before_seq,
        base_before.observation_ts as before_observation_ts,
        base_before.lateness_s as before_lateness_s,
        base_before.observation_time_clamped as before_clamped,
        stopped_report.position__latitude as after_lat,
        stopped_report.position__longitude as after_lon,
        stopped_report.current_stop_sequence as after_seq,
        stopped_report.observation_ts as after_observation_ts,
        stopped_report.lateness_s as after_lateness_s,
        stopped_report.observation_time_clamped as after_clamped,
        stopped_report.observation_ts as stopped_observation_ts,
        stopped_report.lateness_s as stopped_lateness_s,
        stopped_report.observation_time_clamped as stopped_clamped
    from terminal_brackets
    inner join reports_with_lateness as base_before
        on base_before.service_date = terminal_brackets.service_date
        and base_before.trip_id = terminal_brackets.trip_id
        and base_before.vehicle__id = terminal_brackets.vehicle__id
        and base_before.rn = terminal_brackets.before_rn
    inner join reports_with_lateness as stopped_report
        on stopped_report.service_date = terminal_brackets.service_date
        and stopped_report.trip_id = terminal_brackets.trip_id
        and stopped_report.vehicle__id = terminal_brackets.vehicle__id
        and stopped_report.rn = terminal_brackets.stopped_rn
),

crossing_reports as (
    select * from crossing_reports_normal
    union all
    select * from terminal_crossing_reports
),

path_edges as (
    select
        path.service_date,
        path.trip_id,
        path.stop_sequence,
        path.stop_lat,
        path.stop_lon,
        last_value(path.stop_lat ignore nulls) over (
            partition by path.service_date, path.trip_id
            order by path.stop_sequence
            rows between unbounded preceding and 1 preceding
        ) as previous_lat,
        last_value(path.stop_lon ignore nulls) over (
            partition by path.service_date, path.trip_id
            order by path.stop_sequence
            rows between unbounded preceding and 1 preceding
        ) as previous_lon
    from {{ ref('int_trip_paths') }} as path
),

path_cumulative as materialized (
    select
        path_edges.*,
        sum(
            case
                when previous_lat is null
                  or previous_lon is null
                  or stop_lat is null
                  or stop_lon is null
                then 0.0
                else {{ haversine_m(
                    'previous_lat',
                    'previous_lon',
                    'stop_lat',
                    'stop_lon'
                ) }}
            end
        ) over (
            partition by service_date, trip_id
            order by stop_sequence
            rows between unbounded preceding and current row
        ) as cum_m
    from path_edges
),

interpolated_intervals as (
    select distinct
        service_date,
        trip_id,
        before_seq,
        after_seq
    from crossing_reports
    where not terminal_arrival
      and stopped_rn is null
),

interval_bounds as (
    select
        i.service_date,
        i.trip_id,
        i.before_seq,
        i.after_seq,
        min(path.stop_sequence) as first_seq,
        max(path.stop_sequence) as last_seq
    from interpolated_intervals as i
    inner join {{ ref('int_trip_paths') }} as path
        on path.service_date = i.service_date
        and path.trip_id = i.trip_id
        and path.stop_sequence >= i.before_seq
        and path.stop_sequence < i.after_seq
        and path.stop_lat is not null
        and path.stop_lon is not null
    group by
        i.service_date,
        i.trip_id,
        i.before_seq,
        i.after_seq
),

bounded_values as (
    select
        crossing_reports.*,
        first_cum.stop_lat as first_lat,
        first_cum.stop_lon as first_lon,
        last_cum.stop_lat as last_lat,
        last_cum.stop_lon as last_lon,
        first_cum.cum_m as first_cum_m,
        last_cum.cum_m as last_cum_m,
        stop_cum.cum_m as stop_cum_m
    from crossing_reports
    left join interval_bounds
        on not crossing_reports.terminal_arrival
        and crossing_reports.stopped_rn is null
        and interval_bounds.service_date = crossing_reports.service_date
        and interval_bounds.trip_id = crossing_reports.trip_id
        and interval_bounds.before_seq = crossing_reports.before_seq
        and interval_bounds.after_seq = crossing_reports.after_seq
    left join path_cumulative as first_cum
        on first_cum.service_date = interval_bounds.service_date
        and first_cum.trip_id = interval_bounds.trip_id
        and first_cum.stop_sequence = interval_bounds.first_seq
    left join path_cumulative as last_cum
        on last_cum.service_date = interval_bounds.service_date
        and last_cum.trip_id = interval_bounds.trip_id
        and last_cum.stop_sequence = interval_bounds.last_seq
    left join path_cumulative as stop_cum
        on not crossing_reports.terminal_arrival
        and crossing_reports.stopped_rn is null
        and stop_cum.service_date = crossing_reports.service_date
        and stop_cum.trip_id = crossing_reports.trip_id
        and stop_cum.stop_sequence = crossing_reports.stop_sequence
),

candidates as (
    select
        bounded_values.service_date,
        bounded_values.trip_id,
        bounded_values.stop_sequence,
        bounded_values.vehicle__id,
        case
            when bounded_values.terminal_arrival then 'terminal_arrival'
            when bounded_values.stopped_rn is not null then 'stopped'
            else 'interpolated'
        end as crossing_method,
        case
            when bounded_values.terminal_arrival
                then bounded_values.stopped_observation_ts
            when bounded_values.stopped_rn is not null
                then bounded_values.stopped_observation_ts
            else round(
                bounded_values.before_observation_ts
                    + coalesce(
                        (
                            {{ haversine_m(
                                'bounded_values.before_lat',
                                'bounded_values.before_lon',
                                'bounded_values.first_lat',
                                'bounded_values.first_lon'
                            ) }}
                            + bounded_values.stop_cum_m
                            - bounded_values.first_cum_m
                        )
                        / nullif(
                            {{ haversine_m(
                                'bounded_values.before_lat',
                                'bounded_values.before_lon',
                                'bounded_values.first_lat',
                                'bounded_values.first_lon'
                            ) }}
                            + bounded_values.last_cum_m
                            - bounded_values.first_cum_m
                            + {{ haversine_m(
                                'bounded_values.last_lat',
                                'bounded_values.last_lon',
                                'bounded_values.after_lat',
                                'bounded_values.after_lon'
                            ) }},
                            0
                        ),
                        0.5
                    )
                    * (bounded_values.after_observation_ts
                        - bounded_values.before_observation_ts),
                3
            )
        end as crossing_ts,
        case
            when bounded_values.terminal_arrival
                then bounded_values.before_observation_ts
            else coalesce(
                bounded_values.stopped_observation_ts,
                bounded_values.before_observation_ts
            )
        end as before_observation_ts,
        case
            when bounded_values.terminal_arrival
                then bounded_values.stopped_observation_ts
            else bounded_values.after_observation_ts
        end as after_observation_ts,
        case
            when bounded_values.terminal_arrival
                then (bounded_values.stopped_observation_ts
                    - bounded_values.before_observation_ts)
                    + greatest(
                        bounded_values.before_lateness_s,
                        bounded_values.stopped_lateness_s
                    )
            else (bounded_values.after_observation_ts
                - coalesce(
                    bounded_values.stopped_observation_ts,
                    bounded_values.before_observation_ts
                ))
                + greatest(
                    coalesce(
                        bounded_values.stopped_lateness_s,
                        bounded_values.before_lateness_s
                    ),
                    bounded_values.after_lateness_s
                )
        end as crossing_uncertainty_s,
        -- Only the two reports that bound the interval count: for a stopped
        -- crossing the STOPPED_AT report replaces before.
        case
            when bounded_values.terminal_arrival
                then bounded_values.before_clamped or bounded_values.after_clamped
            else coalesce(bounded_values.stopped_clamped, bounded_values.before_clamped)
                or bounded_values.after_clamped
        end as uses_clamped_report
    from bounded_values
),

ranked as (
    select
        candidates.*,
        count(*) over (
            partition by
                candidates.service_date,
                candidates.trip_id,
                candidates.stop_sequence
        ) as vehicle_count,
        row_number() over (
            partition by
                candidates.service_date,
                candidates.trip_id,
                candidates.stop_sequence
            order by
                candidates.crossing_ts,
                candidates.vehicle__id
        ) as crossing_rank
    from candidates
)

select
    paths.service_date,
    paths.trip_id,
    ranked.stop_sequence,
    paths.stop_id,
    paths.station_id,
    paths.checkpoint_id,
    paths.feed_version,
    paths.route_id,
    paths.direction_id,
    paths.route_pattern_id,
    paths.trip_source,
    ranked.vehicle__id,
    ranked.vehicle_count,
    count(distinct ranked.vehicle__id) over (
        partition by ranked.service_date, ranked.trip_id
    ) as selected_vehicle_count,
    selected_vehicle_count > 1 as is_vehicle_ambiguous,
    ranked.crossing_ts,
    ranked.crossing_method,
    ranked.crossing_uncertainty_s,
    ranked.before_observation_ts,
    ranked.after_observation_ts,
    ranked.uses_clamped_report
from ranked
inner join checkpoint_paths as paths
    on paths.service_date = ranked.service_date
    and paths.trip_id = ranked.trip_id
    and paths.stop_sequence = ranked.stop_sequence
where ranked.crossing_rank = 1
