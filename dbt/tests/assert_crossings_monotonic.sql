{{ config(severity = 'warn') }}

-- Crossing times should not decrease across stop sequences of a trip. Return
-- both the running maximum and the immediately previous crossing so a warning
-- distinguishes a long-range peak from a local reversal.

with classified_crossings as (
    select
        crossing.*,
        case
            when coalesce(crossing.uses_clamped_report, false)
                then 'clamped_report'
            when crossing.crossing_uncertainty_s
                > {{ var('max_crossing_uncertainty_s') }}
                then 'high_uncertainty'
            else 'valid'
        end as crossing_quality_status
    from {{ ref('int_stop_crossings') }} as crossing
),

running_context as (
    select
        crossing.*,
        -- When crossing times tie, the greatest earlier stop sequence is
        -- the deterministic row that supplies the running maximum context.
        arg_max(
            struct_pack(
                stop_sequence := crossing.stop_sequence,
                vehicle_id := crossing.vehicle__id,
                crossing_ts := crossing.crossing_ts,
                crossing_method := crossing.crossing_method,
                crossing_uncertainty_s := crossing.crossing_uncertainty_s,
                quality_status := crossing.crossing_quality_status
            ),
            struct_pack(
                crossing_ts := crossing.crossing_ts,
                stop_sequence := crossing.stop_sequence
            )
        ) over (
            partition by
                crossing.service_date,
                crossing.trip_id
            order by
                crossing.stop_sequence
            rows between unbounded preceding and 1 preceding
        ) as prior_max_crossing,
        lag(
            struct_pack(
                stop_sequence := crossing.stop_sequence,
                vehicle_id := crossing.vehicle__id,
                crossing_ts := crossing.crossing_ts,
                crossing_method := crossing.crossing_method,
                crossing_uncertainty_s := crossing.crossing_uncertainty_s,
                quality_status := crossing.crossing_quality_status
            )
        ) over (
            partition by
                crossing.service_date,
                crossing.trip_id
            order by crossing.stop_sequence
        ) as immediately_previous_crossing
    from classified_crossings as crossing
)

select
    service_date,
    trip_id,
    trip_source,
    stop_sequence,
    vehicle__id as current_vehicle_id,
    selected_vehicle_count,
    is_vehicle_ambiguous,
    crossing_method as current_crossing_method,
    crossing_uncertainty_s as current_crossing_uncertainty_s,
    crossing_quality_status as current_crossing_quality_status,
    crossing_ts as current_crossing_ts,
    prior_max_crossing.stop_sequence as prior_max_stop_sequence,
    prior_max_crossing.vehicle_id as prior_max_vehicle_id,
    prior_max_crossing.crossing_method as prior_max_crossing_method,
    prior_max_crossing.crossing_uncertainty_s as prior_max_crossing_uncertainty_s,
    prior_max_crossing.quality_status as prior_max_crossing_quality_status,
    prior_max_crossing.crossing_ts as prior_max_crossing_ts,
    immediately_previous_crossing.stop_sequence as previous_stop_sequence,
    immediately_previous_crossing.vehicle_id as previous_vehicle_id,
    immediately_previous_crossing.crossing_method as previous_crossing_method,
    immediately_previous_crossing.crossing_uncertainty_s
        as previous_crossing_uncertainty_s,
    immediately_previous_crossing.quality_status
        as previous_crossing_quality_status,
    immediately_previous_crossing.crossing_ts as previous_crossing_ts,
    vehicle__id is distinct from prior_max_crossing.vehicle_id
        as vehicle_changed_vs_prior_max,
    vehicle__id is distinct from immediately_previous_crossing.vehicle_id
        as vehicle_changed_vs_previous
from running_context
where crossing_ts < prior_max_crossing.crossing_ts
