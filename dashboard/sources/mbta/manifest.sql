WITH agg_stats AS (
    SELECT
        MIN(service_date) AS min_service_date,
        MAX(service_date) AS max_service_date,
        COUNT(DISTINCT service_date) AS service_days,
        COUNT(DISTINCT route_id) AS active_routes,
        COUNT(*) FILTER (WHERE headway_status = 'reported') AS reported_headway_hours
    FROM read_parquet('.marts/agg_route_hour_reliability/agg_route_hour_reliability.parquet')
),
headway_stats AS (
    SELECT
        COUNT(*) FILTER (WHERE headway_status = 'valid') AS valid_headway_obs
    FROM read_parquet('.marts/fct_headways/fct_headways.parquet')
),
adherence_stats AS (
    SELECT
        COUNT(*) FILTER (WHERE adherence_status = 'valid') AS valid_adherence_obs
    FROM read_parquet('.marts/fct_schedule_adherence/fct_schedule_adherence.parquet')
),
segment_stats AS (
    SELECT
        COUNT(*) FILTER (WHERE segment_status = 'valid') AS valid_segment_obs
    FROM read_parquet('.marts/fct_segment_speeds/fct_segment_speeds.parquet')
)
SELECT
    agg_stats.min_service_date,
    agg_stats.max_service_date,
    agg_stats.service_days,
    agg_stats.active_routes,
    agg_stats.reported_headway_hours,
    headway_stats.valid_headway_obs,
    adherence_stats.valid_adherence_obs,
    segment_stats.valid_segment_obs,
    strftime(current_timestamp AT TIME ZONE 'UTC', '%Y-%m-%dT%H:%M:%SZ') AS built_at_utc
FROM agg_stats
CROSS JOIN headway_stats
CROSS JOIN adherence_stats
CROSS JOIN segment_stats
