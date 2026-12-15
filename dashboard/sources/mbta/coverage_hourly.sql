SELECT
    service_date,
    hour_start_ts,
    local_hour,
    MAX(vp_coverage) AS vp_coverage,
    COUNT(*) FILTER (WHERE headway_status = 'reported') AS reported_route_hours,
    COUNT(*) FILTER (WHERE headway_status = 'low_coverage') AS low_coverage_route_hours,
    COALESCE(SUM(excluded_uncertainty_count), 0) AS excluded_uncertainty_count,
    COALESCE(SUM(excluded_clamped_count), 0) AS excluded_clamped_count
FROM read_parquet('.marts/agg_route_hour_reliability/agg_route_hour_reliability.parquet')
GROUP BY
    service_date,
    hour_start_ts,
    local_hour
ORDER BY
    service_date ASC,
    hour_start_ts ASC
