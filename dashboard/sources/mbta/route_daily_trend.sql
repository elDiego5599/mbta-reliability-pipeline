WITH daily_agg AS (
    SELECT
        a.service_date,
        a.route_id,
        COALESCE(NULLIF(r.route_short_name, ''), a.route_id) AS route_label,
        r.mode,
        COUNT(*) FILTER (WHERE a.headway_status = 'reported') AS reported_hours,
        COALESCE(SUM(a.valid_headway_count) FILTER (WHERE a.headway_status = 'reported'), 0) AS valid_headways,
        SUM(a.scheduled_headway_p50_s * a.valid_headway_count) FILTER (
            WHERE a.headway_status = 'reported' AND a.scheduled_headway_p50_s > 0
        ) / NULLIF(
            SUM(a.valid_headway_count) FILTER (
                WHERE a.headway_status = 'reported' AND a.scheduled_headway_p50_s > 0
            ),
            0
        ) AS scheduled_headway_p50_s,
        SUM(a.bunching_rate * a.valid_headway_count) FILTER (WHERE a.headway_status = 'reported')
            / NULLIF(SUM(a.valid_headway_count) FILTER (WHERE a.headway_status = 'reported'), 0) AS bunching_rate,
        SUM(a.gapping_rate * a.valid_headway_count) FILTER (WHERE a.headway_status = 'reported')
            / NULLIF(SUM(a.valid_headway_count) FILTER (WHERE a.headway_status = 'reported'), 0) AS gapping_rate,
        COALESCE(SUM(a.valid_adherence_count), 0) AS valid_adherence,
        SUM(a.on_time_share * a.valid_adherence_count) FILTER (WHERE a.valid_adherence_count > 0)
            / NULLIF(SUM(a.valid_adherence_count) FILTER (WHERE a.valid_adherence_count > 0), 0) AS on_time_share
    FROM read_parquet('.marts/agg_route_hour_reliability/agg_route_hour_reliability.parquet') AS a
    INNER JOIN read_parquet('.marts/dim_routes/dim_routes.parquet') AS r
        ON a.route_id = r.route_id
    GROUP BY
        a.service_date,
        a.route_id,
        route_label,
        r.mode
),
headway_quantiles AS (
    SELECT
        f.service_date,
        f.route_id,
        quantile_disc(f.headway_s, 0.5) AS headway_p50_s
    FROM read_parquet('.marts/fct_headways/fct_headways.parquet') AS f
    INNER JOIN read_parquet('.marts/agg_route_hour_reliability/agg_route_hour_reliability.parquet') AS a
        ON f.service_date = a.service_date
        AND f.route_id = a.route_id
        AND f.direction_id = a.direction_id
        AND f.hour_start_ts = a.hour_start_ts
    WHERE f.headway_status = 'valid'
      AND a.headway_status = 'reported'
    GROUP BY
        f.service_date,
        f.route_id
)
SELECT
    da.service_date,
    da.route_id,
    da.route_label,
    da.mode,
    da.reported_hours,
    da.valid_headways,
    hq.headway_p50_s,
    da.scheduled_headway_p50_s,
    hq.headway_p50_s / NULLIF(da.scheduled_headway_p50_s, 0) AS headway_ratio,
    da.bunching_rate,
    da.gapping_rate,
    da.valid_adherence,
    da.on_time_share
FROM daily_agg AS da
LEFT JOIN headway_quantiles AS hq
    ON da.service_date = hq.service_date
    AND da.route_id = hq.route_id
ORDER BY da.service_date ASC, da.route_id ASC
