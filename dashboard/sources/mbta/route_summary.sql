WITH route_agg AS (
    SELECT
        a.route_id,
        COALESCE(NULLIF(r.route_short_name, ''), r.route_id) AS route_label,
        r.route_long_name,
        r.mode,
        CASE
            WHEN r.route_color IS NOT NULL AND length(r.route_color) > 0 THEN '#' || r.route_color
            ELSE '#475569'
        END AS route_color_hex,
        r.route_sort_order,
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
        a.route_id,
        route_label,
        r.route_long_name,
        r.mode,
        route_color_hex,
        r.route_sort_order
),
route_hourly_cov AS (
    SELECT
        route_id,
        service_date,
        hour_start_ts,
        MAX(vp_coverage) AS vp_coverage
    FROM read_parquet('.marts/agg_route_hour_reliability/agg_route_hour_reliability.parquet')
    GROUP BY route_id, service_date, hour_start_ts
),
route_cov AS (
    SELECT
        route_id,
        AVG(vp_coverage) AS avg_vp_coverage
    FROM route_hourly_cov
    GROUP BY route_id
),
headway_quantiles AS (
    SELECT
        f.route_id,
        quantile_disc(f.headway_s, 0.5) AS headway_p50_s,
        quantile_disc(f.headway_s, 0.9) AS headway_p90_s
    FROM read_parquet('.marts/fct_headways/fct_headways.parquet') AS f
    INNER JOIN read_parquet('.marts/agg_route_hour_reliability/agg_route_hour_reliability.parquet') AS a
        ON f.service_date = a.service_date
        AND f.route_id = a.route_id
        AND f.direction_id = a.direction_id
        AND f.hour_start_ts = a.hour_start_ts
    WHERE f.headway_status = 'valid'
      AND a.headway_status = 'reported'
    GROUP BY f.route_id
)
SELECT
    ra.route_id,
    ra.route_label,
    ra.route_long_name,
    ra.mode,
    ra.route_color_hex,
    ra.route_sort_order,
    ra.reported_hours,
    ra.valid_headways,
    hq.headway_p50_s,
    hq.headway_p90_s,
    ra.scheduled_headway_p50_s,
    hq.headway_p50_s / NULLIF(ra.scheduled_headway_p50_s, 0) AS headway_ratio,
    ra.bunching_rate,
    ra.gapping_rate,
    ra.valid_adherence,
    ra.on_time_share,
    rc.avg_vp_coverage
FROM route_agg AS ra
LEFT JOIN route_cov AS rc
    ON ra.route_id = rc.route_id
LEFT JOIN headway_quantiles AS hq
    ON ra.route_id = hq.route_id
ORDER BY ra.route_sort_order ASC NULLS LAST, ra.route_id ASC
