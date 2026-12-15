WITH profile_agg AS (
    SELECT
        a.route_id,
        COALESCE(NULLIF(r.route_short_name, ''), a.route_id) AS route_label,
        r.mode,
        a.direction_id,
        CASE
            WHEN extract('isodow' FROM a.service_date) >= 6 THEN 'Sat-Sun'
            ELSE 'Mon-Fri'
        END AS day_type,
        a.local_hour,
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
        r.mode,
        a.direction_id,
        day_type,
        a.local_hour
),
headway_quantiles AS (
    SELECT
        f.route_id,
        f.direction_id,
        CASE
            WHEN extract('isodow' FROM a.service_date) >= 6 THEN 'Sat-Sun'
            ELSE 'Mon-Fri'
        END AS day_type,
        a.local_hour,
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
    GROUP BY
        f.route_id,
        f.direction_id,
        day_type,
        a.local_hour
)
SELECT
    pa.route_id,
    pa.route_label,
    pa.mode,
    pa.direction_id,
    pa.day_type,
    pa.local_hour,
    pa.reported_hours,
    pa.valid_headways,
    hq.headway_p50_s,
    hq.headway_p90_s,
    pa.scheduled_headway_p50_s,
    pa.bunching_rate,
    pa.gapping_rate,
    pa.valid_adherence,
    pa.on_time_share
FROM profile_agg AS pa
LEFT JOIN headway_quantiles AS hq
    ON pa.route_id = hq.route_id
    AND pa.direction_id = hq.direction_id
    AND pa.day_type = hq.day_type
    AND pa.local_hour = hq.local_hour
ORDER BY
    pa.route_id ASC,
    pa.direction_id ASC,
    pa.day_type ASC,
    pa.local_hour ASC
