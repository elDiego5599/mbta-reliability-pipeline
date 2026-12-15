WITH agg_base AS (
    SELECT
        a.service_date,
        r.mode,
        a.hour_start_ts,
        a.vp_coverage,
        a.headway_status,
        a.valid_headway_count,
        a.scheduled_headway_p50_s,
        a.bunching_rate,
        a.gapping_rate,
        a.valid_adherence_count,
        a.on_time_share
    FROM read_parquet('.marts/agg_route_hour_reliability/agg_route_hour_reliability.parquet') AS a
    INNER JOIN read_parquet('.marts/dim_routes/dim_routes.parquet') AS r
        ON a.route_id = r.route_id
),
daily_agg AS (
    SELECT
        service_date,
        mode,
        COUNT(*) FILTER (WHERE headway_status = 'reported') AS reported_hours,
        COALESCE(SUM(valid_headway_count) FILTER (WHERE headway_status = 'reported'), 0) AS valid_headways,
        SUM(scheduled_headway_p50_s * valid_headway_count) FILTER (
            WHERE headway_status = 'reported' AND scheduled_headway_p50_s > 0
        ) / NULLIF(
            SUM(valid_headway_count) FILTER (
                WHERE headway_status = 'reported' AND scheduled_headway_p50_s > 0
            ),
            0
        ) AS scheduled_headway_p50_s,
        SUM(bunching_rate * valid_headway_count) FILTER (WHERE headway_status = 'reported')
            / NULLIF(SUM(valid_headway_count) FILTER (WHERE headway_status = 'reported'), 0) AS bunching_rate,
        SUM(gapping_rate * valid_headway_count) FILTER (WHERE headway_status = 'reported')
            / NULLIF(SUM(valid_headway_count) FILTER (WHERE headway_status = 'reported'), 0) AS gapping_rate,
        COALESCE(SUM(valid_adherence_count), 0) AS valid_adherence,
        SUM(on_time_share * valid_adherence_count) FILTER (WHERE valid_adherence_count > 0)
            / NULLIF(SUM(valid_adherence_count) FILTER (WHERE valid_adherence_count > 0), 0) AS on_time_share
    FROM agg_base
    GROUP BY service_date, mode
),
hourly_coverage AS (
    SELECT
        service_date,
        hour_start_ts,
        MAX(vp_coverage) AS vp_coverage
    FROM read_parquet('.marts/agg_route_hour_reliability/agg_route_hour_reliability.parquet')
    GROUP BY service_date, hour_start_ts
),
daily_coverage AS (
    SELECT
        service_date,
        AVG(vp_coverage) AS avg_vp_coverage
    FROM hourly_coverage
    GROUP BY service_date
),
headway_quantiles AS (
    SELECT
        f.service_date,
        r.mode,
        quantile_disc(f.headway_s, 0.5) AS headway_p50_s
    FROM read_parquet('.marts/fct_headways/fct_headways.parquet') AS f
    INNER JOIN read_parquet('.marts/agg_route_hour_reliability/agg_route_hour_reliability.parquet') AS a
        ON f.service_date = a.service_date
        AND f.route_id = a.route_id
        AND f.direction_id = a.direction_id
        AND f.hour_start_ts = a.hour_start_ts
    INNER JOIN read_parquet('.marts/dim_routes/dim_routes.parquet') AS r
        ON f.route_id = r.route_id
    WHERE f.headway_status = 'valid'
      AND a.headway_status = 'reported'
    GROUP BY f.service_date, r.mode
)
SELECT
    d.service_date,
    d.mode,
    d.reported_hours,
    d.valid_headways,
    hq.headway_p50_s,
    d.scheduled_headway_p50_s,
    hq.headway_p50_s / NULLIF(d.scheduled_headway_p50_s, 0) AS headway_ratio,
    d.bunching_rate,
    d.gapping_rate,
    d.valid_adherence,
    d.on_time_share,
    dc.avg_vp_coverage
FROM daily_agg AS d
LEFT JOIN daily_coverage AS dc
    ON d.service_date = dc.service_date
LEFT JOIN headway_quantiles AS hq
    ON d.service_date = hq.service_date
    AND d.mode = hq.mode
ORDER BY d.service_date ASC, d.mode ASC
