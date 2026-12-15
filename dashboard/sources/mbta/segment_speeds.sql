WITH stops AS (
    SELECT
        station_id,
        COALESCE(
            MAX(stop_name) FILTER (WHERE stop_id = station_id),
            MAX(stop_name)
        ) AS stop_name,
        COALESCE(
            MAX(stop_lat) FILTER (WHERE stop_id = station_id AND stop_lat IS NOT NULL AND stop_lon IS NOT NULL),
            AVG(stop_lat) FILTER (WHERE stop_lat IS NOT NULL AND stop_lon IS NOT NULL)
        ) AS stop_lat,
        COALESCE(
            MAX(stop_lon) FILTER (WHERE stop_id = station_id AND stop_lat IS NOT NULL AND stop_lon IS NOT NULL),
            AVG(stop_lon) FILTER (WHERE stop_lat IS NOT NULL AND stop_lon IS NOT NULL)
        ) AS stop_lon
    FROM read_parquet('.marts/dim_stops/dim_stops.parquet')
    WHERE station_id IS NOT NULL
    GROUP BY station_id
),
segments AS (
    SELECT
        s.route_id,
        COALESCE(NULLIF(r.route_short_name, ''), s.route_id) AS route_label,
        r.mode,
        CASE
            WHEN r.route_color IS NOT NULL AND length(r.route_color) > 0 THEN '#' || r.route_color
            ELSE '#475569'
        END AS route_color_hex,
        s.direction_id,
        s.from_station_id,
        s.to_station_id,
        fs.stop_name AS from_stop_name,
        ts.stop_name AS to_stop_name,
        (fs.stop_lat + ts.stop_lat) / 2.0 AS midpoint_lat,
        (fs.stop_lon + ts.stop_lon) / 2.0 AS midpoint_lon,
        quantile_disc(s.distance_m, 0.5) AS distance_m,
        COUNT(*) AS obs_n,
        quantile_disc(s.speed_kmh, 0.5) AS p50_speed_kmh,
        quantile_disc(s.speed_kmh, 0.1) AS p10_speed_kmh
    FROM read_parquet('.marts/fct_segment_speeds/fct_segment_speeds.parquet') AS s
    INNER JOIN read_parquet('.marts/dim_routes/dim_routes.parquet') AS r
        ON s.route_id = r.route_id
    INNER JOIN stops AS fs
        ON s.from_station_id = fs.station_id
    INNER JOIN stops AS ts
        ON s.to_station_id = ts.station_id
    WHERE s.segment_status = 'valid'
      AND s.speed_kmh IS NOT NULL
      AND fs.stop_lat IS NOT NULL
      AND fs.stop_lon IS NOT NULL
      AND ts.stop_lat IS NOT NULL
      AND ts.stop_lon IS NOT NULL
    GROUP BY
        s.route_id,
        route_label,
        r.mode,
        route_color_hex,
        s.direction_id,
        s.from_station_id,
        s.to_station_id,
        fs.stop_name,
        ts.stop_name,
        midpoint_lat,
        midpoint_lon
    HAVING COUNT(*) >= 20
)
SELECT
    route_id,
    route_label,
    mode,
    route_color_hex,
    direction_id,
    from_station_id,
    to_station_id,
    from_stop_name,
    to_stop_name,
    midpoint_lat,
    midpoint_lon,
    distance_m,
    obs_n,
    p50_speed_kmh,
    p10_speed_kmh
FROM segments
ORDER BY
    p50_speed_kmh ASC,
    route_id ASC,
    direction_id ASC,
    from_station_id ASC,
    to_station_id ASC
