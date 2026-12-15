---
title: Segment Speed
---

```sql seg_mode_options
SELECT '%' AS value, 'All Modes' AS label, 0 AS ord
UNION ALL
SELECT 'subway' AS value, 'Subway' AS label, 1 AS ord
UNION ALL
SELECT 'light_rail' AS value, 'Light Rail' AS label, 2 AS ord
UNION ALL
SELECT 'bus' AS value, 'Bus' AS label, 3 AS ord
ORDER BY ord
```

```sql seg_route_options
SELECT '%' AS value, 'All Routes' AS label, 0 AS ord
UNION ALL
SELECT
    s.route_id AS value,
    CASE
        WHEN MAX(s.route_label) != s.route_id THEN MAX(s.route_label) || ' (' || s.route_id || ')'
        ELSE MAX(s.route_label)
    END AS label,
    COALESCE(MAX(r.route_sort_order), 999999) AS ord
FROM mbta.segment_speeds AS s
LEFT JOIN mbta.route_summary AS r
    ON s.route_id = r.route_id
GROUP BY s.route_id
ORDER BY ord ASC, value ASC
```

```sql filtered_segments
SELECT
    route_id,
    route_label,
    CASE mode
        WHEN 'subway' THEN 'Subway'
        WHEN 'light_rail' THEN 'Light Rail'
        WHEN 'bus' THEN 'Bus'
        ELSE mode
    END AS mode_label,
    direction_id,
    from_station_id,
    to_station_id,
    from_stop_name,
    to_stop_name,
    route_label || ': ' || from_stop_name || ' to ' || to_stop_name AS segment_label,
    midpoint_lat,
    midpoint_lon,
    distance_m,
    obs_n,
    p50_speed_kmh,
    p10_speed_kmh
FROM mbta.segment_speeds
WHERE ('${inputs.seg_mode.value}' = '%' OR mode = '${inputs.seg_mode.value}')
  AND ('${inputs.seg_route.value}' = '%' OR route_id = '${inputs.seg_route.value}')
ORDER BY
    p50_speed_kmh ASC,
    route_id ASC,
    direction_id ASC,
    from_station_id ASC,
    to_station_id ASC
```

```sql segment_kpis
SELECT
    COUNT(*) AS segment_count,
    COALESCE(SUM(obs_n), 0) AS total_obs,
    MIN(p50_speed_kmh) AS slowest_p50_kmh,
    MAX(p50_speed_kmh) AS fastest_p50_kmh
FROM mbta.segment_speeds
WHERE ('${inputs.seg_mode.value}' = '%' OR mode = '${inputs.seg_mode.value}')
  AND ('${inputs.seg_route.value}' = '%' OR route_id = '${inputs.seg_route.value}')
```

<div class="ops-filter-bar">
    <Dropdown
        name="seg_mode"
        data={seg_mode_options}
        value="value"
        label="label"
        order="ord"
        title="Mode"
        defaultValue="%"
    />
    <Dropdown
        name="seg_route"
        data={seg_route_options}
        value="value"
        label="label"
        order="ord"
        title="Route"
        defaultValue="%"
    />
</div>

<div class="ops-kpi-strip">
    <BigValue data={segment_kpis} value="segment_count" title="Qualified Segments" fmt="num0" />
    <BigValue data={segment_kpis} value="total_obs" title="Valid Segment Observations" fmt="num0" />
    <BigValue data={segment_kpis} value="slowest_p50_kmh" title="Slowest Segment p50 (km/h)" fmt="num1" />
    <BigValue data={segment_kpis} value="fastest_p50_kmh" title="Fastest Segment p50 (km/h)" fmt="num1" />
</div>

<Alert status="base">
    <strong>Minimum sample rule:</strong> Only stop-to-stop segments with at least 20 valid segment traversals (<code>segment_status = 'valid'</code> and crossing uncertainty under 90 s at both endpoints) are shown.
</Alert>

## Segment Speed Map

Midpoint coordinates colored by median traversal speed (`p50_speed_kmh`). Hover any segment point for route, stop pair, `p50` / `p10` speeds, and observation count.

<div class="ops-card">
    <PointMap
        data={filtered_segments}
        lat="midpoint_lat"
        long="midpoint_lon"
        value="p50_speed_kmh"
        valueFmt="num1"
        legendType="scalar"
        size={5}
        startingLat={42.35}
        startingLong={-71.08}
        startingZoom={11}
        height={460}
        basemap={"https://tile.openstreetmap.org/{z}/{x}/{y}.png"}
        colorPalette={['#B91C1C', '#D97706', '#0F766E']}
        attribution="&copy; OpenStreetMap contributors"
        emptySet="pass"
        emptyMessage="No valid segments match the selected mode and route."
        tooltip={[
            { id: 'segment_label', showColumnName: false, valueClass: 'font-semibold text-xs pb-1' },
            { id: 'mode_label', title: 'Mode' },
            { id: 'direction_id', title: 'Direction', fmt: 'num0' },
            { id: 'p50_speed_kmh', title: 'p50 Speed (km/h)', fmt: 'num1' },
            { id: 'p10_speed_kmh', title: 'p10 Speed (km/h)', fmt: 'num1' },
            { id: 'obs_n', title: 'Observations', fmt: 'num0' }
        ]}
    />
</div>

## Slowest Segments Ranking

Sorted deterministically by `p50_speed_kmh ASC, route_id ASC, direction_id ASC, from_station_id ASC, to_station_id ASC`.

<div class="ops-card">
    <DataTable
        data={filtered_segments}
        rows={20}
        search={true}
        sortable={true}
        rowShading={true}
        emptySet="pass"
        emptyMessage="No valid segments match the selected mode and route."
    >
        <Column id="route_label" title="Route" />
        <Column id="mode_label" title="Mode" />
        <Column id="direction_id" title="Dir" fmt="num0" />
        <Column id="from_stop_name" title="From Stop" />
        <Column id="to_stop_name" title="To Stop" />
        <Column id="distance_m" title="Dist (m)" fmt="num0" />
        <Column id="p50_speed_kmh" title="p50 (km/h)" fmt="num1" />
        <Column id="p10_speed_kmh" title="p10 (km/h)" fmt="num1" />
        <Column id="obs_n" title="Obs" fmt="num0" />
    </DataTable>
</div>
