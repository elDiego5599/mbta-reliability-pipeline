---
title: Route Detail
---

```sql route_options
SELECT
    route_id,
    CASE
        WHEN route_label != route_id THEN route_label || ' (' || route_id || ')'
        ELSE route_label
    END AS display_label,
    COALESCE(route_sort_order, 999999) AS sort_ord
FROM mbta.route_summary
ORDER BY sort_ord ASC, route_id ASC
```

```sql direction_options
SELECT '0' AS value, 'Direction 0' AS label, 0 AS ord
UNION ALL
SELECT '1' AS value, 'Direction 1' AS label, 1 AS ord
ORDER BY ord
```

```sql day_type_options
SELECT 'Mon-Fri' AS value, 'Mon-Fri' AS label, 1 AS ord
UNION ALL
SELECT 'Sat-Sun' AS value, 'Sat-Sun' AS label, 2 AS ord
ORDER BY ord
```

```sql selected_route
SELECT
    route_id,
    route_label,
    route_long_name,
    CASE mode
        WHEN 'subway' THEN 'Subway'
        WHEN 'light_rail' THEN 'Light Rail'
        WHEN 'bus' THEN 'Bus'
        ELSE mode
    END AS mode_label,
    route_color_hex,
    reported_hours,
    valid_headways,
    headway_p50_s,
    headway_p90_s,
    scheduled_headway_p50_s,
    headway_ratio,
    bunching_rate,
    gapping_rate,
    valid_adherence,
    on_time_share,
    avg_vp_coverage
FROM mbta.route_summary
WHERE route_id = '${inputs.route.value}'
```

```sql hourly_headways
SELECT
    CAST(local_hour AS INTEGER) AS local_hour,
    headway_p50_s AS "Observed p50 (s)",
    headway_p90_s AS "Observed p90 (s)",
    scheduled_headway_p50_s AS "Scheduled p50 (s)"
FROM mbta.route_hour_profile
WHERE route_id = '${inputs.route.value}'
  AND CAST(direction_id AS INTEGER) = TRY_CAST('${inputs.direction.value}' AS INTEGER)
  AND day_type = '${inputs.day_type.value}'
  AND reported_hours > 0
ORDER BY local_hour ASC
```

```sql hourly_bunching
SELECT
    CAST(local_hour AS INTEGER) AS local_hour,
    bunching_rate AS "Bunching Rate",
    gapping_rate AS "Gapping Rate"
FROM mbta.route_hour_profile
WHERE route_id = '${inputs.route.value}'
  AND CAST(direction_id AS INTEGER) = TRY_CAST('${inputs.direction.value}' AS INTEGER)
  AND day_type = '${inputs.day_type.value}'
  AND reported_hours > 0
ORDER BY local_hour ASC
```

```sql hourly_adherence
SELECT
    CAST(local_hour AS INTEGER) AS local_hour,
    on_time_share AS "On-Time Share",
    valid_adherence AS "Valid Adherence Obs"
FROM mbta.route_hour_profile
WHERE route_id = '${inputs.route.value}'
  AND CAST(direction_id AS INTEGER) = TRY_CAST('${inputs.direction.value}' AS INTEGER)
  AND day_type = '${inputs.day_type.value}'
  AND valid_adherence > 0
ORDER BY local_hour ASC
```

```sql route_daily
SELECT
    service_date,
    reported_hours,
    on_time_share AS "On-Time Share",
    headway_p50_s AS "Observed p50 (s)",
    scheduled_headway_p50_s AS "Scheduled p50 (s)",
    bunching_rate AS "Bunching Rate",
    gapping_rate AS "Gapping Rate"
FROM mbta.route_daily_trend
WHERE route_id = '${inputs.route.value}'
ORDER BY service_date ASC
```

<div class="ops-filter-bar">
    <Dropdown
        name="route"
        data={route_options}
        value="route_id"
        label="display_label"
        order="sort_ord"
        title="Route"
        defaultValue="Red"
    />
    <Dropdown
        name="direction"
        data={direction_options}
        value="value"
        label="label"
        order="ord"
        title="Direction"
        defaultValue="0"
    />
    <Dropdown
        name="day_type"
        data={day_type_options}
        value="value"
        label="label"
        order="ord"
        title="Day Type"
        defaultValue="Mon-Fri"
    />
</div>

<div class="ops-kpi-strip">
    <BigValue data={selected_route} value="mode_label" title="Mode" />
    <BigValue data={selected_route} value="reported_hours" title="Freq. Hours" fmt="num0" />
    <BigValue data={selected_route} value="headway_p50_s" title="p50 (s)" fmt="num0" />
    <BigValue data={selected_route} value="headway_p90_s" title="p90 (s)" fmt="num0" />
    <BigValue data={selected_route} value="scheduled_headway_p50_s" title="Sched p50 (s)" fmt="num0" />
    <BigValue data={selected_route} value="bunching_rate" title="Bunching" fmt="pct1" />
    <BigValue data={selected_route} value="gapping_rate" title="Gapping" fmt="pct1" />
    <BigValue data={selected_route} value="on_time_share" title="On-Time" fmt="pct1" />
</div>

{#if selected_route?.length > 0 && Number(selected_route[0].reported_hours) === 0}
<Alert status="warning">
    <strong>Non-frequent route:</strong> 0 frequent-service hours (&lt;= 15 min scheduled, &gt;= 90% coverage). On-time share is the primary metric.
</Alert>
{/if}

## Hourly Profile

<div class="ops-grid-2">
    <div class="ops-card">
        <LineChart
            data={hourly_headways}
            x="local_hour"
            y={['Observed p50 (s)', 'Observed p90 (s)', 'Scheduled p50 (s)']}
            xAxisTitle="Local Hour"
            yAxisTitle="Seconds"
            yFmt="num0"
            yMin={0}
            markers={true}
            markerSize={4}
            title="Headway vs Schedule"
            subtitle="Nearest-rank p50 and p90 (s)"
            colorPalette={['#003DA5', '#DA291C', '#475569']}
            emptySet="pass"
            emptyMessage="No frequent-route headway hours for this selection."
        />
    </div>
    <div class="ops-card">
        <BarChart
            data={hourly_bunching}
            x="local_hour"
            y={['Bunching Rate', 'Gapping Rate']}
            type="grouped"
            xAxisTitle="Local Hour"
            yFmt="pct1"
            yMin={0}
            title="Bunching & Gapping"
            subtitle="< 25% and > 150% of schedule"
            colorPalette={['#DA291C', '#ED8B00']}
            emptySet="pass"
            emptyMessage="No frequent-route headway hours for this selection."
        />
    </div>
</div>

<div class="ops-card">
    <LineChart
        data={hourly_adherence}
        x="local_hour"
        y="On-Time Share"
        xAxisTitle="Local Hour"
        yFmt="pct1"
        yMin={0}
        yMax={1}
        markers={true}
        markerSize={4}
        lineColor="#00843D"
        title="Schedule Adherence"
        subtitle="-1 to +5 min of schedule"
        emptySet="pass"
        emptyMessage="No schedule adherence observations for this selection."
    />
</div>

## Daily Trend

<div class="ops-grid-2">
    <div class="ops-card">
        <LineChart
            data={route_daily}
            x="service_date"
            y="On-Time Share"
            yFmt="pct1"
            yMin={0}
            yMax={1}
            markers={true}
            markerSize={4}
            lineColor="#00843D"
            title="Daily On-Time Share"
            subtitle="All directions (-1 to +5 min)"
            emptySet="pass"
            emptyMessage="No daily observations for this route."
        />
    </div>
    <div class="ops-card">
        <LineChart
            data={route_daily}
            x="service_date"
            y={['Bunching Rate', 'Gapping Rate']}
            yFmt="pct1"
            yMin={0}
            markers={true}
            markerSize={4}
            title="Daily Bunching & Gapping"
            subtitle="All directions (frequent hours)"
            colorPalette={['#DA291C', '#ED8B00']}
            emptySet="pass"
            emptyMessage="No daily frequent-route observations for this route."
        />
    </div>
</div>
