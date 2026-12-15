---
title: Network Overview
---

```sql manifest_summary
SELECT
    strftime(min_service_date, '%Y-%m-%d') AS min_date,
    strftime(max_service_date, '%Y-%m-%d') AS max_date,
    service_days,
    active_routes,
    reported_headway_hours,
    valid_headway_obs,
    valid_adherence_obs,
    valid_segment_obs
FROM mbta.manifest
```

```sql network_kpis
SELECT
    SUM(bunching_rate * valid_headways) FILTER (
        WHERE mode IN ('subway', 'light_rail') AND valid_headways > 0
    ) / NULLIF(
        SUM(valid_headways) FILTER (
            WHERE mode IN ('subway', 'light_rail') AND valid_headways > 0
        ),
        0
    ) AS rapid_transit_bunching_rate,
    SUM(on_time_share * valid_adherence) FILTER (WHERE valid_adherence > 0)
        / NULLIF(SUM(valid_adherence) FILTER (WHERE valid_adherence > 0), 0) AS system_on_time_share
FROM mbta.network_daily
```

```sql mode_comparison
SELECT
    CASE mode
        WHEN 'subway' THEN 'Subway'
        WHEN 'light_rail' THEN 'Light Rail'
        WHEN 'bus' THEN 'Bus'
        ELSE mode
    END AS mode_label,
    SUM(reported_hours) AS reported_hours,
    SUM(valid_headways) AS valid_headways,
    SUM(bunching_rate * valid_headways) FILTER (WHERE valid_headways > 0)
        / NULLIF(SUM(valid_headways) FILTER (WHERE valid_headways > 0), 0) AS bunching_rate,
    SUM(gapping_rate * valid_headways) FILTER (WHERE valid_headways > 0)
        / NULLIF(SUM(valid_headways) FILTER (WHERE valid_headways > 0), 0) AS gapping_rate,
    SUM(valid_adherence) AS valid_adherence,
    SUM(on_time_share * valid_adherence) FILTER (WHERE valid_adherence > 0)
        / NULLIF(SUM(valid_adherence) FILTER (WHERE valid_adherence > 0), 0) AS on_time_share
FROM mbta.network_daily
GROUP BY mode
ORDER BY
    CASE mode
        WHEN 'subway' THEN 1
        WHEN 'light_rail' THEN 2
        WHEN 'bus' THEN 3
        ELSE 4
    END
```

```sql mode_chart
SELECT
    CASE mode
        WHEN 'subway' THEN 'Subway'
        WHEN 'light_rail' THEN 'Light Rail'
        WHEN 'bus' THEN 'Bus'
        ELSE mode
    END AS mode_label,
    SUM(on_time_share * valid_adherence) FILTER (WHERE valid_adherence > 0)
        / NULLIF(SUM(valid_adherence) FILTER (WHERE valid_adherence > 0), 0) AS "On-Time Share",
    SUM(bunching_rate * valid_headways) FILTER (WHERE valid_headways > 0)
        / NULLIF(SUM(valid_headways) FILTER (WHERE valid_headways > 0), 0) AS "Bunching Rate",
    SUM(gapping_rate * valid_headways) FILTER (WHERE valid_headways > 0)
        / NULLIF(SUM(valid_headways) FILTER (WHERE valid_headways > 0), 0) AS "Gapping Rate"
FROM mbta.network_daily
GROUP BY mode
ORDER BY
    CASE mode
        WHEN 'subway' THEN 1
        WHEN 'light_rail' THEN 2
        WHEN 'bus' THEN 3
        ELSE 4
    END
```

```sql daily_trend
SELECT
    service_date,
    CASE mode
        WHEN 'subway' THEN 'Subway'
        WHEN 'light_rail' THEN 'Light Rail'
        WHEN 'bus' THEN 'Bus'
        ELSE mode
    END AS mode_label,
    on_time_share,
    bunching_rate,
    headway_ratio
FROM mbta.network_daily
ORDER BY service_date ASC, mode_label ASC
```

```sql route_ranking
SELECT
    route_id,
    route_label,
    CASE mode
        WHEN 'subway' THEN 'Subway'
        WHEN 'light_rail' THEN 'Light Rail'
        WHEN 'bus' THEN 'Bus'
        ELSE mode
    END AS mode_label,
    reported_hours,
    headway_p50_s,
    scheduled_headway_p50_s,
    headway_ratio,
    bunching_rate,
    gapping_rate,
    on_time_share
FROM mbta.route_summary
WHERE reported_hours > 0
ORDER BY reported_hours DESC, bunching_rate DESC, route_sort_order ASC NULLS LAST
```

System-wide reliability metrics computed from GTFS-RT feeds covering <Value data={manifest_summary} column="min_date" /> through <Value data={manifest_summary} column="max_date" /> (America/New_York).

<div class="ops-kpi-strip">
    <BigValue
        data={manifest_summary}
        value="service_days"
        title="Service Days"
        fmt="num0"
    />
    <BigValue
        data={manifest_summary}
        value="active_routes"
        title="Active Routes"
        fmt="num0"
    />
    <BigValue
        data={manifest_summary}
        value="reported_headway_hours"
        title="Reported Frequent-Route Hours"
        fmt="num0"
    />
    <BigValue
        data={network_kpis}
        value="rapid_transit_bunching_rate"
        title="Rapid Transit Bunching Rate"
        fmt="pct1"
        description="Observation-weighted bunching share across Subway and Light Rail frequent-route hours"
    />
    <BigValue
        data={network_kpis}
        value="system_on_time_share"
        title="System On-Time Share"
        fmt="pct1"
        description="Observation-weighted share of stop arrivals within -1 to +5 minutes of schedule"
    />
</div>

<Alert status="info">
    <strong>LAMP Validation Benchmark:</strong> 17/17 matched-trip measure points pass within 2.6% (-2.6% to +1.2% across 7,650 trips) with 98.2% matched-hour agreement (109/111 matched-hour station-date groups) against official MBTA LAMP figures. See <a href="/coverage/">Coverage & Methodology</a> for full benchmark details.
</Alert>

## Mode Comparison

Observation-weighted reliability rates by transit mode. Headway metrics include route-direction-hours meeting the 15-minute frequent-service cutoff and the 90% feed coverage floor.

<div class="ops-grid-2">
    <div class="ops-card">
        <BarChart
            data={mode_chart}
            x="mode_label"
            y={['On-Time Share', 'Bunching Rate', 'Gapping Rate']}
            type="grouped"
            yFmt="pct1"
            yMax={1}
            title="Reliability Rates by Mode"
            subtitle="Weighted by valid observations"
            colorPalette={['#003DA5', '#DA291C', '#ED8B00']}
        />
    </div>
    <div class="ops-card">
        <DataTable data={mode_comparison} rows={10} sortable={true}>
            <Column id="mode_label" title="Mode" />
            <Column id="reported_hours" title="Freq. Hours" fmt="num0" />
            <Column id="valid_headways" title="Headway Obs" fmt="num0" />
            <Column id="bunching_rate" title="Bunching" fmt="pct1" />
            <Column id="gapping_rate" title="Gapping" fmt="pct1" />
            <Column id="valid_adherence" title="Adherence Obs" fmt="num0" />
            <Column id="on_time_share" title="On-Time" fmt="pct1" />
        </DataTable>
    </div>
</div>

## Daily Network Reliability Trend

<div class="ops-grid-2">
    <div class="ops-card">
        <LineChart
            data={daily_trend}
            x="service_date"
            y="on_time_share"
            series="mode_label"
            yFmt="pct1"
            yMin={0}
            yMax={1}
            markers={true}
            markerSize={4}
            title="Daily On-Time Share by Mode"
            subtitle="Within -1 to +5 min of schedule"
            seriesColors={{ Subway: '#003DA5', 'Light Rail': '#00843D', Bus: '#ED8B00' }}
        />
    </div>
    <div class="ops-card">
        <LineChart
            data={daily_trend}
            x="service_date"
            y="bunching_rate"
            series="mode_label"
            yFmt="pct1"
            yMin={0}
            markers={true}
            markerSize={4}
            title="Daily Headway Bunching Rate by Mode"
            subtitle="Share of observed headways under 25% of scheduled headway"
            seriesColors={{ Subway: '#003DA5', 'Light Rail': '#00843D', Bus: '#ED8B00' }}
        />
    </div>
</div>

## Frequent Routes Ranking

Routes with at least one reported frequent-service hour (`scheduled headway <= 15 min` and `feed coverage >= 90%`). Open [Route Detail](/routes/) to inspect hourly profiles and daily trends for any route, direction, and day type.

<div class="ops-card">
    <DataTable
        data={route_ranking}
        rows={15}
        search={true}
        sortable={true}
        rowShading={true}
    >
        <Column id="route_label" title="Route" />
        <Column id="mode_label" title="Mode" />
        <Column id="reported_hours" title="Freq. Hours" fmt="num0" />
        <Column id="headway_p50_s" title="Obs p50 (s)" fmt="num0" />
        <Column id="scheduled_headway_p50_s" title="Sched p50 (s)" fmt="num0" />
        <Column id="headway_ratio" title="Ratio" fmt="num2" />
        <Column id="bunching_rate" title="Bunching" fmt="pct1" />
        <Column id="gapping_rate" title="Gapping" fmt="pct1" />
        <Column id="on_time_share" title="On-Time" fmt="pct1" />
    </DataTable>
</div>
