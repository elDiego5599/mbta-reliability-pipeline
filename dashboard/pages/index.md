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
    bunching_rate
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

GTFS-RT reliability, <Value data={manifest_summary} column="min_date" /> to <Value data={manifest_summary} column="max_date" /> (America/New_York).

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
        title="Freq. Hours"
        fmt="num0"
    />
    <BigValue
        data={network_kpis}
        value="rapid_transit_bunching_rate"
        title="Rapid Transit Bunching"
        fmt="pct1"
    />
    <BigValue
        data={network_kpis}
        value="system_on_time_share"
        title="On-Time Share"
        fmt="pct1"
    />
</div>

<Alert status="info">
    <strong>LAMP Benchmark:</strong> 17/17 matched-trip points pass within 2.6% (7,650 trips); 98.2% matched-hour agreement (109/111). <a href="/coverage/">Methodology</a>
</Alert>

## Mode Comparison

<div class="ops-card">
    <BarChart
        data={mode_chart}
        x="mode_label"
        y={['On-Time Share', 'Bunching Rate', 'Gapping Rate']}
        type="grouped"
        yFmt="pct1"
        yMax={1}
        title="Reliability by Mode"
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

## Daily Trend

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
            title="Daily On-Time Share"
            subtitle="-1 to +5 min of schedule"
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
            title="Daily Bunching Rate"
            subtitle="< 25% of scheduled headway"
            seriesColors={{ Subway: '#003DA5', 'Light Rail': '#00843D', Bus: '#ED8B00' }}
        />
    </div>
</div>

## Frequent Routes Ranking

[Inspect a route in Routes](/routes/)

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
