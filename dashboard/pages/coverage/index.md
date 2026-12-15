---
title: Data Coverage & Methodology
---

```sql manifest_kpis
SELECT
    strftime(min_service_date, '%Y-%m-%d') AS min_date,
    strftime(max_service_date, '%Y-%m-%d') AS max_date,
    built_at_utc,
    service_days,
    active_routes,
    reported_headway_hours,
    valid_headway_obs,
    valid_adherence_obs,
    valid_segment_obs
FROM mbta.manifest
```

```sql coverage_grid
SELECT
    strftime(service_date, '%Y-%m-%d') AS service_date_str,
    LPAD(CAST(CAST(local_hour AS INTEGER) AS VARCHAR), 2, '0') AS hour_label,
    vp_coverage,
    reported_route_hours,
    low_coverage_route_hours,
    excluded_uncertainty_count,
    excluded_clamped_count
FROM mbta.coverage_hourly
ORDER BY service_date_str ASC, hour_label ASC
```

```sql exclusions_headways
SELECT
    status,
    row_count,
    share
FROM mbta.exclusions_summary
WHERE metric_group = 'headways'
ORDER BY row_count DESC, status ASC
```

```sql exclusions_segments
SELECT
    status,
    row_count,
    share
FROM mbta.exclusions_summary
WHERE metric_group = 'segment_speeds'
ORDER BY row_count DESC, status ASC
```

```sql exclusions_adherence
SELECT
    status,
    row_count,
    share
FROM mbta.exclusions_summary
WHERE metric_group = 'schedule_adherence'
ORDER BY row_count DESC, status ASC
```

<div class="ops-kpi-strip">
    <BigValue data={manifest_kpis} value="min_date" title="Start Date" />
    <BigValue data={manifest_kpis} value="max_date" title="End Date" />
    <BigValue data={manifest_kpis} value="service_days" title="Days" fmt="num0" />
    <BigValue data={manifest_kpis} value="reported_headway_hours" title="Freq. Hours" fmt="num0" />
    <BigValue data={manifest_kpis} value="valid_headway_obs" title="Headway Obs" fmt="num0" />
    <BigValue data={manifest_kpis} value="valid_adherence_obs" title="Adherence Obs" fmt="num0" />
    <BigValue data={manifest_kpis} value="valid_segment_obs" title="Segment Obs" fmt="num0" />
</div>

<p class="ops-meta">
    Built at <code><Value data={manifest_kpis} column="built_at_utc" /></code> (UTC); service dates and local hours in <code>America/New_York</code>.
</p>

## Hourly Feed Coverage Heatmap

Share of expected VehiclePositions polls captured per hour. Hours under 90% are excluded from headway reporting.

<div class="ops-card">
    <Heatmap
        data={coverage_grid}
        x="hour_label"
        y="service_date_str"
        value="vp_coverage"
        valueFmt="pct0"
        valueLabels={false}
        cellHeight={22}
        leftPadding={90}
        rightPadding={12}
        xSort="hour_label"
        xSortOrder="asc"
        ySort="service_date_str"
        ySortOrder="asc"
        min={0}
        max={1}
        colorScale={['#FEE2E2', '#FDE68A', '#0F766E']}
        title="VehiclePositions Feed Coverage by Date & Hour"
        subtitle="90% coverage floor"
    />
</div>

## Mart Exclusions Breakdown

Records are retained with explicit status flags rather than dropped silently.

<div class="ops-grid-2">
    <div class="ops-card">
        <h3>Headway Route-Direction-Hours</h3>
        <p class="ops-meta"><code>agg_route_hour_reliability</code> buckets.</p>
        <DataTable data={exclusions_headways} rows={10} sortable={true}>
            <Column id="status" title="Status" />
            <Column id="row_count" title="Hour Buckets" fmt="num0" />
            <Column id="share" title="Share" fmt="pct2" />
        </DataTable>
    </div>
    <div class="ops-card">
        <h3>Segment Speed Traversals</h3>
        <p class="ops-meta"><code>fct_segment_speeds</code> stop-to-stop traversals.</p>
        <DataTable data={exclusions_segments} rows={10} sortable={true}>
            <Column id="status" title="Status" />
            <Column id="row_count" title="Traversals" fmt="num0" />
            <Column id="share" title="Share" fmt="pct2" />
        </DataTable>
    </div>
</div>

<div class="ops-card">
    <h3>Schedule Adherence Observations</h3>
    <p class="ops-meta"><code>fct_schedule_adherence</code> matched arrivals.</p>
    <DataTable data={exclusions_adherence} rows={10} sortable={true}>
        <Column id="status" title="Status" />
        <Column id="row_count" title="Arrivals" fmt="num0" />
        <Column id="share" title="Share" fmt="pct2" />
    </DataTable>
</div>

## Metric Definitions & Thresholds

<div class="ops-card">

| Metric or Rule | Definition |
| --- | --- |
| **Frequent-route cutoff** | Scheduled median headway `<= 15 min` (900 s) per route-direction-hour (`not_frequent` otherwise). |
| **Bunching rate** | Valid headways strictly below `25%` of scheduled headway. |
| **Gapping rate** | Valid headways strictly above `150%` of scheduled headway. |
| **Schedule adherence (on-time)** | Valid stop arrivals within `-1` to `+5 min` (-60 s to +300 s) of GTFS schedule. |
| **Nearest-rank quantiles** | `p50`, `p90`, and `p10` computed directly from valid observations via DuckDB `quantile_disc`. |
| **Crossing uncertainty limit** | Crossing intervals `> 90 s` flagged `high_uncertainty` and excluded. |
| **Hourly feed coverage floor** | Route-direction-hours with `vp_coverage < 90%` flagged `low_coverage` and excluded. |
| **Segment minimum sample** | Stop-to-stop segments require `>= 20` valid traversals (`segment_status = 'valid'`). |
| **Service calendar & timezone** | Service dates, `Mon-Fri / Sat-Sun` day types, and `local_hour` evaluated in `America/New_York`. |

</div>

## MBTA LAMP Validation Summary

Benchmarked against official MBTA LAMP rail performance records across three tiers:

<div class="ops-card">

| Validation Tier | Scope | Result |
| --- | --- | --- |
| **Tier 1 (Daily Aggregates)** | Daily route-level comparisons | `112/136` (`82.4%`) daily checks pass |
| **Tier 2a (Matched Hours)** | Hourly bucket agreement | `109/111` (`98.2%`) station-date-hour groups pass |
| **Tier 2b (Matched Trips)** | Individual trips (`7,650` trips) | `17/17` (`100.0%`) points within `-2.6%` to `+1.2%` |

</div>

## Attribution & Disclaimer

<div class="ops-card">
    <p>
        Transit schedules and GTFS-RT VehiclePositions feeds are used under the <strong>MassDOT Developers License</strong> (<a href="https://performancedata.mbta.com" target="_blank" rel="noreferrer">performancedata.mbta.com</a>).
    </p>
    <p>
        <strong>Disclaimer:</strong> Unofficial project, not affiliated with MassDOT or the MBTA.
    </p>
</div>
