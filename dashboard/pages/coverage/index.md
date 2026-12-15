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

Pipeline inventory, feed collection completeness, mart exclusion accounting, and validation against MBTA official LAMP benchmarks.

<div class="ops-kpi-strip">
    <BigValue data={manifest_kpis} value="min_date" title="Start Service Date" />
    <BigValue data={manifest_kpis} value="max_date" title="End Service Date" />
    <BigValue data={manifest_kpis} value="service_days" title="Service Days" fmt="num0" />
    <BigValue data={manifest_kpis} value="reported_headway_hours" title="Reported Freq. Hours" fmt="num0" />
    <BigValue data={manifest_kpis} value="valid_headway_obs" title="Valid Headway Obs" fmt="num0" />
    <BigValue data={manifest_kpis} value="valid_adherence_obs" title="Valid Adherence Obs" fmt="num0" />
    <BigValue data={manifest_kpis} value="valid_segment_obs" title="Valid Segment Obs" fmt="num0" />
</div>

<p class="ops-meta">
    Mart snapshot built at <code><Value data={manifest_kpis} column="built_at_utc" /></code> (UTC). All service dates and local hours use <code>America/New_York</code>.
</p>

## Hourly Feed Coverage Heatmap

Each cell shows the fraction of expected GTFS-RT VehiclePositions polls captured during that service date and local hour (`vp_coverage`). Collection gaps (for example, local collector sleep or network interruptions) drop below the 90% coverage floor and are excluded from hourly headway reporting rather than interpolated.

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
        min="0"
        max={1}
        colorScale={['#FEE2E2', '#FDE68A', '#0F766E']}
        title="VehiclePositions Feed Coverage by Service Date and Local Hour"
        subtitle="Hours below 90% coverage are excluded from frequent-route headway reporting"
    />
</div>

## Mart Exclusions Breakdown

All pipeline fact and aggregate tables retain status flags instead of silently dropping records. Every share is computed within its metric group.

<div class="ops-grid-2">
    <div class="ops-card">
        <h3>Headway Route-Direction-Hours</h3>
        <p class="ops-meta">Counts route-direction-hour buckets in <code>agg_route_hour_reliability</code>.</p>
        <DataTable data={exclusions_headways} rows={10} sortable={true}>
            <Column id="status" title="Status" />
            <Column id="row_count" title="Hour Buckets" fmt="num0" />
            <Column id="share" title="Share" fmt="pct2" />
        </DataTable>
    </div>
    <div class="ops-card">
        <h3>Segment Speed Traversals</h3>
        <p class="ops-meta">Counts stop-to-stop vehicle traversals in <code>fct_segment_speeds</code>.</p>
        <DataTable data={exclusions_segments} rows={10} sortable={true}>
            <Column id="status" title="Status" />
            <Column id="row_count" title="Traversals" fmt="num0" />
            <Column id="share" title="Share" fmt="pct2" />
        </DataTable>
    </div>
</div>

<div class="ops-card">
    <h3>Schedule Adherence Observations</h3>
    <p class="ops-meta">Counts stop arrival observations matched to GTFS schedules in <code>fct_schedule_adherence</code>.</p>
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
| **Frequent-route cutoff** | Scheduled median headway `<= 15 min` (900 s) within the route-direction-hour bucket. Non-frequent buckets are flagged `not_frequent`. |
| **Bunching rate** | Share of valid observed headways strictly below `25%` of the scheduled headway (`headway_s < 0.25 * scheduled_headway_s`). |
| **Gapping rate** | Share of valid observed headways strictly above `150%` of the scheduled headway (`headway_s > 1.50 * scheduled_headway_s`). |
| **Schedule adherence (on-time)** | Share of valid arrival observations within `-1` to `+5 min` (-60 s to +300 s) relative to GTFS scheduled arrival time. |
| **Nearest-rank quantiles** | Median (`p50`) and tail (`p90`, `p10`) statistics are computed directly from underlying valid observations with DuckDB `quantile_disc` (nearest-rank), never as medians of medians. |
| **Crossing uncertainty limit** | Stop crossing events with bounding interval width `> 90 s` are flagged `high_uncertainty` and excluded from valid headways, adherence, and segment speeds. |
| **Hourly feed coverage floor** | Route-direction-hours with `vp_coverage < 90%` (0.90) are flagged `low_coverage` and excluded from headway reliability reporting. |
| **Segment minimum sample** | Stop-to-stop segment speed summaries require `>= 20` valid segment observations (`segment_status = 'valid'`). |
| **Service calendar & timezone** | Service dates, day types (`Weekday` / `Weekend`), and `local_hour` are evaluated in `America/New_York`. |

</div>

## MBTA LAMP Validation Summary

The pipeline outputs were benchmarked against official MBTA LAMP rail performance records across three validation tiers:

<div class="ops-card">

| Validation Tier | Scope | Result |
| --- | --- | --- |
| **Tier 1 (Daily Aggregates)** | Daily route-level comparisons | `112/136` (`82.4%`) daily measure checks pass |
| **Tier 2a (Matched Hours)** | Hourly bucket agreement | `109/111` (`98.2%`) matched-hour station-date groups pass |
| **Tier 2b (Matched Trips)** | Individual trip comparison across `7,650` trips | `17/17` (`100.0%`) measure points pass within `-2.6%` to `+1.2%` |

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
