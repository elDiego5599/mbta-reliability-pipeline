# Evidence Dashboard Design (Track B)

## Goal

Build a static public dashboard in `dashboard/` using open-source Evidence Core (MIT) over the exported Parquet marts in `data/marts/` (ADR 0006, Spec section 11), targeting static hosting on GitHub Pages under `/mbta-reliability-pipeline`.

## Architecture and Guardrails

1. **Zero production warehouse access:** Evidence sources connect to `@evidence-dev/duckdb` configured with `filename: ":memory:"` and read Parquet exports (`agg_route_hour_reliability`, `dim_routes`, `dim_stops`, `fct_headways`, `fct_schedule_adherence`, `fct_segment_speeds`) through a pre-verified gitignored symlink `dashboard/.marts`. `data/warehouse.duckdb` is never opened or modified.
2. **Pre-build verification:** `dashboard/scripts/check_marts.mjs` resolves `MBTA_MARTS_DIR` (defaulting to `../data/marts`), verifies all six Parquet files exist and are non-empty, updates `dashboard/.marts`, and fails fast with a clear error if any file is missing. After `evidence build`, the build script writes `build/.nojekyll` for GitHub Pages subpath assets (`_app/`).
3. **Exact build-time aggregation:** All heavy facts (`fct_headways` 108k rows, `fct_schedule_adherence` 836k rows, `fct_segment_speeds` 722k rows) are aggregated at build time in DuckDB SQL (`dashboard/sources/mbta/*.sql`). Embedded static output stays small and fast; no raw row-level facts or Parquet files ship to the browser.
4. **Statistical correctness (no median-of-medians):**
   - Rates (`bunching_rate`, `gapping_rate`, `on_time_share`) are weighted by `valid_headway_count` or `valid_adherence_count`.
   - Percentiles (`headway_p50_s`, `headway_p90_s`, `p50_speed_kmh`, `p10_speed_kmh`) are computed directly with nearest-rank `quantile_disc` over eligible `fct_headways` rows (restricted to `agg_route_hour_reliability.headway_status = 'reported'` hours) and `fct_segment_speeds` rows (`segment_status = 'valid'`).
   - Hourly `vp_coverage` is deduplicated to `(service_date, hour_start_ts, local_hour)` before averaging or heatmapping.
5. **Single `/routes` detail page:** Uses reactive Evidence `Dropdown` filters (`route_id`, `direction_id`, `day_type`) rather than 160 generated route subpages, keeping bundle size compact.
6. **GitHub Pages subpath:** `evidence.config.yaml` sets `deployment.basePath: /mbta-reliability-pipeline`, verified locally under a `/mbta-reliability-pipeline/` prefix. Automated CI/S3 deployment is deferred to Track C after approval.

## Data Sources (`dashboard/sources/mbta/`)

- `manifest.sql`: Single-row build summary (`min_service_date`, `max_service_date`, `service_days`, `active_routes`, `reported_headway_hours`, `valid_headway_obs`, `valid_adherence_obs`, `valid_segment_obs`, `built_at_utc`).
- `network_daily.sql`: Daily summary by `(service_date, mode)` with exact `headway_p50_s`, scheduled headway p50, headway ratio, weighted bunching/gapping/on-time rates, and deduplicated `avg_vp_coverage`.
- `route_summary.sql`: One row per active route (`route_label` falling back to `route_id` when `route_short_name` is null, `#` hex color normalization, sort order, exact headway p50/p90, scheduled p50, weighted rates, coverage).
- `route_hour_profile.sql`: Reliability profile by `(route_id, route_label, mode, direction_id, day_type, local_hour)` (`Weekday` vs `Weekend`) combining exact `quantile_disc` headway quantiles in `reported` hours with weighted bunching, gapping, and adherence rates.
- `route_daily_trend.sql`: Daily trend per `(service_date, route_id, route_label, mode)`.
- `segment_speeds.sql`: Segment speed statistics by `(route_id, direction_id, from_station_id, to_station_id)` for `segment_status = 'valid'` and `obs_n >= 20`, joined to deduplicated `dim_stops` coordinates (`midpoint_lat`, `midpoint_lon`) and deterministically sorted slowest-first.
- `coverage_hourly.sql`: Deduplicated `(service_date, hour_start_ts, local_hour)` feed coverage plus reported/low-coverage route-hour counts and uncertainty/clamped headway exclusions.
- `exclusions_summary.sql`: Status breakdown across `headway_status`, `segment_status`, and `adherence_status` with row counts and shares.

## Pages and Visual Identity ("Boston Transit Operations Desk")

- **Palette and typography:** Neutral light slate canvas (`#F8F9FA`), bordered crisp cards (`#FFFFFF`, `1px solid #CBD5E1`), deep slate ink (`#0F172A`), muted metadata (`#475569`), `IBM Plex Sans` for UI copy and `IBM Plex Mono` (`font-variant-numeric: tabular-nums`) for all timings and metrics. Official MBTA line colors (`#DA291C`, `#ED8B00`, `#003DA5`, `#00843D`, `#80276C`, `#008EAA`) are reserved strictly for transit line encodings.
- **Persistent shell:** Header displays pipeline title, four-page navigation, and `Data through <max_service_date>`; footer displays MassDOT Developers License attribution (`performancedata.mbta.com`) and an explicit unofficial-project disclaimer. Zero emojis and zero MBTA or MassDOT logos anywhere.
- **Pages:**
  1. `/` (`pages/index.md`): **Network Overview** (KPI cards, mode comparison chart and table, daily reliability trend by mode, frequent-route ranking table).
  2. `/routes` (`pages/routes/index.md`): **Route Detail** (route, direction, and weekday/weekend selectors; KPI cards; hourly headway p50/p90 vs scheduled chart; hourly bunching/gapping chart; hourly on-time adherence chart; daily trend chart).
  3. `/segments` (`pages/segments/index.md`): **Segment Speed** (mode and route filters; `PointMap` of segment midpoints colored by `p50_speed_kmh`; deterministic bottleneck `DataTable` with p50/p10 speed, distance, and sample count).
  4. `/coverage` (`pages/coverage/index.md`): **Data Coverage & Methodology** (date by local-hour `vp_coverage` `Heatmap`, mart exclusion tables across all three status columns, metric definitions and thresholds, MBTA LAMP validation summary, attribution and disclaimer).
