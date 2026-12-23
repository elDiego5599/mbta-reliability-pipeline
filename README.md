# MBTA Reliability Pipeline

A batch data pipeline that measures how reliably Boston's buses and trains run
using the MBTA's public GTFS Realtime feed and static GTFS schedule. It answers
how long riders wait between buses on a route at 8 am, how often vehicles bunch,
how fast each segment runs, and how far trips drift from schedule.

**Status:** Complete through Phase 4. Ingestion (Phase 1), DuckDB dbt models
(Phase 2), Dagster orchestration (Phase 3), LAMP validation, the four-page
Evidence dashboard, and GitHub Pages OIDC CI (Phase 4) are merged on `main`.
The 28-day local collection window (`2026-11-25` to `2026-12-22`) is closed,
all local `launchd` services are stopped, and the final marts are published at
https://eldiego5599.github.io/mbta-reliability-pipeline/.

## Dashboard Preview

| Network Overview | Route Detail | Segment Speed |
|---|---|---|
| ![Network Overview showing mode reliability, daily trends, and KPIs](docs/assets/dashboard-overview.png) | ![Route Detail showing hourly headway profiles and bunching rates](docs/assets/dashboard-routes.png) | ![Segment Speed showing OpenStreetMap corridor speeds and slowest links](docs/assets/dashboard-segments.png) |

## Verified Results at a Glance

- **28-day silver volume (`2026-11-25` to `2026-12-22`):** 101.61M rows across `VehiclePositions` (13,805,826), `TripUpdates` (86,192,875), and `Alerts` (1,610,670), plus 11 static GTFS snapshots (478.7 MiB).
- **28-day Dagster `dbt_daily_job` (`2026-12-23`):** `3m38s` end-to-end including `exported_marts` (`PASS=327 WARN=4 ERROR=0`, 3.31M mart rows exported across 6 Parquet tables).
- **Query optimization:** `int_stop_crossings` reduced from OOM (`>14.4 GiB` / `422.76 s`) to `2.78 s`, verified with `EXCEPT ALL = 0` across 823,756 rows.
- **Verification suite:** `336` pytest tests, `343/343` fixture dbt checks (`4.55 s`), and `7/7` isolated Dagster shadow-validation gates.

*Scope caveat: collected on a single-host local Mac evaluation (`2026-11-25` to `2026-12-22`), with overnight/early-morning sleep gaps documented below.*

## What Runs Today

| Command | What it does |
|---|---|
| `mbta-poller` (`launchd`) | Fetches vehicle positions (every 30 s), trip updates (every 300 s) and alerts (every 60 s, ETag) into zstd bronze files, one `fetch_log` row per attempt |
| `silver_hourly_schedule` (`dagster-daemon`) | Turns one UTC hour of bronze snapshots into one deduplicated Parquet file per feed in silver, byte-identical on re-run (`:05` UTC) |
| `static_daily_schedule` (`dagster-daemon`) | Downloads the static GTFS zip when it changes and stores each version as Parquet (`04:00` `America/Bogota` / `09:00` UTC) |
| `dbt_daily_schedule` (`dagster-daemon`) | Builds staging, intermediate, and mart models plus data-quality tests in DuckDB (`04:40` `America/Bogota` / `09:40` UTC) |
| `mbta-prune` (`launchd`, dry run) | Checks bronze hours older than 14 days against silver metadata; dry run unless `--apply` |
| `mbta-status` (`make status`) | Read-only report of last fetches, today's UTC bronze coverage, and disk usage |
| `mbta-export-marts` (`make export-marts`) | Exports DuckDB mart tables to ZSTD-compressed Parquet files for downstream dashboard publishing |
| `dbt build` (`make dbt-build`, `make dbt-fixture`) | Manual or fixture build of staging, intermediate, and mart models plus data-quality tests in DuckDB |

## Architecture & Stack

```mermaid
flowchart LR
    CDN["MBTA GTFS-RT CDN"] --> Bronze["Bronze (.pb.zst, 14d)"] --> Silver["Silver (hourly Parquet)"] --> Warehouse["DuckDB + dbt (staging, intermediate, marts)"] --> Dashboard["Evidence Static Site (GitHub Pages)"]
```

Python poller, Parquet data lake, DuckDB, dbt, Dagster, and an Evidence static
site built from the DuckDB marts. In dbt, `staging` defaults to `view` for
date-pruned Parquet scans, while `stg_vehicle_positions`, `stg_alerts`,
`static`, `intermediate`, and `marts` materialize as `table`. Every architectural
choice is documented in [docs/adr/](docs/adr/).

## Technical Trade-offs

| Decision | Alternative Considered | Rationale and Accepted Trade-off | ADR |
|---|---|---|---|
| GTFS-RT protobuf CDN | MBTA V3 REST API | Portable standard, full network snapshot per request, no API key, 87 KB raw to 32 KB zstd; misses some MBTA enhanced JSON alert extras. | [0001](docs/adr/0001-protobuf-cdn-feeds.md) |
| Bronze `.pb.zst` (14d) + Silver hourly Parquet | Direct raw database ingestion | Decouples collection from parsing so parser bugs cannot stop polling; idempotent hourly overwrite; ~1 hour freshness lag. | [0002](docs/adr/0002-bronze-silver-files.md), [0008](docs/adr/0008-bronze-retention.md) |
| DuckDB over Parquet | Postgres or BigQuery | Zero-ops columnar scans; BigQuery sandbox dropped (10 GiB lifetime quota, 60-day expiry) in favor of DuckDB SQL. Single writer requires serialized dbt runs. | [0003](docs/adr/0003-duckdb-warehouse.md) |
| Dagster | Airflow | Software-defined assets, first-class hourly/daily partitions, single local process without Docker. Lower job-posting frequency, mitigated by plain-Python asset logic. | [0004](docs/adr/0004-dagster-over-airflow.md) |
| Mid-route timepoint headways | All stops or TripUpdates predictions | Shared station timepoint (`int_measure_points`) with `quantile_disc` avoids 30x row bloat and measures observed crossings; 30 s polling adds up to ~15 s crossing uncertainty. | [0005](docs/adr/0005-headway-at-timepoints.md) |
| Mac with `launchd` first | Cloud VM from day one | Zero-cost local proof before migrating unit files to systemd on a small Linux VM; laptop sleep creates measured collection gaps. | [0007](docs/adr/0007-runtime-mac-then-vm.md) |
| Vehicle position version grain | Latest row per timestamp | Keyed by (`vehicle__id`, `timestamp`, `header_ts`) with running-max `observation_ts`; preserves intermediate `STOPPED_AT` states at the cost of ~1.6% more rows and dedup logic. | [0009](docs/adr/0009-vehicle-position-versions.md) |

## Data Volume, Benchmarks, and Verification

**28-day silver and static dataset (`2026-11-25` to `2026-12-22`):**

| Feed / Dataset | Files | Size | Rows |
|---|---|---|---|
| `VehiclePositions` (silver) | 633 | 169.9 MB | 13,805,826 |
| `TripUpdates` (silver) | 631 | 429.0 MB | 86,192,875 |
| `Alerts` (silver) | 635 | 64.5 MB | 1,610,670 |
| Static GTFS | 11 snapshots | 478.7 MiB | schedule tables |

**Local disk snapshot (`2026-12-23T15:52:25Z`):** bronze `2.4 GiB`, silver
`660.1 MiB`, static `478.7 MiB`, logs `15.4 MiB`, free `45.5 GiB` (retaining
decimal `MB` silver totals alongside `MiB` / `GiB` from `make status`).

**Performance and test scope:**
- **Unit and synthetic checks:** `336` pytest tests and `343/343` fixture `dbt build` checks (`4.55 s`) validate Python logic and synthetic transformations without real data.
- **Local real-data E2E runs:** The final 28-day Dagster `dbt_daily_job` (`2026-12-23`) completed in `3m38s` including `exported_marts` (`PASS=327 WARN=4 ERROR=0`, 3.31M rows across 6 Parquet marts). `int_stop_crossings` dropped from OOM (`>14.4 GiB` / `422.76 s`) to `2.78 s` (`EXCEPT ALL = 0` across 823,756 rows), and Dagster passed `7/7` isolated shadow-validation gates against collected local data.

## LAMP Rapid Transit Validation

Daily rapid transit headway medians (`p50`) from local Parquet marts were benchmarked against official MBTA LAMP subway Parquet exports across 20 closed service dates (`2026-11-25` to `2026-12-14`) covering all 8 rapid transit routes (`Blue`, `Orange`, `Red`, `Mattapan`, `Green-B`, `Green-C`, `Green-D`, `Green-E`) and 17 measure points (see [docs/validation/lamp-validation.md](docs/validation/lamp-validation.md)):

- **Tier 1 (Daily station p50):** `112/136` evaluable station-date groups (`82.4%`) fall within `10.0%` (`154` marked `insufficient_sample` under `20` observations due to Mac sleep gaps or `high_uncertainty` exclusions).
- **Tier 2a (Coverage-matched UTC hours):** Restricting both sides to `headway_status = 'reported'` hours raises agreement to `109/111` evaluable groups (`98.2%`).
- **Tier 2b (Matched trips):** Across `7,650` matched trips, `17/17` measure points (`100.0%`) pass within `10.0%`, with relative `p50` differences from `-2.6%` to `+1.2%` and per-trip median absolute differences of `4.0 s` to `21.0 s` (`p90` up to `44 s` on `Green-C`).

## Evidence Dashboard

Static Evidence site in `dashboard/` querying exported mart Parquet files (`MBTA_MARTS_DIR`) via DuckDB across four pages, published via GitHub Actions OIDC to https://eldiego5599.github.io/mbta-reliability-pipeline/:

- **Network Overview (`/`):** KPI strip, mode reliability comparison (`Subway`, `Light Rail`, `Bus`), daily on-time and bunching trends, and frequent-routes ranking.
- **Route Detail (`/routes/`):** Route, direction, and day-type (`Mon-Fri` vs `Sat-Sun`) filters with hourly observed vs scheduled headway profiles (`p50`, `p90`), bunching/gapping rates, and on-time share.
- **Segment Speed (`/segments/`):** Mode and route filters, interactive OpenStreetMap `PointMap` (`>= 20` valid traversals, OpenStreetMap attribution), and slowest-segments table (`p50`, `p10` in `km/h`).
- **Data Coverage & Methodology (`/coverage/`):** Hourly `VehiclePositions` feed coverage heatmap (`90%` reporting floor), exclusion breakdowns, metric definitions, and LAMP validation summary.

## Final Findings (28 Days: 2026-11-25 to 2026-12-22)

*Caveat: Computed from the closed 28-day local mart window (`2026-11-25` through `2026-12-22`; partial early-morning rows on `2026-12-23` are excluded).*

1. **Bus bunching dominates rail:** Weighted across `65,446` valid headways in `11,839` reported route-direction-hours, buses record `8.35%` bunching and `16.10%` gapping (`48,543` hw), compared with `1.83%` bunching and `16.95%` gapping on light rail (`9,352` hw) and `0.09%` bunching and `11.63%` gapping on heavy-rail subway (`7,551` hw).
2. **A small set of high-volume bus routes drives bunching:** Among routes with `>= 400` valid headways in reported hours, Bus `16` (`14.62%`, `1,320` hw), `39` (`12.87%`, `1,826` hw), `32` (`12.19%`, `2,437` hw), `66` (`12.12%`, `2,047` hw), `116` (`11.21%`, `1,972` hw), and `1` (`11.00%`, `1,845` hw) post the highest bunching rates. `Blue` (`0.00%`, `1,128` hw), `Orange` (`0.08%`, `3,644` hw, `76.91%` on-time), and `Red` (`0.14%`, `2,779` hw) stay consistent.
3. **PM peak congestion doubles bus bunching:** In `America/New_York` service hours, bus bunching climbs from `5.53%` in late morning (`10` to `12`, `7,725` hw; `11.79%` gapping, `61.51%` on-time) and `4.45%` in the evening (`20` to `23`, `7,544` hw; `10.84%` gapping, `64.58%` on-time) to `12.13%` during the `14` to `17` school and PM peak (`15,896` hw; `20.19%` gapping, `51.26%` on-time). AM peak (`07` to `09`, `4,853` hw) sits in between at `6.90%` bunching and `64.64%` on-time.
4. **Systemwide schedule adherence stands at 57.94% on-time:** Across `1,128,192` valid adherence observations (`-60 s` to `+300 s` band), `57.94%` (`653,625`) are on time, `25.00%` late, and `17.06%` early, with a median deviation of `+111.0 s` (`p90` `+595.0 s`). By mode, subway reaches `65.71%` on-time (`150,099` obs), bus `59.78%` (`760,212` obs), and light rail `46.13%` (`217,881` obs; `37.55%` early, median `+14.0 s`).
5. **Surface street-running links crawl below 8 km/h:** Among segments with `>= 300` valid traversals, the slowest links are `Green-E` dir `0` Brigham Circle to Fenwood Road (`131 m`, `1,140` obs, `6.61 km/h` `p50` / `4.85 km/h` `p10`), `Green-E` dir `0` Northeastern University to Museum of Fine Arts (`423 m`, `797` obs, `7.25 km/h` `p50`), Bus `24` dir `0` Mattapan to River St @ Cummings Hwy (`429 m`, `339` obs, `7.39 km/h` `p50`), and Bus `30` dir `1` Cummins Hwy @ American Legion Hwy to Cummins Hwy @ Hyde Park Ave (`254 m`, `346` obs, `7.63 km/h` `p50`). For grade-separated comparison, `Orange` dir `0` Malden Center to Wellington (`2,812 m`, `1,811` obs) averages `58.87 km/h` `p50` (`p10` `55.63 km/h`).

## Operational Takeaways

- **Target PM peak headway control first:** Buses run `12.13%` bunched between `14:00` and `17:00`, more than double the late-morning and evening rates. Dispatch holding and active spacing on Routes `16`, `39`, `32`, `66`, `116`, and `1` would reach the largest share of unstable trips.
- **Curb early running on light rail:** Over a third (`37.55%`) of valid light-rail observations arrive more than `60 s` early, dragging on-time adherence down to `46.13%`. Recalibrating timetable slack or holding early departures at terminal and mid-line timepoints fixes a larger slice of misses than chasing late trips alone.
- **Prioritize signal priority and curb fixes on street-running links:** `Green-E` segments along Huntington Ave (`6.61` to `7.25 km/h` `p50`) and short Mattapan feeder segments (`7.39` to `7.63 km/h`) run far below the `58.87 km/h` benchmark on grade-separated `Orange` track. Transit signal priority and stop-spacing reviews offer more upside there than adding fleet hours.
- **Evaluate high-frequency rail by headway:** `Blue` (`0.00%` bunching), `Orange` (`0.08%`), and `Red` (`0.14%`) keep even spacing even when timetable adherence sits at `55%` to `77%`, because riders care about the wait gap between trains more than a published clock time.

## Limitations & Known Warnings (as of 2026-12-23)

1. **Mac sleep gaps:** Collection ran on a personal Mac under `launchd` with `caffeinate -i`; closing the lid stopped polling and left overnight or early-morning gaps, which are flagged in coverage marts and excluded from reported headway hours below the `90%` floor.
2. **Closed local collection:** The 28-day window ended on `2026-12-22`, all local `launchd` agents are unloaded, and the daily cron in `deploy-dashboard.yml` is paused so GitHub Pages keeps serving the final snapshot without tripping its 3-day freshness gate (`MBTA_MARTS_MAX_AGE_DAYS: "3"`). Manual `workflow_dispatch` and `push` deploys remain active.
3. **Optional automated S3 publishing:** Dagster materializes `exported_marts` automatically after each `dbt_daily_job` and writes `marts_manifest.json` atomically. Syncing to S3 from Dagster stays opt-in via `MBTA_S3_MARTS_URI`.
4. **Dry-run retention:** `mbta-prune` ran daily in dry-run mode during the collection window (`--apply` was not enabled), preserving raw bronze archives on disk.
5. **Accepted data-quality warnings (`WARN=4`):** The final 28-day `dbt_daily_job` finished with `PASS=327 WARN=4 ERROR=0`: `assert_silver_row_volume` (`37` low-volume hours from Mac sleep gaps), `stg_vehicle_positions_clamped_per_hour` (`256` hourly counts of clamped vehicle timestamps), `assert_feed_coverage` (`17` partial feed hours), and `assert_crossings_monotonic` (`327` non-monotonic crossing pairs flagged and isolated from downstream metrics).

## Quick Start

Requires Python 3.12 and [uv](https://docs.astral.sh/uv/).

```bash
uv sync
uv run pytest
uv run mbta-poller --data-dir data
```

`make status` prints the last fetch per feed, today's bronze coverage per hour
against the expected count, and disk use. To run everything unattended, see
[Operations](docs/operations.md).

`make dbt-build` builds and tests the dbt models in `dbt/` against `data/` into
`data/warehouse.duckdb`. Set `MBTA_DATA_DIR` and `MBTA_WAREHOUSE` to read or
write elsewhere. Running dbt directly needs an absolute `MBTA_DATA_DIR`;
otherwise the views only work from `dbt/`.

`make dbt-fixture` runs the same full build without real data, as CI does.
`tests/dbt_fixture.py` writes one synthetic service day into a temporary
directory with the pipeline's own writers and runs `dbt build --vars '{fixture_build: true}'`
with per-mart assertions and `assert_fixture_known_values.sql`. Unit tests alone need no data:

```bash
cd dbt && MBTA_DATA_DIR=/nonexistent MBTA_WAREHOUSE=/tmp/unit.duckdb DBT_PROFILES_DIR=. uv run dbt test --select "test_type:unit"
```

## Docs

- [Architecture](docs/architecture.md): data flow, components, storage layout
- [Specification](docs/spec.md): source facts, volume, models, metrics, roadmap
- [Decisions](docs/adr/)
- [Operations](docs/operations.md): running the pipeline unattended with launchd, status checks, and Dagster shadow validation

## Data source and licence

Data provided by the Massachusetts Department of Transportation (MassDOT) under
the [MassDOT Developers License Agreement](https://cdn.mbta.com/sites/default/files/2023-08/mbta-massdot-develop-license-agreement.pdf).
This project is independent and is not affiliated with or endorsed by MassDOT
or the MBTA.
