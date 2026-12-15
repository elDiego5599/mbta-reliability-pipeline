# MBTA Reliability Pipeline

A batch data pipeline that measures how reliably Boston's buses and trains run
using the MBTA's public GTFS Realtime feed and static GTFS schedule. It answers
how long riders wait between buses on a route at 8 am, how often vehicles bunch,
how fast each segment runs, and how far trips drift from schedule.

**Status:** Phase 3 Stage 1 cutover active; Phase 4 in progress. Ingestion
(Phase 1) and DuckDB dbt models (Phase 2) are complete. Dagster passed `7/7`
shadow gates and now runs `silver_hourly_schedule` in production (`launchd`
retains polling, static sync, and dry-run pruning; `static_daily_schedule` and
`dbt_daily_schedule` remain `STOPPED`). Phase 4 LAMP validation
(`feat/lamp-validation`, `0a813ef`), the four-page Evidence dashboard
(`feat/evidence-dashboard`, `150ada0`), and GitHub Pages OIDC CI
(`feat/github-pages-deploy`, `7c59cba`) are built on feature branches awaiting
merge, Action SHA pinning, `terraform apply`, and GitHub Pages activation.
Preliminary findings below reflect a 21-of-28-day local mart snapshot
(`2026-11-25` to `2026-12-15`).

## Verified Results at a Glance

- **20-day silver volume (`2026-11-25` to `2026-12-14`):** 46.86M rows across `VehiclePositions` (5,244,243), `TripUpdates` (40,994,829), and `Alerts` (620,187), plus 341 MB static GTFS.
- **20-day cold `dbt build`:** `30.23 s` (`PASS=331 WARN=5 ERROR=0`) on DuckDB over Parquet.
- **Query optimization:** `int_stop_crossings` reduced from OOM (`>14.4 GiB` / `422.76 s`) to `2.78 s`, verified with `EXCEPT ALL = 0` across 823,756 rows.
- **Verification suite:** `303` pytest tests + `343/343` fixture dbt checks (`4.55 s`) + `7/7` isolated Dagster shadow-validation gates.

*Scope caveat: metrics are as of `2026-12-14` on a single-host local Mac evaluation, not a 24/7 cloud deployment.*

## What Runs Today

| Command | What it does |
|---|---|
| `mbta-poller` (`launchd`) | Fetches vehicle positions (every 30 s), trip updates (every 300 s) and alerts (every 60 s, ETag) into zstd bronze files, one `fetch_log` row per attempt |
| `silver_hourly_schedule` (`dagster-daemon`) | Turns one UTC hour of bronze snapshots into one deduplicated Parquet file per feed in silver, byte-identical on re-run (Stage 1 cutover; replaces `launchd` `mbta-compact`) |
| `mbta-static` (`launchd`) | Downloads the static GTFS zip when it changes and stores each version as Parquet |
| `mbta-prune` (`launchd`, dry run) | Checks bronze hours older than 14 days against silver metadata; dry run unless `--apply` |
| `mbta-status` (`make status`) | Read-only report of last fetches, today's UTC bronze coverage, and disk usage |
| `dbt build` (`make dbt-build`, `make dbt-fixture`) | Builds staging, intermediate, and mart models plus data-quality tests in DuckDB |

## Architecture & Stack

```mermaid
flowchart LR
    CDN["MBTA GTFS-RT CDN"] --> Bronze["Bronze (.pb.zst, 14d)"] --> Silver["Silver (hourly Parquet)"] --> Warehouse["DuckDB + dbt (staging, intermediate, marts)"] --> Dashboard["Evidence Static Site (Phase 4)"]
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

**20-day silver and static dataset (`2026-11-25` to `2026-12-14`):**

| Feed / Dataset | Files | Size | Rows |
|---|---|---|---|
| `VehiclePositions` (silver) | 443 | 69 MB | 5,244,243 |
| `TripUpdates` (silver) | 441 | 210 MB | 40,994,829 |
| `Alerts` (silver) | 443 | 43 MB | 620,187 |
| Static GTFS | 1 snapshot | 341 MB (340.8 MiB) | schedule tables |

**Local disk snapshot (`2026-12-14T22:23:25Z`):** bronze `981.6 MiB`, silver
`330.3 MiB`, static `340.8 MiB`, logs `6.1 MiB`, free `42.0 GiB` (retaining
source-reported `MB` silver totals alongside `MiB` / `GiB` from `make status`).

**Performance and test scope:**
- **Unit and synthetic checks:** `303` pytest tests and `343/343` fixture `dbt build` checks (`4.55 s`) validate Python logic and synthetic transformations without real data.
- **Local real-data E2E runs:** The 20-day cold `dbt build` ran in `30.23 s` (`PASS=331 WARN=5 ERROR=0`), `int_stop_crossings` dropped from OOM (`>14.4 GiB` / `422.76 s`) to `2.78 s` (`EXCEPT ALL = 0` across 823,756 rows), and Dagster passed `7/7` isolated shadow-validation gates against collected local data.

## LAMP Rapid Transit Validation (Branch: `feat/lamp-validation`)

Daily rapid transit headway medians (`p50`) from local Parquet marts were benchmarked against official MBTA LAMP subway Parquet exports across 20 closed service dates (`2026-11-25` to `2026-12-14`) covering all 8 rapid transit routes (`Blue`, `Orange`, `Red`, `Mattapan`, `Green-B`, `Green-C`, `Green-D`, `Green-E`) and 17 measure points (awaiting merge into `main`):

- **Tier 1 (Daily station p50):** `112/136` evaluable station-date groups (`82.4%`) fall within `10.0%` (`154` marked `insufficient_sample` under `20` observations due to Mac sleep gaps or `high_uncertainty` exclusions).
- **Tier 2a (Coverage-matched UTC hours):** Restricting both sides to `headway_status = 'reported'` hours raises agreement to `109/111` evaluable groups (`98.2%`).
- **Tier 2b (Matched trips):** Across `7,650` matched trips, `17/17` measure points (`100.0%`) pass within `10.0%`, with relative `p50` differences from `-2.6%` to `+1.2%` and per-trip median absolute differences of `4.0 s` to `21.0 s` (`p90` up to `44 s` on `Green-C`).

## Evidence Dashboard (Branch: `feat/evidence-dashboard`)

Static Evidence site in `dashboard/` querying exported mart Parquet files (`MBTA_MARTS_DIR`) via DuckDB across four pages, built and visually verified locally (awaiting merge into `main`; daily GitHub Pages OIDC workflow staged on `feat/github-pages-deploy` `7c59cba` pending merge, Action SHA pins, `terraform apply`, and Pages activation):

- **Network Overview (`/`):** KPI strip, mode reliability comparison (`Subway`, `Light Rail`, `Bus`), daily on-time and bunching trends, and frequent-routes ranking.
- **Route Detail (`/routes/`):** Route, direction, and day-type (`Mon-Fri` vs `Sat-Sun`) filters with hourly observed vs scheduled headway profiles (`p50`, `p90`), bunching/gapping rates, and on-time share.
- **Segment Speed (`/segments/`):** Mode and route filters, interactive OpenStreetMap `PointMap` (`>= 20` valid traversals, OpenStreetMap attribution), and slowest-segments table (`p50`, `p10` in `km/h`).
- **Data Coverage & Methodology (`/coverage/`):** Hourly `VehiclePositions` feed coverage heatmap (`90%` reporting floor), exclusion breakdowns, metric definitions, and LAMP validation summary.

## Preliminary Findings (21 of 28 Days, Local Snapshot: 2026-11-25 to 2026-12-15)

*Caveat: Computed from a 21-of-28-day local Mac mart snapshot (`2026-11-25` through `2026-12-15`, where `2026-12-15` is partial and overnight/early-morning hours have Mac sleep gaps; distinct from the 20 closed-day LAMP window ending `2026-12-14`). Will be refreshed after the 28-day collection window.*

1. **Bus bunching far exceeds rail:** Weighted across `21,473` valid headways in `3,819` reported route-direction-hours, buses record `8.39%` bunching and `15.83%` gapping (`15,691` valid headways), compared with `1.30%` bunching and `16.33%` gapping on light rail (`2,841` valid headways) and `0.07%` bunching and `10.06%` gapping on heavy-rail subway (`2,941` valid headways).
2. **High-volume bus corridors concentrate instability:** Among routes with `>= 300` valid headways in reported hours, Bus `16` (`16.08%`, `398` hw), `32` (`13.83%`, `788` hw), `66` (`13.71%`, `671` hw), and `1` (`11.96%`, `602` hw) show the highest bunching rates, while `Blue` (`0.00%`, `921` hw), `Mattapan` (`0.00%`, `741` hw), `Orange` (`0.08%`, `1,187` hw; `80.98%` on-time), `Red` (`0.12%`, `833` hw), and Bus `71` (`1.21%`, `495` hw; `70.50%` on-time) remain steady.
3. **PM peak congestion doubles bus bunching:** In `America/New_York` service hours, bus bunching rises from `4.81%` in late morning (`10` to `12`, `2,661` valid headways; `10.86%` gapping) and `4.47%` in the evening (`20` to `23`, `2,216` valid headways; `66.37%` on-time) to `10.99%` during the `14` to `17` school and PM peak (`7,186` valid headways; `18.68%` gapping, `53.45%` on-time).
4. **Systemwide schedule adherence stands at 56.62% on-time:** Over `437,300` valid adherence observations (`-60 s` to `+300 s` on-time band), `56.62%` (`247,578`) are on time, `25.86%` (`113,078`) late, and `17.53%` (`76,644`) early, with a median deviation of `+113.0 s` (`p90` `+602.0 s`). By mode, subway averages `64.86%` on-time (`64,100` obs), bus `57.92%` (`294,400` obs), and light rail `45.02%` (`78,800` obs; `36.72%` early, median `+22.0 s`).
5. **Surface street-running links crawl below 8 km/h:** Among segments with `>= 200` valid traversals, the slowest links are `Green-E` dir `0` Brigham Circle to Fenwood Rd (`131 m`, `386` obs, `6.42 km/h` `p50` / `4.83 km/h` `p10`), `Green-E` dir `0` Northeastern to MFA (`423 m`, `257` obs, `7.05 km/h` `p50`), Bus `66` dir `1` Huntington Ave opp Fenwood Rd to Tremont St @ Columbus Ave (`957 m`, `464` obs, `7.65 km/h` `p50` / `3.97 km/h` `p10`), and Bus `23` dir `0` Nubian to Warren St @ Dabney Pl (`629 m`, `468` obs, `8.06 km/h` `p50`); for fastest grade-separated comparison, `Orange` dir `0` Malden Center to Wellington (`2,812 m`, `674` obs) reaches `58.87 km/h` (`p10` `55.63 km/h`).

## Limitations & Known Warnings (as of 2026-12-15)

1. **Mac sleep gaps:** Collection runs on a personal Mac under `launchd` with `caffeinate -i`; closing the lid stops polling. On `2026-12-14` UTC, hours 00 to 17 recorded 0% to 37% coverage, while hours 20 to 21 reached `120/120` (100% silver) for `VehiclePositions` and `12/12` (100% silver) for `TripUpdates`.
2. **Orchestration Stage 1 cutover:** Dagster passed `7/7` shadow gates and now runs `silver_hourly_schedule` in production (`mbta-compact` unloaded); `static_daily_schedule` and `dbt_daily_schedule` remain `STOPPED` while `launchd` handles polling, static sync, and dry-run pruning.
3. **Dry-run retention:** `mbta-prune` runs daily in dry-run mode (`--apply` is not enabled yet).
4. **Known data-quality warnings:** The 20-day cold build reports `WARN=5`, including 91 backward crossings with `valid` status and 14 trip-start-date ambiguity reports across 11 vehicle/trip/date combinations in shadow validation.
5. **Phase 4 deployment and 28-day window pending:** LAMP validation, the Evidence dashboard, and the GitHub Pages OIDC workflow live on feature branches awaiting merge, Action SHA pinning, `terraform apply`, and Pages activation; Track D findings await the full 28-day window (`21` of `28` days collected).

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
