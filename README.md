# MBTA Reliability Pipeline

A batch data pipeline by Diego Angarita that measures how reliably Boston's
buses and trains run, built as a solo portfolio project on the MBTA's public
GTFS Realtime feed and static GTFS schedule. It answers how long riders wait
between buses on a route at 8 am, how often vehicles bunch, how fast each
segment runs, and how far trips drift from schedule.

**Status:** Phase 3, orchestration. Ingestion (Phase 1) and the dbt models on
DuckDB (Phase 2) are complete; `launchd` runs polling, compaction, static sync,
and dry-run pruning on a Mac. Dagster assets and schedules passed `7/7` shadow
gates with schedules `STOPPED` pre-cutover; the Phase 4 Evidence dashboard is pending.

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
| `mbta-compact` (`launchd`) | Turns one UTC hour of bronze snapshots into one deduplicated Parquet file per feed in silver, byte-identical on re-run |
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

## Limitations & Known Warnings (as of 2026-12-14)

1. **Mac sleep gaps:** Collection runs on a personal Mac under `launchd` with `caffeinate -i`; closing the lid stops polling. On `2026-12-14` UTC, hours 00 to 17 recorded 0% to 37% coverage, while hours 20 to 21 reached `120/120` (100% silver) for `VehiclePositions` and `12/12` (100% silver) for `TripUpdates`.
2. **Orchestration pre-cutover:** Dagster assets and schedules passed `7/7` isolated shadow-validation gates, but schedules remain `STOPPED`; `launchd` is the only production writer.
3. **Dry-run retention:** `mbta-prune` runs daily in dry-run mode (`--apply` is not enabled yet).
4. **Known data-quality warnings:** The 20-day cold build reports `WARN=5`, including 91 backward crossings with `valid` status and 14 trip-start-date ambiguity reports across 11 vehicle/trip/date combinations in shadow validation.
5. **Dashboard pending:** The Evidence static site (Phase 4) is not built yet.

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
