# MBTA Reliability Pipeline

A batch data pipeline that measures how reliably Boston's buses and trains
run, built on the MBTA's public GTFS Realtime feed and static GTFS schedule.

It answers questions like: how long is the real gap between buses on a route at
8 am, how often do they arrive bunched together, how fast is each segment, and
how far from schedule does a trip run.

**Status:** phase 3, orchestration. Ingestion (phase 1) and the dbt models on
DuckDB (phase 2) are complete. The poller, hourly compaction, static GTFS sync,
and dry-run bronze retention run unattended on a Mac under `launchd`; Dagster
assets and schedules are implemented and undergoing shadow validation before
cutover. The Evidence dashboard (phase 4) comes next.

## What runs today

| Command | What it does |
|---|---|
| `mbta-poller` (`launchd`) | Fetches vehicle positions (every 30 s), trip updates (every 300 s) and alerts (every 60 s, ETag) into zstd bronze files, one `fetch_log` row per attempt |
| `mbta-compact` (`launchd`) | Turns one UTC hour of bronze snapshots into one deduplicated Parquet file per feed in silver, byte-identical on re-run |
| `mbta-static` (`launchd`) | Downloads the static GTFS zip when it changes and stores each version as Parquet |
| `mbta-prune` (`launchd`, dry run) | Checks bronze hours older than 14 days against silver metadata; dry run unless `--apply` |
| `mbta-status` (`make status`) | Read-only report of last fetches, today's UTC bronze coverage, and disk usage |
| `dbt build` (`make dbt-build`, `make dbt-fixture`) | Builds staging, intermediate, and mart models plus data-quality tests in DuckDB |

## Quick start

Requires Python 3.12 and [uv](https://docs.astral.sh/uv/).

```bash
uv sync
uv run pytest
uv run mbta-poller --data-dir data
```

`make status` prints the last fetch per feed, today's bronze coverage per
hour against the expected count, and disk use. To run everything unattended,
see [Operations](docs/operations.md).

`make dbt-build` builds and tests the dbt models in `dbt/` against `data/`
into `data/warehouse.duckdb`. Set `MBTA_DATA_DIR` and `MBTA_WAREHOUSE` to
read or write elsewhere. Running dbt directly needs an absolute
`MBTA_DATA_DIR`; otherwise the views only work from `dbt/`.

`make dbt-fixture` runs the same full build without real data, as CI does.
`tests/dbt_fixture.py` writes one synthetic service day (static GTFS, silver
Parquet and a fetch log) into a temporary directory with the pipeline's own
writers. `dbt build --vars '{fixture_build: true}'` enables named
per-mart checks (`fixture_dim_routes_has_row`, `fixture_dim_stops_has_row`,
`fixture_fct_headways_has_valid_row`, `fixture_fct_schedule_adherence_has_valid_row`,
`fixture_fct_segment_speeds_has_valid_row`, and
`fixture_agg_route_hour_reliability_has_reported_row`) plus
`assert_fixture_known_values.sql`, which checks the designed delay, adjacent
headways, reduced coverage, and on-time share. The unit tests alone need no data:

```bash
cd dbt && MBTA_DATA_DIR=/nonexistent MBTA_WAREHOUSE=/tmp/unit.duckdb DBT_PROFILES_DIR=. uv run dbt test --select "test_type:unit"
```

## Stack

Python poller, Parquet data lake, DuckDB, dbt, Dagster, and an Evidence
dashboard built as a static site from the DuckDB marts. Every choice is explained in an
[architecture decision record](docs/adr/).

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
