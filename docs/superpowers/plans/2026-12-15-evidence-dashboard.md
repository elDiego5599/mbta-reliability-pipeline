# Evidence Dashboard Implementation Plan (Track B)

## Scope

Implement Track B in `/Users/diegoangarita/gtfs-realtime-dashboard` (branch `feat/evidence-dashboard`) without touching production `/Users/diegoangarita/gtfs-realtime`, `data/warehouse.duckdb`, or `launchd`/Dagster services.

## Task 1: Scaffold `dashboard/` and Build-Time DuckDB Data Layer

- Add Evidence build/cache ignores (`dashboard/node_modules/`, `dashboard/.evidence/`, `dashboard/build/`, `dashboard/.marts/`) to `.gitignore`.
- Initialize `dashboard/package.json` with pinned `@evidence-dev/evidence`, `@evidence-dev/core-components`, and `@evidence-dev/duckdb`, plus `npm install` lockfile `dashboard/package-lock.json`.
- Configure `dashboard/evidence.config.yaml` with `deployment.basePath: /mbta-reliability-pipeline` and `dashboard/sources/mbta/connection.yaml` with DuckDB `filename: ":memory:"`.
- Write `dashboard/scripts/check_marts.mjs` to validate all six Parquet files via `MBTA_MARTS_DIR` or `../data/marts` and create/refresh `dashboard/.marts`.
- Write the 8 SQL source models (`manifest.sql`, `network_daily.sql`, `route_summary.sql`, `route_hour_profile.sql`, `route_daily_trend.sql`, `segment_speeds.sql`, `coverage_hourly.sql`, `exclusions_summary.sql`).
- Verify `MBTA_MARTS_DIR=/Users/diegoangarita/gtfs-realtime/data/marts npm run sources` exits 0 and report row counts for all 8 tables.
- Commit locally as `feat: scaffold Evidence dashboard and build-time DuckDB mart sources`.

## Task 2: Implement Boston Transit Styling and 4 Dashboard Pages

- Add layout and CSS styling in `dashboard/pages/+layout.svelte` and `dashboard/app.css` implementing the Boston Transit Operations Desk design system (`IBM Plex Sans`, `IBM Plex Mono`, `#F8F9FA` canvas, crisp card borders, tabular figures, dynamic `Data through` header, MassDOT attribution and unofficial disclaimer footer, zero logos/emojis).
- Implement all 4 pages:
  - `dashboard/pages/index.md`
  - `dashboard/pages/routes/index.md`
  - `dashboard/pages/segments/index.md`
  - `dashboard/pages/coverage/index.md`
- Run `MBTA_MARTS_DIR=/Users/diegoangarita/gtfs-realtime/data/marts npm run sources && npm run build`.
- Confirm `dashboard/build/.nojekyll` exists, total build footprint is compact (under 25 MB), and zero Parquet files leaked into `dashboard/build/`.
- Verify subpath serving by mounting `dashboard/build` under a temporary `/mbta-reliability-pipeline` prefix, curling all 4 routes for HTTP 200 and expected content/assets, and cleaning up the temporary mount.
- Commit locally as `feat: build Evidence dashboard pages and custom transit styling`.

## Task 3: Final Repository Verification

- Run `uv run pytest`, `uv run ruff check`, and `uv run ruff format --check` in `/Users/diegoangarita/gtfs-realtime-dashboard`.
- Confirm clean `git status` in both `/Users/diegoangarita/gtfs-realtime` and `/Users/diegoangarita/gtfs-realtime-dashboard`.
