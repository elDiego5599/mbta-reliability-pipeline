# Operations

## What runs

Two pipeline `launchd` agents and two Dagster `launchd` agents run the pipeline:

- `io.github.eldiego5599.mbta.poller`: always running with `KeepAlive`, restarts after 30 seconds, and runs once when loaded. It is wrapped in `caffeinate -i`.
- `io.github.eldiego5599.mbta.prune`: runs daily at 04:30 local time, and runs once when loaded. It is a dry run for now; see Bronze retention.
- `io.github.eldiego5599.mbta.dagster-daemon`: always running with `KeepAlive`, executing `silver_hourly_schedule` (`:05` UTC), `static_daily_schedule` (`04:00` `America/Bogota`), and `dbt_daily_schedule` (`04:40` `America/Bogota`).
- `io.github.eldiego5599.mbta.dagster-webserver`: always running with `KeepAlive`, serving the local UI at `http://127.0.0.1:3000`.

The legacy `io.github.eldiego5599.mbta.compact` and `io.github.eldiego5599.mbta.static` `launchd` agents are retired after the Phase 3 Dagster cutover. Their templates remain in `ops/launchd/` for rollback only via `ops/launchd/install.sh --include-legacy`.

Logs are at `data/logs/poller.log`, `data/logs/prune.log`, `.dagster/logs/dagster-daemon.log`, and `.dagster/logs/dagster-webserver.log`. Each prune run starts with a `run at <UTC time>` line, so a quiet run still shows the agent is alive.

## Logs

The poller writes one JSON object per line: a `start` event, one `fetch` event per `fetch_log` row (with the same fields; `retry` at WARNING, `failed` and `invalid` at ERROR), and an `error` event with the traceback in `exc` for an unexpected exception. httpx request lines are not logged. Compact and static keep their text lines.

Each log rotates itself once it passes 10 MB: `<job>.log` becomes `<job>.log.1`, older files move up to `.5`, and the oldest is dropped, so each job keeps about 60 MB. The poller checks after every line; compact, static and prune check at the start of each run. If a rotation fails, the job writes one `log_rotation_failed` line and keeps writing to its current file until it restarts.

```bash
tail -f data/logs/poller.log | jq -c 'select(.level != "INFO")'
```

## Operating rule

The checkout where the agents are installed stays on `main`. Do branch work in git worktrees:

```bash
git worktree add ../<dir> <branch>
```

A dedicated runtime checkout is a later improvement.

## Dagster static shadow

The static Dagster schedule remains stopped by default. A manual shadow
materialization writes under `.dagster/static-shadow-data` unless
`MBTA_DATA_DIR` points to a separate shadow directory. The asset refuses to
write anywhere inside the production `data/` directory used by `launchd`.
`launchd` remains the only production writer until cutover is approved
separately.

## Isolated Dagster shadow validation

Do not run an end-to-end shadow materialization until every destination below
resolves under one disposable scratch root outside the checkout and production
`data/`. Copy required input files into that root; never give a shadow asset a
writable production data path.

| Surface | Effective path |
|---|---|
| Static asset output and dbt source inputs | `MBTA_DATA_DIR`, set to the scratch data directory |
| Silver assets and the freshness check | `MBTA_DAGSTER_DATA_DIR`, set to that same scratch data directory |
| dbt warehouse | Absolute `MBTA_WAREHOUSE` path in the scratch root |
| Dagster run, event and compute logs | Explicit local Dagster instance storage in the scratch root; set `DAGSTER_HOME` there when using the CLI |
| dbt invocation artifacts and logs | `DBT_TARGET_PATH` scratch directory; dagster-dbt creates a separate invocation subdirectory beneath it and sets `DBT_LOG_PATH` to that invocation directory |

Before each run, resolve and print all paths, then assert that data, warehouse,
Dagster storage and dbt artifact paths are outside the production `data/` tree.
Copy `ops/dagster/dagster.yaml` into `$DAGSTER_HOME/dagster.yaml` before
starting `dagster-daemon` or `dagster-webserver` so `QueuedRunCoordinator`
concurrency limits apply.
Run explicit jobs or asset selections only. Do not start a daemon or enable any
schedule. Do not change or stop the launchd agents.

Use the following measurements to evaluate repeatability and recovery:

- Materialize one closed UTC silver partition twice. For each feed, compare the
  Parquet SHA-256, row count, schema and `mbta.bronze_header_ts` metadata across
  runs, and against the production file as a read-only reference.
- Materialize static GTFS twice. Confirm the same stored zip SHA-256 and
  `feed_version` set, with no duplicate version directory. A `304` may update
  `last_checked_at`; that timestamp is expected to change and is not an
  idempotency failure.
- Run the complete dbt asset job twice against the scratch inputs and warehouse.
  Require both runs to succeed with no errors, then compare dbt test outcomes
  and row counts for every produced relation. Do not compare DuckDB file bytes.
- Exercise recovery only in scratch: save a copied bronze input, replace that
  copy with invalid bytes, and materialize its silver asset expecting failure.
  Confirm no partial output or `.tmp-*` file remains. Restore the copied input,
  rerun the asset, and require its output hash and metadata to match the clean
  baseline. Never corrupt or remove a production file.

Keep all Dagster schedules stopped and `launchd` as the only production writer
until the owner reviews the recorded paths and results and separately approves
any cutover.

## Dagster orchestration

### Startup, environment, metadata, and logs

- Install or reload the Dagster `launchd` agents with `bash ops/launchd/install-dagster.sh`. By default it runs in `--mode shadow`, writing to `.dagster/shadow-data` and `.dagster/dbt-shadow/warehouse.duckdb`. Pass `--mode production` only at cutover to target `data/` and `data/warehouse.duckdb`.
- Uninstall the Dagster agents with `bash ops/launchd/uninstall-dagster.sh`. This leaves `data/`, `.dagster/`, and the Phase 1 `launchd` agents untouched.
- Instance metadata lives in `DAGSTER_HOME` (`@REPO@/.dagster/home`, populated from `ops/dagster/dagster.yaml`, which enforces `QueuedRunCoordinator` concurrency limits). dbt artifacts are written under `DBT_TARGET_PATH` (`@REPO@/.dagster/dbt-target`).
- Both `dagster-daemon` and `dagster-webserver` run under `launchd` (`KeepAlive`, `ThrottleInterval` 30 seconds), log to `.dagster/logs/dagster-daemon.log` and `.dagster/logs/dagster-webserver.log`, and serve the local UI at `http://127.0.0.1:3000`.
- `dbt_daily_job` exports `data/marts` (including `marts_manifest.json`) automatically via the `exported_marts` asset after `marts_assets`. To enable unattended S3 publishing in production, set `MBTA_S3_MARTS_URI=s3://<bucket>/marts` with dedicated non-interactive least-privilege IAM credentials (never human SSO). Shadow runs reject `MBTA_S3_MARTS_URI`.
- Check daemon health with:

```bash
DAGSTER_HOME="$PWD/.dagster/home" uv run dagster-daemon liveness-check
```

### Schedule recovery and explicit backfill

- Dagster schedules (`silver_hourly_schedule` at `:05` UTC, `static_daily_schedule` at `04:00` `America/Bogota`, and `dbt_daily_schedule` at `04:40` `America/Bogota`) evaluate the current or latest tick after a daemon restart or Mac sleep and do not automatically backfill older skipped UTC hours.
- Backfill missed `silver` hours explicitly:

```bash
DAGSTER_HOME="$PWD/.dagster/home" uv run dagster job backfill \
  -m mbta_reliability.orchestration.definitions \
  -j silver_hourly_job \
  --from YYYY-MM-DD-HH --to YYYY-MM-DD-HH --noprompt
```

- Operator visibility commands (run with `DAGSTER_HOME="$PWD/.dagster/home"`):
  - `uv run dagster run list --limit 20`
  - `uv run dagster schedule list -m mbta_reliability.orchestration.definitions`
  - `uv run dagster schedule logs -m mbta_reliability.orchestration.definitions silver_hourly_schedule`
  - Inspect `.dagster/logs/dagster-daemon.log` for daemon and scheduler events.

### Staged cutover (`silver -> static -> dbt`)

Invariants across all cutover stages: `poller` stays in `launchd`, `prune` stays in `launchd` dry-run mode (no `--apply`), and all 3 Dagster schedules start `STOPPED`. Before enabling each Dagster stage, confirm there is no in-flight `launchd` writer, and wait 24 hours between stages:

1. **Stage 1 (Silver)**: Confirm no `mbta-compact` process is running, unload and remove `io.github.eldiego5599.mbta.compact`, refresh `dbt/target/manifest.json` without temporary paths (`dbt parse`), install with `bash ops/launchd/install-dagster.sh --mode production` (schedules remain `STOPPED`), and start the silver schedule:

```bash
DAGSTER_HOME="$PWD/.dagster/home" uv run dagster schedule start \
  -m mbta_reliability.orchestration.definitions silver_hourly_schedule
```

2. **Stage 2 (Static)**: Unload and remove `io.github.eldiego5599.mbta.static`, confirm no `mbta-static` process is running, and start the static schedule:

```bash
DAGSTER_HOME="$PWD/.dagster/home" uv run dagster schedule start \
  -m mbta_reliability.orchestration.definitions static_daily_schedule
```

3. **Stage 3 (dbt)**: Confirm no open DuckDB writer (`lsof data/warehouse.duckdb`), start the dbt schedule, and observe the first `04:40` local run:

```bash
DAGSTER_HOME="$PWD/.dagster/home" uv run dagster schedule start \
  -m mbta_reliability.orchestration.definitions dbt_daily_schedule
```

### Rollback (`silver`, `static`, `dbt`)

- **Silver**: Run `dagster schedule stop` on `silver_hourly_schedule`, confirm no `STARTED` runs remain, re-render and bootstrap `io.github.eldiego5599.mbta.compact`, run `uv run mbta-compact --data-dir data --pending`, and verify `data/logs/compact.log` and `make status` on the next `:10` tick.
- **Static**: Run `dagster schedule stop` on `static_daily_schedule`, confirm no `STARTED` runs remain, re-bootstrap `io.github.eldiego5599.mbta.static`, run `uv run mbta-static --data-dir data`, and inspect `data/logs/static.log`.
- **dbt**: Run `dagster schedule stop` on `dbt_daily_schedule`, confirm no `STARTED` runs remain and `lsof data/warehouse.duckdb` is clear, then run `make dbt-build`.

## Install

```bash
uv sync
ops/launchd/install.sh
```

Rerun the install script after editing a template. By default `ops/launchd/install.sh` manages only `poller` and `prune`; pass `--include-legacy` only when rolling back `compact` and `static` to `launchd`.

## Check

```bash
launchctl print gui/$(id -u)/io.github.eldiego5599.mbta.poller
launchctl list | grep mbta
tail -f data/logs/poller.log
```

For a one-screen summary, run from the repository root:

```bash
make status
```

It runs `uv run mbta-status --data-dir data`; set `DATA_DIR=/path/to/data` to point it elsewhere. It only reads the data directory and prints three sections:

- **Last fetch** per feed from the two most recent days of `data/fetch_log`: time (UTC), age and outcome (`written`, `duplicate`, `unchanged`, `failed`, `invalid` or `retry`), with `stale` appended when the snapshot header was older than 120 s.
- **Coverage** for today in UTC: bronze snapshots per feed and hour against the expected count (120 for vehicle positions, 12 for trip updates). Alerts are ETag gated, so they show a count only. Closed hours say whether the silver file exists; the current hour is marked `open`. Leading hours with no snapshots collapse into one `none` line.
- **Disk** used by `bronze`, `silver`, `static` and `logs`, counted as `du` does, and the free space on the data disk.

Example:

```
Last fetch (now 2026-11-25T16:37:14Z)
VehiclePositions  2026-11-25T16:37:00Z  13s ago       written
TripUpdates       2026-11-25T16:35:00Z  2m 13s ago    written
Alerts            2026-11-25T16:37:00Z  13s ago       written

Coverage 2026-11-25 (UTC), bronze snapshots per hour against expected
hour  VehiclePositions      TripUpdates           Alerts (ETag gated)
00-14 none
15    109/120 91% silver    12/12 100% silver     56 silver
16    76/120 open           8/12 open             34 open

Disk (data)
bronze    14.9 MiB
silver     2.1 MiB
static    57.7 MiB
logs      56.0 KiB
free      60.0 GiB
```

The raw rows are in the latest file under `data/fetch_log`.

For a read-only freshness check, run `uv run mbta-status --check --data-dir data`.
It prints one
`VehiclePositions` line with the successful fetch age and `fresh` or `stale`,
or `never fetched` when there is no successful row. A successful fetch is fresh
for five minutes: 300 seconds passes and 301 seconds fails. The command exits
0 when fresh and 1 when stale or never fetched. This check only reads
`fetch_log`; it does not write or modify the data directory.

## Update the code

```bash
git pull && uv sync
launchctl kill SIGTERM gui/$(id -u)/io.github.eldiego5599.mbta.poller
launchctl kickstart -k gui/$(id -u)/io.github.eldiego5599.mbta.dagster-daemon
launchctl kickstart -k gui/$(id -u)/io.github.eldiego5599.mbta.dagster-webserver
```

`KeepAlive` restarts the poller with the new code after the 30 second throttle. Restart both Dagster agents because they load definitions at process startup and otherwise keep running stale code after `git pull`.

`mbta-prune` picks up the new code on its next daily run.

## Run a job now

```bash
launchctl kickstart gui/$(id -u)/io.github.eldiego5599.mbta.prune
```

Trigger `silver_hourly_job`, `static_daily_job`, and `dbt_daily_job` from the local Dagster UI at `http://127.0.0.1:3000` or with `DAGSTER_HOME="$PWD/.dagster/home" uv run dagster job execute -m mbta_reliability.orchestration.definitions -j <job_name>`.

## Compaction details

`--pending` compacts every closed hour that has bronze and no silver, oldest first. Hours whose directory holds no snapshot files, such as only `.tmp-` leftovers, are skipped. A failed hour is retried every hour and shows in `compact.log`.

It never recompacts an hour that already has silver. A late snapshot only enters silver after a manual run for that hour, given in UTC:

```bash
uv run mbta-compact --data-dir data --hour YYYY-MM-DDTHH
```

A manual `--hour` run at the same time as the agent can write the same hour twice. This is harmless because writes are atomic.

## Bronze retention

`mbta-prune` keeps bronze for 14 days. A snapshot is deleted only when its UTC hour ended more than 14 days ago and the silver file of that hour lists its `header_ts` in the `mbta.bronze_header_ts` metadata. The rules are in [ADR 0008](adr/0008-bronze-retention.md).

- Silver exists but misses snapshots (a late file, or silver written before the list existed): the hour is recompacted, checked again, then deleted. A failed recompaction keeps the whole hour.
- No silver: the hour is kept. Compaction is the compact agent's job.
- `.tmp-*` files, unknown files and symlinks are left in place and reported with `left:`. Their hour directory stays until they are removed by hand.
- Empty hour and date directories are removed.
- Exit code 1 means an old hour was kept because it could not be proved compacted; it shows as `kept:` in the log.

Log lines, one per eligible hour:

```text
run at 2026-12-10T09:30:00Z
dry run; nothing is deleted
2026-11-25T14 VehiclePositions would delete 120 files
2026-11-25T14 TripUpdates would recompact: 1 files not in silver
2026-11-25T14 Alerts kept: no silver
```

With `--apply` the lines read `deleted N files` and `recompacted: N files`.

### Dry run first

The agent runs without `--apply`, so it only reports. Hours became eligible
starting 2026-12-09 (14 days after collection began), and `prune` intentionally
remains in dry-run mode through phase 3 cutover. Read `data/logs/prune.log` and
check that every `would delete` hour has silver, that `kept:` and `left:` lines
are understood, and that no hour younger than 14 days is listed. To try it by hand:

```bash
uv run mbta-prune --data-dir data
```

Switching deletion on is a separate small change: add `--apply` to `ProgramArguments` in `ops/launchd/prune.plist.template`, update `test_prune_plist_is_a_dry_run` in `tests/test_launchd.py`, merge, then rerun `ops/launchd/install.sh`.

## Sleep

`caffeinate -i` stops idle sleep on AC and on battery while the poller runs. The display still sleeps.

Closing the lid, choosing Sleep from the menu, and critically low battery still sleep the Mac. Nothing is fetched while asleep. Gaps stay in `fetch_log` and are never filled.

On wake, the poller resumes its grid and the next compaction catches up.

## Uninstall

```bash
ops/launchd/uninstall.sh
```

Data is kept.
