# Data quality checks implementation plan

> **For agentic workers:** implement one task at a time, in order. Each task
> has its own brief and its own fresh Copilot run. Do not continue a previous
> Copilot session.

**Goal:** implement spec 9 checks 1 to 6 as executable checks, with thresholds
in vars, deterministic CI behaviour, and a mutation test that proves each
check can fail.

**Architecture:** Singular dbt tests read the existing staging, intermediate
and silver sources. They use `max(attempt_at)` as the operational clock and
`max(service_date)` as the observation clock. Feed freshness is a Python
function in `status.py` with an injected clock, exposed through
`mbta-status --check`, because it must use the wall clock. No model changes.

**Tech Stack:** dbt-core 1.12.7, dbt-duckdb 1.11.1, DuckDB 2.0.1, Python
3.12, uv, pytest.

**Spec:** `docs/superpowers/specs/2026-11-30-data-quality-checks-design.md`.

## Global Constraints

- Never read `data/` or `~/gtfs-realtime/data`. They hold real data. Use only
  the synthetic fixture under `.briefs/`.
- No real rows in briefs, logs, commits or external model prompts. Aggregates
  already in the design are allowed.
- Work only inside this worktree. Do not use git. Do not edit files outside
  the task's list.
- English only, no emojis. In prose: no em dashes, middle dots, double
  hyphens or guillemets.
- dbt vars are the only place for thresholds and windows. Do not hard code a
  threshold in a test.
- dbt test naming follows the existing `assert_*.sql` files. A test returns
  rows only when it fails. Warnings use `{{ config(severity = 'warn') }}`.
- Severity: trip match is `error`; coverage, stale share, row volume and
  uncertainty are `warn`; freshness is a runtime exit code.
- Test commands, from `dbt/`:
  - unit tests:
    `MBTA_DATA_DIR=/nonexistent MBTA_WAREHOUSE=../.briefs/ut.duckdb DBT_PROFILES_DIR=. uv run dbt test --select "test_type:unit"`
  - parse: same env, `uv run dbt parse`
- Fixture command, from the worktree root:
  `rm -rf .briefs/fixture-check && uv run python tests/dbt_fixture.py .briefs/fixture-check`
  then, from `dbt/`:
  `MBTA_DATA_DIR="$PWD/../.briefs/fixture-check" MBTA_WAREHOUSE="$PWD/../.briefs/fixture-check/wh.duckdb" DBT_PROFILES_DIR=. uv run dbt build --vars '{fixture_build: true}'`
- Do not add dbt packages, Python dependencies, or a new CLI command.
- Keep the existing fixture known values and all existing tests passing.

## Review Focus

1. A missing input must not look healthy. Coverage with no rows, stale share
   with no date rows, and trip match with no observed trips must return a
   failure row.
2. The 24 closed hour window excludes the open hour. The fixture clock is
   13:59:30Z, so only the 12:00Z hour is judged.
3. Row volume builds a spine before joining counts, so a missing current hour
   cannot disappear. It filters the hive `date` column so DuckDB prunes files.
4. Trip match excludes `ADDED` and null keys, matches against the active static
   version, and fails with no observed trips.
5. Uncertainty skips only when there are no observed trips; observed trips
   with no crossings fail.
6. Side by side boundaries: 0.900 versus 0.899, 0.05 versus 0.050001, 0.95
   versus 0.949, 45 versus 46, 300 versus 301, 0.6 and 1.4 versus just
   outside.

## Execution protocol

- Briefs live in `.briefs/task-NN.md`, logs in `.briefs/logs/`. Both are
  git-excluded.
- Implementer: one fresh Copilot CLI run per task, from the worktree root:
  `perl -e 'alarm shift; exec @ARGV' 1800 copilot -p "Read .briefs/task-NN.md and do exactly what it says." --model auto --allow-all-tools --deny-tool 'shell(git)' --no-color </dev/null > .briefs/logs/task-NN-run-1.log 2>&1`
- Write the brief in its own command, not a heredoc next to copilot.
- After each run: read the diff, run the task's verification, and commit only
  the task's files. If a run is wrong, write the findings into the brief and
  start a new run. After two bad runs, the executor finishes the task.
- Commit messages: imperative, brief, formal English, no Co-Authored-By.
- After all tasks: full fixture build, real-data build in a scratch warehouse,
  mutation suite, ruff, pytest, whole-branch review, PR.

---

### Task 1: Coverage and stale-share tests

**Files:**
- Modify: `dbt/dbt_project.yml` (vars only)
- Create: `dbt/tests/assert_feed_coverage.sql`
- Create: `dbt/tests/assert_stale_share.sql`

**Vars to add:**
- `quality_window_hours: 24`
- `max_stale_share: 0.05`
- `volume_lookback_days: 7`
- `max_volume_deviation: 0.4`
- `min_trip_match_rate: 0.95`
- `max_crossing_uncertainty_p90_s: 45`
- Do not add `feed_freshness_s`: nothing in dbt reads it. The Python check
  keeps its 300 second constant.

**Coverage test behaviour:**
- `attempt_now = max(attempt_at)` from `stg_fetch_log`.
- `closed_hour_start = floor(attempt_now / 3600) * 3600`.
- Aggregate `int_feed_coverage` per feed and hour over the
  `quality_window_hours` closed hours before `closed_hour_start`.
- Use `sum(fresh_successes) / sum(expected_polls)`, capped at 1, and fail rows
  below `min_hour_coverage`.
- If no rows exist in the window, return one failure row per feed with a null
  hour and zero counts. The feed list comes from `poll_interval_s`.
- Warning severity.
- The fixture must pass: only the 12:00Z hour is judged, and it is complete.

**Stale test behaviour:**
- Latest `snapshot_date` in `stg_fetch_log`.
- Per feed on that date: all attempts, stale count with
  `coalesce(stale, false)`, and the share.
- Fail above `max_stale_share`; exactly 0.05 passes.
- If the date has no rows, return one failure row per feed.
- Warning severity.

**Verification:**
- Fixture build has zero warnings from these two tests.
- Mutation on a scratch fixture warehouse: set the judged hour to 108 of 120
  fresh successes, expect the coverage test to pass at exactly 0.9; set 107,
  expect fail. Mark 1 fetch attempt stale on the latest date, expect pass;
  20 expect fail. A synthetic 20 attempt day with 1 stale passes at exactly
  0.05; 2 stale fails.
- `uv run ruff check`, `uv run ruff format --check`, `uv run pytest`.

---

### Task 2: Trip match and crossing uncertainty tests

**Files:**
- Create: `dbt/tests/assert_trip_match_rate.sql`
- Create: `dbt/tests/assert_crossing_uncertainty_p90.sql`

**Trip match behaviour:**
- `observed_now` is the latest service date among scheduled observed trips:
  non-null `trip__start_date` and `trip__trip_id`, `trip__schedule_relationship`
  not `ADDED`.
- Distinct (`service_date`, `trip_id`) on that date.
- Match with `stg_static__trips` for the active version on that date.
- Fail above `1 - min_trip_match_rate`; exactly 0.95 passes.
- Fail with a null date and zero trips when no scheduled observed trips exist.
- Error severity.

**Uncertainty behaviour:**
- Same `observed_now` definition.
- `quantile_disc(crossing_uncertainty_s, 0.9)` over `int_stop_crossings` for
  that date.
- Fail above `max_crossing_uncertainty_p90_s`; exactly 45 passes.
- Fail when scheduled observed trips exist but there are zero crossings.
- No rows when there are no scheduled observed trips.
- Warning severity.

**Verification:**
- Fixture: trip match 12 of 12, uncertainty p90 30, no warnings.
- Mutation: delete one static fixture trip, expect trip match fail; an `ADDED`
  and a null-key observed row are excluded and keep it passing; delete all
  latest-date crossings, expect uncertainty fail; set every latest-date
  crossing uncertainty to 45, expect pass; 46, expect fail; delete all vehicle
  positions, expect uncertainty to skip.
- Ruff, format, pytest.

---

### Task 3: Row volume test and prior-week fixture hour

**Files:**
- Create: `dbt/tests/assert_silver_row_volume.sql`
- Modify: `tests/dbt_fixture.py` (add one prior-week vehicle position hour)
- Modify: `tests/test_dbt_fixture.py` only if the generator interface changes

**Test behaviour:**
- Spine: every feed from `poll_interval_s` and every closed hour in
  `quality_window_hours`.
- Count rows per feed and UTC hour from the three `silver` sources directly,
  not from staging, using `header_ts`.
- Filter the source hive `date` column to the current and prior calendar
  weeks.
- Compare with the same feed and hour `volume_lookback_days` earlier.
- No prior row: skip.
- Prior row exists and current row missing: current count 0 and fail.
- Fail outside `[1 - max_volume_deviation, 1 + max_volume_deviation]`.
- One row per feed, hour, current count and prior count.
- Warning severity.

**Fixture change:**
- Generate vehicle position snapshots for the hour 7 days before the 12:00Z
  fixture hour, using the normal `write_snapshot` and `compact_hour` writers.
- Use a service date and trip start times 7 days earlier, and a route id that
  is not in the static fixture, so the prior rows do not enter the latest
  service date, trip match, crossings, or the service-date warning.
- Do not write fetch log rows for the prior hour.
- Keep the fixture deterministic, free of real data, and under one extra
  second.

**Verification:**
- Fixture build passes all existing nodes plus the new test, at WARN=0.
- The prior-week fixture hour is compared and the ratio is 1.
- Mutation: synthetic hours of 60 current over 100 prior pass at exactly 0.6;
  59 fails. 140 over 100 passes at exactly 1.4; 141 fails. Remove current
  hour vehicle position rows, expect fail; remove the prior week, expect skip.
  Add a failed attempt after the last success, keep the judged hour below 0.9,
  and expect coverage to fail because the clock advanced.
- Ruff, format, pytest.

---

### Task 4: Feed freshness in the status command

**Files:**
- Modify: `src/mbta_reliability/status.py`
- Modify: `tests/test_status.py`
- Modify: `docs/operations.md` (one paragraph on `--check`)

**Behaviour:**
- Add a read-only freshness check for `VehiclePositions`.
- Newest successful attempt: outcome in `written`, `duplicate`, `unchanged`,
  and `stale` not true.
- Fail when `now - newest_success > feed_freshness_s` (300 seconds).
  Exactly 300 passes; 301 fails. No successful attempt fails.
- `mbta-status --check` prints one line for `VehiclePositions` with its age,
  marks it stale, and exits 1 when it is stale or missing. Without `--check`,
  output is unchanged.
- Read the fetch log directly; do not add a dependency or a new command.

**Verification:**
- Pytest cases: 300, 301, stale newest success, older success hidden behind
  a newer failure, no log, no success.
- CLI tests for exit 0 and 1.
- Ruff, format, pytest.

---

### Task 5: Mutation harness and CI step

**Files:**
- Create: `tests/dbt_quality_checks.py`
- Modify: `.github/workflows/ci.yml` (one step after the fixture build)

**Harness behaviour:**
- Run after the fixture build, using `MBTA_DATA_DIR` and `MBTA_WAREHOUSE`.
- Refuse to run unless the data directory resolves under the system temp
  directory or `.briefs/`.
- Copy the fixture tree and warehouse once per case; never write to the source
  fixture. Run only the selected singular test against the copy. Rebuild only
  `stg_fetch_log` in the copy when the case changes the fetch log, because the
  view stores its absolute source path at build time.
- Cover every boundary in the Review Focus section and the skip conditions,
  using the counts written in the design's testing section.
- Run each case with `dbt test --warn-error --no-partial-parse`, so a warning
  test that returns rows exits non zero and the source path is re-read from
  the environment, not a cached manifest.
- Keep the whole harness under 60 seconds and print one line per case.
- No new Python dependency. `duckdb` is already installed through dbt-duckdb.

**Verification:**
- Harness passes on the fixture.
- CI step runs green and the job stays under 60 seconds.
- A deliberately broken mutation expectation makes the harness fail.

---

### Task 6: Final verification and PR

**Files:**
- Modify: `docs/spec.md` only if a threshold or window needs clarification
- Create: `.briefs/pr-body.md`
- No model changes

**Steps:**
- Fixture build: 333 plus the new checks, WARN=0.
- Real data in a scratch warehouse: record PASS, WARN and the check rows.
  Expect coverage and uncertainty warnings; do not tune them away.
- Ruff and pytest.
- Whole-branch review, then PR with the design, plan, checks, fixture change,
  freshness command and CI evidence.
