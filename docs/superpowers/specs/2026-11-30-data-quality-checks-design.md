# Data quality checks: design

Status: revised after review, 2026-11-30

## Intent

Spec 9 lists seven data quality signals. Today only `make status` shows two of
them by hand, and `dbt build` checks model invariants, not the health of the
inputs. This design turns checks 1 to 6 into executable checks with explicit
windows, thresholds and severity, so a bad ingestion day is visible instead of
silently producing thin or wrong marts. Check 7 (agreement with MBTA) needs the
LAMP comparison and stays in phase 4.

The checks judge the data that feeds the marts. They do not mutate models and
they do not delete or rewrite existing marts. A failing check means "do not
publish this result", not "the pipeline is broken".

## Goals

- One executable check per row of spec 9, except the LAMP comparison.
- Same checks in CI and on the real data, with no special cases that hide a
  real failure.
- Deterministic behaviour on the synthetic fixture and on historical data.
- Thresholds and windows in dbt vars, not hard coded in SQL.
- A failing check names the feed, partition and value that failed.
- Freshness is checked against the wall clock, everything else against a
  timestamp taken from the data.
- Each non-trivial check is proven to pass and to fail at its boundary.

## Non-goals

- Installing Dagster or wiring asset checks. That is the next step and will
  consume these checks.
- Alerting, paging or a dashboard for check history.
- The LAMP agreement check (phase 4).
- Fixing the current polling gaps. The checks exist to show them.
- Changing silver retention, compaction or the mart logic.

## Constraints

- dbt-core 1.12.7, dbt-duckdb 1.11.1, DuckDB 2.0.1, Python 3.12.
- The CI fixture is one service day (2026-11-25, America/New_York) and about
  two hours of realtime data. Its newest fetch attempt is 2026-11-25T13:59:30Z.
- `data/` and `~/gtfs-realtime/data` hold real data. Implementers never read
  them and no real rows are sent to an external model. Aggregates measured
  locally may appear in docs.
- English, no emojis. In prose: no em dashes, middle dots, double hyphens or
  guillemets.
- dbt severity is not the same as Dagster blocking. This design fixes both
  separately.

## Facts measured on the real data (2026-11-30, read-only scratch warehouse)

- `fetch_log` covers 2026-11-25 to 2026-11-30. Vehicle positions have 4,307
  attempts. Overnight hours have 1 to 6 attempts instead of 120, consistent
  with the Mac sleeping. Hour 15:00 UTC on 2026-11-30 had 83 of 120.
- Vehicle position coverage over the last 24 closed hours: 23 of 24 hours
  below 90 percent, median 2.5 percent.
- Trip match on the latest service date, excluding `ADDED`: 3,823 scheduled
  trips, 0 unmatched. Including `ADDED`, the earlier count was 88 unmatched
  out of 3,911, or 2.25 percent.
- Crossing uncertainty p90 over the last 24 closed hours: 2,123 seconds.
  The full 2026-11-25 day, with the best polling, still had p90 100 seconds.
- The newest successful vehicle position fetch was 27 seconds old when
  measured, so freshness passes at that moment.
- On the fixture: crossing uncertainty p90 is 30 seconds, hour coverage is
  118 of 120 in the affected hour, stale share is 0, trip match is 12 of 12,
  and the vehicle position table has 340 rows.

## Clocks and windows

There are two data clocks, and they must not be confused:

```
attempt_now  = max(attempt_at) from stg_fetch_log
observed_now = latest service date with scheduled observed trips
```

A trip is scheduled-observed when `trip__trip_id` and `trip__start_date` are
not null and `trip__schedule_relationship` is not `ADDED`. `observed_now` is
the maximum service date over those rows. `int_stop_crossings` only contains
trips matched to static, so observed scheduled trips without crossings are a
real gap, not a population mismatch.

- Operational checks use `attempt_now`: coverage, stale share and row volume.
  A failed attempt still moves operational time forward, because time passed
  and the next closed hour should be judged. A poller that stops producing
  attempts does not move the window; freshness is what fails in that case.
- Observation checks use `observed_now`: trip match and crossing uncertainty.
  They judge the newest service day that actually has scheduled vehicle
  positions. `ADDED` trips do not define that date and do not count as
  observable.
- Freshness uses the wall clock, because its question is "is the feed being
  fetched now", not "is the newest historical row healthy".
- `closed_hour_start = floor(attempt_now / 3600) * 3600`.
- Rolling window for hourly checks: the 24 closed hours ending at
  `closed_hour_start`. An hour is included when
  `closed_hour_start - 86400 <= hour_start < closed_hour_start`.
- Latest service date: `max(service_date)` observed in vehicle positions,
  with a null `service_date` ignored.
- Row volume needs the same hour 7 days earlier. With less than 7 days of
  data it skips that hour. It starts judging on 2026-12-02 or later.

## Empty inputs and skips

Silence must not look healthy. Each check states what happens when its input
is missing:

| Check | Empty or missing input | Result |
|---|---|---|
| Freshness | no successful vehicle position fetch | fail |
| Coverage | no fetch rows in the 24 hour window | fail, one row per feed |
| Stale share | no fetch rows on the latest date | fail |
| Row volume | no row 7 days earlier | skip that hour |
| Row volume | prior row exists, current row missing | fail with current count 0 |
| Trip match | no scheduled observed trips | fail |
| Trip match | no active static version for that date | fail, rate 0 |
| Uncertainty | scheduled observed trips but no crossings | fail |
| Uncertainty | no scheduled observed trips | skip, because trip match already fails |

A dbt test cannot emit a separate "skip" status. "Skip" therefore means the
test returns no rows, and the design names the condition explicitly so a
missing input cannot hide behind an empty result.

## Checks

| ID | Spec 9 row | Source | Window | Fails when | dbt severity |
|---|---|---|---|---|---|
| 1 | Feed freshness | `fetch_log` | now | vehicle positions with no fresh success in 300 s | runtime error |
| 2 | Coverage | `int_feed_coverage` | 24 closed hours | any feed-hour below 0.9 | warn |
| 3 | Stale snapshots | `stg_fetch_log` | latest date | stale share above 0.05 | warn |
| 4 | Row volume | silver sources | 24 closed hours | current hour outside 0.6 to 1.4 of the same hour 7 days earlier | warn |
| 5 | Trip match rate | `stg_vehicle_positions`, static | latest service date | match rate below 0.95 | error |
| 6 | Crossing uncertainty | `int_stop_crossings` | latest service date | p90 above 45 s | warn |
| 7 | Agreement with MBTA | marts vs LAMP | daily | p50 differs by more than 10 percent | phase 4 |

### 1. Feed freshness

- Scope is vehicle positions, the feed every mart depends on. Trip updates and
  alerts are not consumed by marts yet; they get checks when they are.
- Take the newest attempt whose outcome is `written`, `duplicate` or
  `unchanged` and whose `stale` is not true.
- Fail when `now - newest_success > var('feed_freshness_s')`, 300 seconds.
  Exactly 300 seconds is healthy; 301 is stale.
- Fail with "never" when there is no successful attempt in the log.
- Implemented in Python, not dbt, because the wall clock must not be frozen
  into a historical build. The function takes `now` as an argument so tests
  can inject it.
- Dagster reports this as a non-blocking warning asset check. It is an
  operational signal, not proof that the silver data used by a batch build is
  complete. `mbta-status --check` still exits 1 on failure, and `make status`
  keeps its current read-only behaviour.

### 2. Coverage

- Aggregate `int_feed_coverage` per feed and UTC hour:
  `sum(fresh_successes) / sum(expected_polls)`, capped at 1.
- Include the 24 closed hours before `closed_hour_start`.
- Fail one row per feed and hour below `var('min_hour_coverage')`, which is
  already 0.9. The row carries `feed`, `hour_start_ts`, `coverage` and the
  counts.
- If `int_feed_coverage` has no rows in the window, return one failure row per
  feed with a null hour and zero counts, so a missing log cannot pass.
- The check is intentionally red after a sleeping Mac. That is the signal the
  architecture asks for, not noise to tune away.
- Fixture boundary: `attempt_now` is 13:59:30Z, so `closed_hour_start` is
  13:00Z and the window ends before 13:00Z. Only the 12:00Z hour is judged;
  the 13:00Z hour is open. The fixture passes on that hour.

### 3. Stale share

- Use the latest `snapshot_date` present in `stg_fetch_log`. A partial current
  day is still a valid sample; freshness covers a stopped poller.
- Denominator: all attempts on that date, per feed. Numerator: attempts with
  `coalesce(stale, false)`.
- Fail when the share is above `var('max_stale_share')`, 0.05. One row per
  feed with the date, attempts, stale count and share.
- If no attempts exist on the latest date, fail rather than pass.

### 4. Row volume

- Count rows per feed and UTC hour from the three silver sources, read
  directly and not through staging: staging deduplicates vehicle positions
  and collapses alert versions, so its row counts are not silver volume.
- Build a spine of every feed and every closed hour in the 24 hour window, so
  a missing current hour cannot disappear from the result.
- Compare with the same feed and hour `var('volume_lookback_days')` earlier,
  7 by default. Skip the hour when the earlier count is null or zero.
- Fail when the ratio is below `1 - var('max_volume_deviation')` or above
  `1 + var('max_volume_deviation')`, with 0.4 as the default. A missing
  current hour is ratio 0 and fails when the earlier hour exists.
- Filter the hive `date` column to the current and prior calendar weeks, so
  DuckDB can prune silver files.
- The fixture gains one vehicle position hour exactly 7 days before the
  current window, written through the normal writers. That gives the check a
  prior count to compare and lets the mutation test prove the failure path.
  The extra rows use a service date 7 days earlier and a route that is not in
  the static fixture, so they stay outside the latest service date, trip match,
  crossings and the service-date warning, and do not change the mart known
  values.
- One row per feed, hour and both counts.

### 5. Trip match rate

- Observed trips: distinct (`service_date`, `trip_id`) from
  `stg_vehicle_positions`, using `trip__start_date` and `trip__trip_id`.
  Exclude `trip__schedule_relationship = 'ADDED'`, because those trips are
  not expected in static by definition. Keep `SCHEDULED` and null.
- Rows with a null `trip__start_date` or null `trip__trip_id` are not
  matchable and are excluded. They are also outside the spec's "realtime trip
  ids" definition. If null trip ids become common, that is a separate finding.
- Match against `stg_static__trips` for the active version on that service
  date, from `int_static_active_version`.
- Use `observed_now` as the latest service date. Fail when the unmatched share
  is above `1 - var('min_trip_match_rate')`, with 0.95 as the default. One row
  with the date, totals and share.
- Fail when there are no scheduled observed trips. This is an error, not a
  warning: a collapse here means the crossings and every mart built from them
  are missing trips.

### 6. Crossing uncertainty

- Use `int_stop_crossings` on `observed_now`.
- Compute `quantile_disc(crossing_uncertainty_s, 0.9)` over all crossings,
  including clamped reports and both directions. The spec threshold is about
  the feed, not a selected subset.
- Fail when p90 is above `var('max_crossing_uncertainty_p90_s')`, 45. One row
  with the date, crossing count and p90.
- If there are scheduled observed trips on that date but no crossings, fail.
  If there are none, skip; trip match already fails.
- Warning, not error: marts already exclude crossings above 90 seconds per
  crossing, and a high p90 means fewer usable crossings, not incorrect ones.

### 7. Agreement with MBTA

Deferred to phase 4. It needs LAMP data, a stable comparison point and the
public dashboard. The design will come with the Evidence work.

## Vars

Add to `dbt/dbt_project.yml`:

```
quality_window_hours: 24
max_stale_share: 0.05
volume_lookback_days: 7
max_volume_deviation: 0.4
min_trip_match_rate: 0.95
max_crossing_uncertainty_p90_s: 45
```

`min_hour_coverage` already exists at 0.9. The Python freshness check keeps
`300` as a module constant, because it does not read dbt vars; a dbt var
nothing reads would be a trap.

## Severity and blocking

- dbt tests: `error` for trip match, `warn` for coverage, stale share, row
  volume and uncertainty. A dbt error stops the dbt build; a warning marks it
  and lets it finish. Publication blocking is separate and lives in Dagster.
- Current real data will therefore show about 23 coverage warnings and one
  uncertainty warning on a normal build. That is expected while the Mac
  sleeps overnight; it is not a reason to relax the thresholds.
- Dagster: trip match uses error severity and blocks downstream assets when it
  fails. Freshness, coverage, stale share, row volume and uncertainty use
  warning severity and remain visible without blocking marts. Freshness only
  measures the latest successful poll; any future gate for incomplete silver
  data must check silver completeness directly. The dbt integration derives
  each dbt check's blocking behavior from its dbt severity.
- A failing blocking check prevents downstream assets for that run from
  running. It does not delete or rewrite existing marts.

## Testing

- The fixture build runs checks 2 to 6 and must stay at WARN=0. Check 1 is a
  Python test with an injected clock.
- A committed mutation harness runs after the fixture build in CI. It copies
  the generated fixture tree and warehouse to a scratch directory, mutates one
  input per case, and runs only the selected singular test against the copy.
  It accepts `MBTA_DATA_DIR` and `MBTA_WAREHOUSE`, refuses a path outside the
  system temp directory or `.briefs/`, and never writes to the source fixture.
- Boundaries are the nearest representable values, not decimal literals the
  fixture cannot hold. Each case states the counts it uses:
  - freshness: 300 s pass, 301 s fail, stale flag on the newest success, a
    newer failure that must not hide an older success, no log, no success;
  - coverage: 108 of 120 in the judged hour pass at exactly 0.9, 107 of 120
    fail; the open hour is excluded; no window rows fail;
  - stale share: the fixture passes with zero stale; a synthetic day with 20
    attempts and 1 stale passes at exactly 0.05, and 2 stale fails; a latest
    date with no attempts for a feed fails;
  - trip match: 1 unmatched of 12 fails at the default 0.95; the same data
    with 0 unmatched passes; `ADDED` and null keys are excluded; a dropped
    static trip fails; no scheduled observed trips fails. The fixture has only
    12 trips, so the exact 0.95 point is not representable without synthetic
    static rows and is not tested;
  - uncertainty: every latest-date crossing at 45 passes, at 46 fails; no
    crossings with observed trips fails; no observed trips returns no rows;
  - row volume: ratio 1 passes on the fixture; a synthetic prior hour of 100
    silver rows against a current hour of 60 passes at exactly 0.6, and 59
    fails; 140 against 100 passes at exactly 1.4, and 141 fails; a missing
    current hour fails; a missing prior hour skips; a failed attempt after the
    last success advances the clock, closes the next hour and makes its
    coverage failure visible.
- The harness runs the tests against a copied warehouse. It rebuilds only
  `stg_fetch_log` in the copy when a case changes the fetch log, because that
  view stores its absolute source path at build time. It does not rebuild the
  other models or repeat the fixture build.
- The known-value fixture test keeps its current role: it checks mart values,
  not ingestion health.

## Open questions

- The 45 second p90 threshold fails on the best real day (100 seconds).
  Keep it as the spec says and treat the warning as a finding for phase 4, or
  revise the spec threshold after checking whether it assumed only crossings
  bounded by consecutive reports. This design keeps 45 and does not tune it to
  current data.
- The Mac sleeps overnight despite `caffeinate -i`. The coverage check will
  report it every day until the runtime is fixed or moved to the VM. No check
  change is proposed here.
- Dagster's dbt integration must preserve dbt test severity when creating
  asset checks. The graph test verifies that only the error-level trip-match
  test blocks downstream assets.

## Risks

- Coverage and uncertainty are red on the current data. Anyone reading a
  green build must still look at warnings.
- Row volume cannot be validated on the real data before 2026-12-02. The
  prior-week fixture is what proves the logic before then.
- A partial latest service date can make trip match noisy; the observed rate
  has at least 5 percent margin on the real data, but a day with a static
  publication problem will fail as intended.
