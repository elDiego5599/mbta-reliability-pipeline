# Trip vehicle ambiguity implementation plan

Status: Option A (diagnostic only) approved and implemented for the first
stage. No exclusion policy is approved. Tasks 2 and 3 are deferred behind the
decision gate; do not start them until the owner approves a policy.

**First-stage goal:** expose a trip/service-date selected-vehicle diagnostic on
`int_stop_crossings` and make it visible in the existing monotonic warning,
while keeping every crossing row, metric input and metric-eligible status
unchanged.

**Deferred goal (not approved):** propagate an orthogonal ambiguity flag to
facts and, if a policy is approved, exclude only otherwise-valid ambiguous
observations from metrics while retaining rows and counting marginal
exclusions.

**Design:** `../specs/2026-12-11-trip-vehicle-ambiguity-design.md`.

**Worktree:** `/Users/diegoangarita/gtfs-realtime-dagster-validation`, branch
`dagster-shadow-validation`, base `6673738`. Preserve all existing local edits,
including the edited warning test, untracked validation report, and `dbt/target`
symlink. Do not edit the main checkout. Do not use Git to change branches,
commit, rebase, or publish. Use `tgrep` for text searches.

## Global constraints

- Task 0 is resolved: the owner approved Option A, diagnostic only. This plan
  is not approval for Option B or any other metric exclusion.
- Implement one task at a time. Test before changing behavior. Keep each task's
  file list narrow and review its diff before starting the next task.
- Never write to production data, the production warehouse, launchd or Dagster
  instance. Do not activate schedules or run integrated production jobs.
- Use synthetic fixtures for unit/fixture verification. Shadow verification
  must use an isolated scratch warehouse and scratch artifact paths. Preserve
  retained artifacts; do not clean them up.
- Do not send raw production/shadow rows to external model prompts. Aggregates
  in the approved design may be documented.
- Keep all crossing and fact rows. Option A does not cap, rewrite or silently
  drop crossings and does not change statuses. Any future exclusion must use
  statuses, flags and counts after the gate.
- Commit or publish only after separate explicit authorization.

## Task 0: Resolve policy gate (resolved 2026-12-11)

**Files:** none.

**Decision:** the owner approved Option A, diagnostic only. No fact-level
ambiguity flag, exclusion status, marginal exclusion count or all-status
three-hour warning is approved. Option B remains deferred. The design records
this gate.

**Acceptance:** met. Only the diagnostic-only work in Task 1 is authorized.

## Task 1: Trip-level signal and diagnostic tests (implemented)

**Files:**

- Modify `dbt/models/intermediate/int_stop_crossings.sql`.
- Modify `dbt/models/intermediate/_intermediate.yml`.
- Modify `dbt/models/intermediate/_unit_tests.yml`.
- Modify `dbt/tests/assert_crossings_monotonic.sql`.
- Modify `dbt/tests/assert_adherence_within_3h.sql` to narrow the error test
  from all-status to `adherence_status = 'valid'`.
- Amend `docs/superpowers/specs/2026-12-11-trip-vehicle-ambiguity-design.md`
  and this plan.
- Update `docs/spec.md` and
  `docs/superpowers/specs/2026-11-25-dbt-intermediate-design.md` for the new
  columns.
- Update `docs/superpowers/specs/2026-11-26-dbt-marts-design.md` for the
  valid-only three-hour check.

Add `selected_vehicle_count` and `is_vehicle_ambiguous` to the final selected
crossing rows in `int_stop_crossings`. `selected_vehicle_count` is the count of
distinct non-null `vehicle__id` values among selected checkpoint crossings for
one (`service_date`, `trip_id`); `is_vehicle_ambiguous` is
`selected_vehicle_count > 1`. The count is computed after the existing
per-stop earliest-crossing selection and `checkpoint_id is not null` filter,
includes every `trip_source` (including `pattern_match`), and keeps service
dates separate. It is constant across a trip-date's selected crossing rows.
The existing `vehicle_count` remains the candidate count at one stop.

Keep the existing monotonic warning row set unchanged and enrich its output
only. Current output columns are `service_date`, `trip_id`, `trip_source`,
`stop_sequence`, current vehicle/method/uncertainty/quality/timestamp, the
running-maximum context, the immediately previous context, both vehicle-change
comparisons, and the new `selected_vehicle_count` / `is_vehicle_ambiguous`.
The filter remains `crossing_ts < prior_max_crossing.crossing_ts`. Do not add a
recurring group-level warning by default: the retained shadow snapshot has 208
mixed groups, so such a test would add 208 warning rows to every full run,
including groups with no monotonic crossing. The relation remains queryable;
adding a group-level warning requires a separate owner decision, independent
of approval for Option B.

**Fixture cases (implemented):**

- Existing `ut_stop_crossings`: one selected vehicle across multiple stops;
  three candidates at one stop but only one selected vehicle across the trip;
  singleton trip unchanged; existing selected rows, times and
  `vehicle_count` unchanged.
- New `ut_stop_crossings_vehicle_ambiguity`: different selected vehicles
  across stops; identical `trip_id` on two service dates; singleton trip-date
  group; `pattern_match` trip; constancy of the count and flag across every
  selected crossing of a trip-date.
- Existing monotonic warning cases (local, long-range-only, neither) remain in
  the existing warning SQL semantics; this task does not change the warning
  row set.

**Acceptance:** fixture assertions prove the signal's grain and distinguish
candidate count from selected trip vehicle count. `assert_adherence_within_3h`
returns only `adherence_status = 'valid'` rows with `abs(adherence_s) >
10800`, so high-uncertainty and clamped rows no longer fail that error test.
No fact or aggregate SQL, status, metric-eligibility or output changes; the
only filter change is the valid-only three-hour error test. Existing selected
crossings and the monotonic warning row count remain unchanged.

## Task 2: Propagate ambiguity through fact consumers (deferred, not approved)

**Decision gate:** do not start this task under Option A. It requires an
explicit owner decision after evidence review. Option A adds no fact-level
flags because no approved consumer needs them and they could invite
eligibility changes.

**Files if later approved:**

- Modify `dbt/models/marts/fct_schedule_adherence.sql`.
- Modify `dbt/models/marts/fct_headways.sql`.
- Modify `dbt/models/marts/fct_segment_speeds.sql`.
- Modify `dbt/models/marts/_marts.yml` and
  `dbt/models/marts/_unit_tests.yml`.

If approved, keep an orthogonal ambiguity flag and selected vehicle count in
each fact.
For headways, ambiguity is true if the current **or previous** trip is mixed;
when both endpoints are mixed, count the headway once. For adherence, use its
trip's signal. For segment speeds, use the trip's signal on every segment.
If Option B is approved, add `ambiguous_vehicle` as a primary status only when
the row would otherwise be valid; preserve existing clamped, uncertainty and
segment plausibility precedence. For segments, verify and preserve the current
exact order: clamped, high uncertainty, no distance, non-positive time,
implausible speed, then valid. Insert ambiguous after implausible speed and
before valid.

**Fixture cases:** current endpoint ambiguous; previous endpoint ambiguous;
both endpoints ambiguous; mixed trip with high uncertainty/clamped data; mixed
trip with an otherwise-valid segment; single-vehicle trip unchanged.

**Acceptance if later approved:** status and flag tests pass, statuses
partition rows without overlap, and source rows/keys remain unchanged. Do not
add these fact flags as part of Option A.

## Task 3: Count marginal exclusions in hourly reliability (deferred, not approved)

**Decision gate:** do not start this task under Option A. It depends on the
same explicit policy approval as Task 2.

**Files if later approved:**

- Modify `dbt/models/marts/agg_route_hour_reliability.sql`.
- Modify `dbt/models/marts/_marts.yml` and
  `dbt/models/marts/_unit_tests.yml`.
- Amend `docs/superpowers/specs/2026-11-26-dbt-marts-design.md`.

If Option B is approved, add distinct marginal counts for ambiguous adherence
and headway exclusions. Keep total counts inclusive of all fact rows. Compute
valid counts, on-time share, percentiles, bunching and gapping from valid rows
only. Existing high-uncertainty/clamped exclusions take precedence; ambiguous
counts count only additional rows excluded solely because of ambiguity. If
overlapping reason counts are requested, give them separate names and tests.

**Fixture cases:** ambiguous valid adherence row; ambiguous high-uncertainty
row remains high-uncertainty and is not included in the marginal ambiguity
count; ambiguous current/previous headway endpoints count once; excluded rows
leave totals intact and do not affect valid rates.

**Acceptance:** aggregate totals reconcile to fact counts; valid measures
exclude ambiguous rows only under approved Option B; new exclusion counts are
non-null and have the documented marginal semantics.

## Task 4: Three-hour adherence check semantics (resolved for Option A)

**Files:**

- Modify `dbt/tests/assert_adherence_within_3h.sql`: on `main` the error test
  covers every adherence row; this change narrows it to
  `adherence_status = 'valid'` with `abs(adherence_s) > 10800`.
- Update `docs/spec.md` and
  `docs/superpowers/specs/2026-11-26-dbt-marts-design.md` to describe the
  valid-only semantics.
- Do not create an all-status warning in this stage.

**Decision:** the approved Option A policy is a valid-only error test.
`high_uncertainty` and `clamped_report` rows no longer fail that error test.
An all-status warn-only test for `abs(adherence_s) > 10800` remains deferred
and unapproved. It would add recurring warning volume; its intended use and
severity need a separate owner decision.

**Acceptance:** `assert_adherence_within_3h` returns only
`adherence_status = 'valid'` rows with `abs(adherence_s) > 10800`, so
high-uncertainty and clamped rows do not fail the error test; docs agree, and
no other test filter or severity changes.

## Task 5: Verification and final review

**Files:** none for Option A unless a later policy requires the dated
validation report.

For Option A, run focused `dbt parse`, all dbt unit tests, and the documented
synthetic fixture build. Do not rebuild or write the production/shadow
warehouse. The first stage does not change metric outputs, so a before/after
shadow comparison is not required; preserve the existing retained artifacts
untouched.

**Acceptance:** unit and fixture checks pass; existing selected crossings,
metric statuses and aggregate values are unchanged; no production data,
warehouse, launchd or schedule is written or changed. Stop for review before
merge, publish, schedule activation, or production cutover.
