# Trip vehicle ambiguity in derived metrics

Status: Option A (diagnostic only) approved and implemented as the first
stage. No metric exclusion policy is approved. Option B and the fact-level,
policy-dependent tasks below remain gated on a separate evidence review and
explicit owner decision.

Date: 2026-12-11

Amends:

- `2026-11-25-dbt-intermediate-design.md`
- `2026-11-26-dbt-marts-design.md`

## Approved first-stage scope

The owner approved Option A only: expose a trip/service-date diagnostic on
`int_stop_crossings` and keep every existing crossing row, selection filter,
metric input, status, headway, adherence and segment-speed calculation
unchanged. This stage does not propagate the diagnostic to facts, does not add
an exclusion status, and does not change metric eligibility. Option B and
candidate-path re-selection remain future decisions behind the gate described
below.

## Problem

`int_stop_crossings` chooses one vehicle crossing per trip and checkpoint
stop. Its `vehicle_count` describes how many vehicles were candidates at that
one stop. It does not say whether the chosen crossings for a whole trip came
from one vehicle. Downstream facts can therefore combine crossings from
different vehicles under one (`service_date`, `trip_id`) and treat the
combined observations as one coherent trip.

The warning-only `assert_crossings_monotonic` detects backwards crossings,
but monotonicity is a symptom check. Its enriched output compares a crossing
with both the previous sequence and the previous running maximum. Shadow
evidence shows why the distinction matters: all 93 warning rows changed
vehicle relative to the running-maximum crossing, while only 25 changed
vehicle relative to the immediately previous sequence.

The approved first stage exposes the mixed-selected-vehicle condition in the
intermediate relation without changing how downstream metrics treat it. A
later decision may choose whether and how to exclude those groups. Neither
stage establishes that a feed assignment is wrong. A vehicle change can also
reflect a valid operational handoff, and the retained data does not provide a
ground truth to tell those cases apart.

## Existing behavior

- `int_stop_crossings` keeps the earliest estimated crossing per
  (`service_date`, `trip_id`, `stop_sequence`), tie-broken by `vehicle__id`.
  `vehicle_count` is candidate count at that stop.
- `fct_schedule_adherence` includes `trip_source = 'scheduled'` crossings.
  Its status describes measurement quality: `clamped_report`,
  `high_uncertainty`, or `valid`.
- `fct_headways` orders measure-point crossings across trips. Each headway
  uses a current crossing and the preceding trip's crossing. Its status also
  describes endpoint measurement quality.
- `fct_segment_speeds` joins adjacent checkpoint crossings for a trip and
  assigns `segment_status` based on measurement quality, distance, travel
  time, and speed plausibility.
- `agg_route_hour_reliability` calculates adherence rates from rows whose
  `adherence_status` is `valid`; headway statistics likewise use valid
  headways. It exposes total and valid counts for these metrics, and reason
  counts for headway clamped and uncertainty exclusions, but no
  ambiguity-specific count.
- On `main`, `assert_adherence_within_3h` checks every adherence row
  (`abs(adherence_s) > 10800`). This branch changes that error test to check
  only `adherence_status = 'valid'`, as approved; `docs/spec.md` and the marts
  design describe the valid-only policy. High-uncertainty and clamped rows no
  longer fail this error test. An all-status gross-outlier warning is a
  separate, unapproved decision.

## Shadow evidence and its limits

The following measurements are from the retained 15-day shadow warehouse only
(2026-11-25 through 2026-12-09). They are estimates of this sample, not
production expectations or a service-wide error rate.

- 594,441 selected crossings form 101,558 trip-date groups.
- 208 groups contain selected crossings from more than one distinct vehicle;
  they contain 3,464 crossings (about 0.58% of all selected crossings). All
  208 groups currently have `trip_source = 'scheduled'`.
- Their adherence rows comprise 2,792 `valid`, 659 `high_uncertainty`, and 13
  `clamped_report` rows. A whole-group exclusion would make those 2,792
  otherwise-valid adherence rows ineligible.
- 326 headway rows have at least one endpoint from one of those groups: 216
  are currently `valid`, 110 are `high_uncertainty`.
- 3,175 segment rows belong to those groups: 2,360 are currently `valid`,
  759 `high_uncertainty`, 24 `clamped_report`, 18 `non_positive_time`, and 14
  `implausible_speed`.
- The 93 monotonic warnings span 25 trip-date groups and nine routes. There
  are no running-maximum reversals when selected crossings are partitioned
  again by vehicle. These facts support mixed-vehicle selection as a strong
  explanation for the warnings, but do not prove which vehicle assignment is
  correct.
- In the enriched warning output, the 25 local reversals and 68 long-range
  reversals are disjoint under the definitions below. All 93 are different
  from the vehicle that supplied the running maximum.
- For Green-D trip `77658253` on 2026-11-29, both `G-10096` and `G-10126`
  appear in TripUpdates with the same trip/date/start time. The selected
  sequence-110 crossing from `G-10096` is interpolated at 18:50:13 with 831
  seconds uncertainty; sequence 130 from `G-10126` is a stopped crossing at
  17:37:54 with 61 seconds uncertainty. This is evidence of duplicate source
  assignment, not ground truth about which assignment is wrong.
- In the Green-D direction-0 18:00 adherence aggregate, whole-trip exclusion
  would change the valid count from 72 to 60 and the on-time share from 36.1%
  to 41.7%. This hour has `low_coverage`; `headway_status` governs headway
  reporting and does not suppress the adherence share.

The retained shadow warehouse contains staging inputs (vehicle positions, trip
updates and static GTFS), the intermediate models and the marts, not only
selected crossings. It does not retain alternate candidate-selection outputs
or a ground-truth assignment. Candidate reports can be inspected, but the
snapshot cannot by itself prove what a different selection rule would have
chosen or simulate the effect of a dominant-vehicle re-selection rule. The
snapshot also contains 25,653 selected `pattern_match` crossings in 3,277
trip-date groups; the diagnostic therefore covers them, although none of the
208 mixed groups in this sample is `pattern_match`.

## Approved first-stage identity signal

`int_stop_crossings` now carries two diagnostic columns:

```text
selected_vehicle_count =
    count(distinct vehicle__id) over (partition by service_date, trip_id)
is_vehicle_ambiguous = selected_vehicle_count > 1
```

Rows counted are the final selected checkpoint crossings emitted by
`int_stop_crossings`, after the existing per-stop earliest-crossing selection
and `checkpoint_id is not null` filter. All `trip_source` values are included,
so `scheduled` and `pattern_match` trips receive the same diagnostic. Service
date is part of the partition key, so the same `trip_id` on two dates is two
groups. `vehicle__id` is non-null at the report input, so every selected group
has a count of at least one. The count is trip-level and constant across that
trip-date's selected crossing rows.

This is distinct from the existing `vehicle_count`, which is the candidate
count at one stop before selection. A stop can have `vehicle_count > 1` while
the whole trip has `selected_vehicle_count = 1` because only one candidate won
a crossing. The diagnostic records only that selected crossings for a
trip-date came from multiple vehicles. It does not establish that the source
assignment is wrong, that a vehicle handoff was legitimate, or which vehicle is
correct.

Propagation to `fct_schedule_adherence`, `fct_headways`,
`fct_segment_speeds` or `agg_route_hour_reliability` is not part of Option A.
No fact-level ambiguity column is added, because no approved diagnostic
consumer needs it and adding one would invite eligibility changes before the
decision gate. Any later propagation or exclusion must use the gate in
"Decisions still open".

The existing `assert_crossings_monotonic` warning now also reports
`trip_source`, `selected_vehicle_count` and `is_vehicle_ambiguous` for each
warning row. It still returns exactly the same warning rows; it does not filter
or change any model output. The monotonic warning labels use the immediately
previous crossing and the prior running maximum, which may be different rows:

```text
is_local_reversal = current_crossing_ts < previous_crossing_ts
is_long_range_reversal = current_crossing_ts >= previous_crossing_ts
                        and current_crossing_ts < prior_max_crossing_ts
```

These definitions are disjoint. Because the warning row is already known to
be below the prior maximum, exactly one case is true: a current value below
the immediate predecessor is local; otherwise it is below an older maximum
but not below the immediate predecessor. If the running maximum is supplied
by the immediate predecessor, a long-range-only reversal cannot occur. The
warning SQL exposes both contexts and the vehicle-change comparisons; it does
not add separate `is_local_reversal` / `is_long_range_reversal` output
columns.

## Policy alternatives

Option A, diagnostic only (approved and implemented): keep current metric
eligibility and expose the selected vehicle count and ambiguity flag in the
intermediate relation. The existing `assert_crossings_monotonic` warning also
reports both predecessor contexts, vehicle comparisons and the new diagnostic.
No separate group-level warning is added by default. This avoids changing
metrics while gathering evidence. Its risk is that questionable rows remain
eligible, and mixed-vehicle groups with no monotonic crossing do not appear in
the warning output. Those groups remain queryable through the relation.

Option B, exclude whole mixed-selected-vehicle trip groups: mark otherwise
measurement-valid rows as `ambiguous_vehicle`; exclude those rows from valid
adherence, headway and segment metrics; retain facts and count exclusions.
This is conservative and easy to explain, but may exclude legitimate
handoffs or one stray bad assignment across an otherwise coherent trip.

Option C, dominant selected vehicle: keep crossings for one vehicle only when
its share exceeds an explicit threshold; otherwise mark the group ambiguous.
This can preserve rows in trips with a clear majority vehicle, but the
threshold is heuristic. Filtering current winners is not equivalent to
re-running candidate selection and can retain an incorrect majority.

Option D, re-select a coherent candidate path: choose a trajectory across
candidate vehicles using a reviewed objective involving chronology and
measurement uncertainty. This could preserve more observations and reason
over the full trip, but requires retaining or recomputing candidates and
validating the objective. Current stored winners cannot evaluate it.

The shadow snapshot contains 208 mixed-selected-vehicle trip-date groups. A
separate `assert_trip_crossings_multiple_vehicles` warning would therefore
emit 208 warning rows on every full test run against that snapshot, including
groups with no monotonic crossing. This makes the condition easy to notice in
logs, but adds repeated volume and can obscure less frequent, actionable
warnings. Keep the group count and flag queryable for Option A; add the
recurring group-level warning only after an owner explicitly approves its
operational noise and intended use. This warning decision is independent of
the Option B exclusion decision.

Recommendation status: the owner approved **Option A, diagnostic only** for
the first stage, and it is implemented. Option B remains the leading candidate
for a later containment policy but is not approved. Do not implement B, C or D
until a separate evidence review and explicit owner decision. Treat C and D as
later investigations rather than silent fallback rules.

## Deferred Option B semantics (not implemented)

The rules in this section are retained for a future decision. They are not
part of Option A and must not be implemented without explicit approval.
Statuses would remain primary, mutually exclusive reason labels. The
ambiguity flag is orthogonal and records overlap even when another status
takes precedence.

- Schedule adherence: preserve `clamped_report`, then `high_uncertainty`;
  otherwise use `ambiguous_vehicle` when the selected trip group is mixed;
  otherwise `valid`.
- Headway: preserve `clamped_report` when either endpoint is clamped, then
  `high_uncertainty` when either endpoint exceeds the uncertainty limit;
  otherwise use `ambiguous_vehicle` when either endpoint trip is mixed;
  otherwise `valid`.
- Segment speed: preserve the current exact precedence: `clamped_report`,
  `high_uncertainty`, `no_distance`, `non_positive_time`,
  `implausible_speed`, then `valid`. If approved, insert
  `ambiguous_vehicle` after `implausible_speed` and before `valid`.

With this ordering, `ambiguous_vehicle` means ambiguity is the additional
reason an otherwise-eligible row is excluded. A high-uncertainty or clamped
row from an ambiguous trip keeps its existing primary status, while its
orthogonal `is_vehicle_ambiguous` flag remains true. This avoids double
counting exclusions and avoids hiding measurement-quality information.

At the hourly aggregate:

- `adherence_count` and `headway_count` continue to count all fact rows.
- `valid_adherence_count`, `valid_headway_count`, on-time share, percentiles,
  bunching and gapping use only `valid` rows, therefore excluding
  `ambiguous_vehicle` rows under Option B.
- Add separate `excluded_ambiguous_adherence_count` and
  `excluded_ambiguous_headway_count`. Each is a marginal count of rows whose
  primary status is `ambiguous_vehicle`, not a count of every row whose
  orthogonal ambiguity flag is true. It must not overlap the existing
  clamped/uncertainty primary-status counts.
- The facts retain `is_vehicle_ambiguous`, allowing consumers to count
  overlap with high-uncertainty/clamped statuses separately if needed. Do not
  label marginal exclusion counts as total ambiguous observations.
- Segment facts retain `segment_status` plus the ambiguity flag. There is no
  segment aggregate in this scope; no row is deleted.

If the owner prefers overlapping reason counts, add distinct names and
acceptance criteria for them. Do not overload the marginal exclusion counts.

## Three-hour adherence checks

The base `main` behavior is an error test over every adherence row:
`assert_adherence_within_3h` returns rows where `abs(adherence_s) > 10800`
regardless of status. This branch changes the approved Option A error test to
return only rows where `adherence_status = 'valid'` and
`abs(adherence_s) > 10800`. As a result, `high_uncertainty` and
`clamped_report` rows no longer fail this error test and do not block the
build on their adherence magnitude. `docs/spec.md` and the marts design
describe this valid-only semantics.

An additional warn-only test across **all** statuses is not part of Option A.
It would add recurring warning volume, and no owner has approved its intended
use or severity. If wanted later, it should include `adherence_status`, the
trip key, route and adherence value so gross outliers such as the Route 111
shadow row remain visible without restoring a build-blocking failure.

## Decisions still open

- Metric policy: Option A diagnostic only is approved and implemented. Option
  B (whole selected mixed-vehicle trip group) remains a deferred proposal;
  owner approval is required before changing eligibility or status enums.
- Scope: no fact consumer carries the diagnostic in the first stage. If a
  later policy is approved, decide whether adherence, headways and segment
  speeds all carry it.
- Selected vehicle definition: confirmed for the first stage as distinct
  selected winners in `int_stop_crossings`, grouped by `service_date` and
  `trip_id`, including `pattern_match` trips. Revisit if source or route
  identity later requires another key.
- Status precedence (Option B): existing measurement and physical statuses
  first, then marginal `ambiguous_vehicle`, then `valid`. Confirm primary
  status versus orthogonal flag before implementation.
- Exclusion counts (Option B): marginal `excluded_ambiguous_*_count`; overlap
  remains available through a fact flag. Confirm whether overlapping totals
  are also required.
- Outlier test: this branch changes the error test from all-status to
  valid-only; an all-status warning remains deferred and unapproved.
- Group-level mixed-vehicle warning: not included in Option A by default.
  Confirm explicitly if a recurring warning with 208 rows per snapshot is
  wanted; the relation remains queryable without it.
- Dominant vehicle: defer and do not use a threshold in the first policy.
  Revisit only with candidate-level shadow comparison.
- Production readiness: no cutover, schedule activation or launchd changes.
  This proposal does not cover operational cutover.
