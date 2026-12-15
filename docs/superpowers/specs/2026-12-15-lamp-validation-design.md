# Design: MBTA LAMP Rapid Transit Headway Validation

Date: 2026-12-15
Status: Approved for execution

## 1. Goal

Validate our pipeline's rapid transit headway measurements (`fct_headways` and
`agg_route_hour_reliability`) against MBTA's official LAMP (Lightweight
Application for Measuring Performance) daily subway Parquet exports across our
closed service dates (`2026-11-25` through `2026-12-14`), testing the Spec
section 9 criterion: rapid transit daily headway p50 within 10 % per station.

## 2. Official Source and Join Rules

- **Source URL pattern:**
  `https://performancedata.mbta.com/lamp/subway-on-time-performance-v1/YYYY-MM-DD-subway-on-time-performance-v1.parquet`
- **Cache path:** Local gitignored cache under `data/cache/lamp/YYYY-MM-DD.parquet`.
- **Read-only marts constraint:** Never open or write `data/warehouse.duckdb`.
  Read Parquet marts from `data/marts/` using an in-memory DuckDB connection
  (`duckdb.connect(":memory:")`).
- **Join keys:**
  - `LAMP.parent_station = fct_headways.station_id` (`place-*` station IDs)
  - `CAST(LAMP.direction_id AS INT) = fct_headways.direction_id`
  - `LAMP.route_id = fct_headways.route_id`
- **Headway column rule:**
  - `Green-B`, `Green-C`, `Green-D`, `Green-E` (`route_id LIKE 'Green-%'`) use
    `LAMP.headway_branch_seconds` (so shared trunk stations such as Arlington and
    Boylston measure consecutive trains of that branch rather than all Green Line
    branches combined).
  - `Red`, `Blue`, `Orange`, and `Mattapan` use `LAMP.headway_trunk_seconds`
    (so `Red` combines Ashmont and Braintree trains at Downtown Crossing and
    South Station, matching `fct_headways` grouping by `route_id = 'Red'`).

## 3. Two-Tier Comparison Methodology

Our 21-day local archive includes partial-day Mac sleep gaps and
`crossing_uncertainty_s > 90` exclusions (`headway_status != 'valid'`), which
can shift an unconditional daily median if only part of the day was captured.
We therefore evaluate two tiers:

1. **Tier 1 (Spec section 9 daily station check):**
   - Grain: `(service_date, route_id, direction_id, station_id)` across all
     valid rows (`headway_status = 'valid'`) in `fct_headways` and non-null
     headway values in LAMP.
   - Statistic: `quantile_disc(..., 0.5)` on both sides.
   - Thresholds: minimum `n >= 20` valid headways on both sides; groups below 20
     are classified `insufficient_sample`, groups with `lamp_p50 <= 0` are
     classified `invalid_baseline`, and remaining groups pass when
     `abs(our_p50 / lamp_p50 - 1.0) <= 0.10` (`pass` vs `fail`).
2. **Tier 2 (Coverage-controlled and method-equivalence diagnostics):**
   - **Tier 2a (Matched reported hours):** Restrict both `fct_headways`
     (`headway_status = 'valid'`) and LAMP events to UTC hours
     (`hour_start_ts`) where `agg_route_hour_reliability.headway_status = 'reported'`
     for `(service_date, route_id, direction_id, hour_start_ts)`, using LAMP
     event UTC hour derived from `COALESCE(stop_timestamp, move_timestamp)`
     (verified as Unix epoch seconds). Recompute daily station `quantile_disc(0.5)`
     with the same `n >= 20` and `<= 0.10` rules.
   - **Tier 2b (Matched trips):** Inner-join valid `fct_headways` to LAMP on
     `(service_date, route_id, direction_id, station_id, trip_id)` and report
     matched count, `our_p50`, `lamp_p50`, relative difference, median absolute
     difference (seconds), and p90 absolute difference (seconds). This separates
     crossing-vs-departure definition differences from sampling coverage bias.

## 4. Scope Boundary and Licence Obligations

- **Out of scope for this cut:** MBTA Open Data Portal monthly archives and bus
  arrival/departure event exports are excluded from this validation script and
  documented as a separate follow-up if needed.
- **MassDOT licence:** Any validation report credits MassDOT, uses no MBTA or
  MassDOT logos, states the project is unofficial, and documents metric limits
  (including sleep gaps and crossing vs departure definitions).
