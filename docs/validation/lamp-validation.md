# MBTA LAMP rapid transit headway validation

Phase 4 check: compare rapid transit daily headway p50 from our local DuckDB
marts (`data/marts/`) against MBTA's official LAMP (Lightweight Application for
Measuring Performance) subway Parquet exports across 20 closed service dates
(`2026-11-25` to `2026-12-14`).

## Result

- **Tier 1 (Daily station p50, Spec section 9 check):** 290 station-date groups
  evaluated from `fct_headways` (`headway_status = 'valid'`); 154 marked
  `insufficient_sample` (`Our N < 20` or `LAMP N < 20` due to Mac sleep gaps or
  `high_uncertainty` exclusions). Among 136 evaluable groups, **112 pass and 24
  fail** (**82.4 % pass rate** within 10.0 %).
- **Tier 2a (Matched reported hours):** Restricting both sides to UTC hours
  where `agg_route_hour_reliability.headway_status = 'reported'` yields 169
  station-date groups (58 `insufficient_sample`). Among 111 evaluable groups,
  **109 pass and 2 fail** (**98.2 % pass rate** within 10.0 %).
- **Tier 2b (Matched trips):** Inner-joining valid headways to LAMP on
  `(service_date, route_id, direction_id, station_id, trip_id)` across all 17
  rapid transit measure points yields **17 of 17 passing** (**100.0 % pass
  rate**). Relative p50 difference ranges from **-2.6 % to +1.2 %**, and
  per-trip median absolute difference is **4.0 to 21.0 s** (within one 30 s
  polling interval).

## Scope and dates

- **Window:** `2026-11-25` through `2026-12-14` (20 closed service dates).
- **Routes and measure points:** All 8 rapid transit routes (`Blue`, `Orange`,
  `Red`, `Mattapan`, `Green-B`, `Green-C`, `Green-D`, `Green-E`) across 17
  `(route_id, direction_id, station_id)` measure points (including the `Green-E`
  direction 0 measure point transition between `place-boyls` and `place-armnl`).
- **Out of scope:** MBTA Open Data Portal monthly archives and bus arrival or
  departure event exports are excluded from this validation cut.

## Method

Validation is implemented in
[headway_lamp_check.py](../../scripts/validation/headway_lamp_check.py) using
an in-memory DuckDB connection over Parquet marts (`data/marts/*.parquet`) and
locally cached LAMP files (`data/cache/lamp/`). `data/warehouse.duckdb` is
never opened or written.

1. **LAMP source:** Daily Parquet files from
   `https://performancedata.mbta.com/lamp/subway-on-time-performance-v1/YYYY-MM-DD-subway-on-time-performance-v1.parquet`.
2. **Join keys:** `LAMP.parent_station = fct_headways.station_id` (`place-*`),
   `CAST(LAMP.direction_id AS INT) = fct_headways.direction_id`, and
   `LAMP.route_id = fct_headways.route_id`.
3. **Headway column selection:** `Green-B`, `Green-C`, `Green-D`, and `Green-E`
   use `headway_branch_seconds` (so shared trunk stations such as Arlington and
   Boylston measure consecutive trains of that branch). `Red`, `Blue`, `Orange`,
   and `Mattapan` use `headway_trunk_seconds` (so `Red` combines Ashmont and
   Braintree trains at Downtown Crossing and South Station, matching
   `fct_headways`).
4. **Statistic and thresholds:** Both sides use `quantile_disc(..., 0.5)`. Groups
   require at least 20 observations on each side (`insufficient_sample` below 20)
   and pass when `abs(our_p50_s / lamp_p50_s - 1.0) <= 0.10`.
5. **Tiers:**
   - **Tier 1:** All `headway_status = 'valid'` rows per
     `(service_date, route_id, direction_id, station_id)`.
   - **Tier 2a:** Same comparison restricted to UTC hours where
     `agg_route_hour_reliability.headway_status = 'reported'`, mapping LAMP
     events by `(floor(COALESCE(stop_timestamp, move_timestamp) / 3600.0) * 3600)`.
   - **Tier 2b:** Inner join on `(service_date, route_id, direction_id,
     station_id, trip_id)` aggregated per measure point across all 20 dates.

## Tier 2b: Matched trips

| Route | Dir | Station | Stop Name | Matched N | Our p50 (s) | LAMP p50 (s) | Rel Diff | Median Abs Diff (s) | p90 Abs Diff (s) | Status |
| --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| Blue | 0 | place-wimnl | Wood Island | 612 | 343.0 | 342.0 | +0.3% | 4.0 | 11.0 | pass |
| Blue | 1 | place-aport | Airport | 598 | 359.0 | 356.0 | +0.8% | 5.0 | 15.0 | pass |
| Green-B | 0 | place-babck | Babcock Street | 392 | 555.0 | 570.0 | -2.6% | 9.0 | 31.3 | pass |
| Green-B | 1 | place-babck | Babcock Street | 382 | 598.0 | 595.0 | +0.5% | 14.0 | 41.0 | pass |
| Green-C | 0 | place-kntst | Kent Street | 399 | 561.0 | 560.0 | +0.2% | 21.0 | 44.0 | pass |
| Green-C | 1 | place-kntst | Kent Street | 380 | 567.0 | 560.0 | +1.2% | 10.0 | 31.0 | pass |
| Green-D | 0 | place-fenwy | Fenway | 375 | 535.0 | 531.0 | +0.8% | 10.0 | 31.0 | pass |
| Green-D | 1 | place-fenwy | Fenway | 144 | 629.0 | 641.0 | -1.9% | 14.0 | 38.0 | pass |
| Green-E | 0 | place-armnl | Arlington | 367 | 542.0 | 544.0 | -0.4% | 10.0 | 31.0 | pass |
| Green-E | 0 | place-boyls | Boylston | 34 | 535.0 | 539.0 | -0.7% | 5.0 | 10.0 | pass |
| Green-E | 1 | place-armnl | Arlington | 374 | 530.0 | 532.0 | -0.4% | 7.0 | 22.0 | pass |
| Mattapan | 0 | place-miltt | Milton | 500 | 549.0 | 545.0 | +0.7% | 10.0 | 23.0 | pass |
| Mattapan | 1 | place-cenav | Central Avenue | 469 | 555.0 | 553.0 | +0.4% | 8.0 | 24.0 | pass |
| Orange | 0 | place-dwnxg | Downtown Crossing | 749 | 331.0 | 331.0 | +0.0% | 8.0 | 19.0 | pass |
| Orange | 1 | place-chncl | Chinatown | 768 | 333.0 | 331.0 | +0.6% | 6.0 | 16.0 | pass |
| Red | 0 | place-dwnxg | Downtown Crossing | 577 | 275.0 | 275.0 | +0.0% | 8.0 | 20.0 | pass |
| Red | 1 | place-sstat | South Station | 530 | 312.0 | 309.0 | +1.0% | 8.0 | 22.0 | pass |

## Tier 2a outliers

Controlling for reported UTC hours eliminates 22 of the 24 Tier 1 failures. The
remaining two Tier 2a failures are small-sample rank shifts where valid
exclusions (`crossing_uncertainty_s > 90`) left 33 to 34 observations:

| Date | Route | Dir | Station | Stop Name | Our N | LAMP N | Our p50 (s) | LAMP p50 (s) | Abs Diff (s) | Rel Diff | Status |
| --- | --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |
| 2026-12-01 | Green-E | 0 | place-armnl | Arlington | 33 | 38 | 592.0 | 521.0 | 71.0 | +13.6% | fail |
| 2026-12-09 | Mattapan | 0 | place-miltt | Milton | 34 | 35 | 360.0 | 407.0 | 47.0 | -11.5% | fail |

## Findings and limits

1. **Tier 1 failures reflect capture coverage, not calculation error:** Every
   Tier 1 failure has `Our N` between 20 and 82 versus `LAMP N` between 103 and
   226 because Mac sleep gaps and `high_uncertainty` exclusions dropped parts of
   the service day (shifting peak vs off-peak mix). Under Tier 2a
   coverage-matched hours, pass rate rises from 82.4 % to 98.2 %.
2. **Tier 2a outliers reflect small-sample exclusions:** On `2026-12-01`
   `Green-E` direction 0 (`place-armnl`), 6 of 39 headways in reported hours
   were excluded as `high_uncertainty` (leaving 33 vs 38). On `2026-12-09`
   `Mattapan` direction 0 (`place-miltt`), 1 of 35 was excluded (leaving 34 vs
   35). Both measure points match LAMP within -0.4 % and +0.7 % on matched
   trips in Tier 2b.
3. **Crossing vs departure semantics agree closely:** Our pipeline records station
   crossings from `VehiclePositions`, while LAMP uses platform departure
   timestamps (`stop_timestamp` / `move_timestamp`). Across 7,650 matched
   rapid transit trips, daily p50 agrees within 2.6 % at every station.
4. **Missing LAMP station rows on `2026-12-14`:** `Green-C` at `place-kntst`
   has `Our N = 26 / 21` (dir 0 / 1) and `LAMP N = 0` on `2026-12-14` in the
   published LAMP file; both are correctly classified `insufficient_sample`.
5. **Attribution and disclaimer:** Official transit performance data is
   provided by MassDOT / MBTA (`performancedata.mbta.com`) under the MassDOT
   Developers License Agreement. This project is unofficial and not affiliated
   with MassDOT or the MBTA.

## Reproduce

```bash
uv run python scripts/validation/headway_lamp_check.py \
  --marts-dir /Users/diegoangarita/gtfs-realtime/data/marts \
  --cache-dir /Users/diegoangarita/gtfs-realtime/data/cache/lamp \
  --start-date 2026-11-25 \
  --end-date 2026-12-14 \
  --min-samples 20 \
  --tolerance 0.10 \
  --format markdown
```
