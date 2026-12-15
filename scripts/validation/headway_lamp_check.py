"""Validate rapid transit headway p50 against MBTA LAMP daily Parquet exports."""

from __future__ import annotations

import argparse
import os
import sys
import tempfile
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path

import duckdb
import httpx

LAMP_BASE_URL = "https://performancedata.mbta.com/lamp/subway-on-time-performance-v1"


@dataclass(frozen=True)
class DailyStationResult:
    """Comparison of daily station headway p50 between local marts and LAMP."""

    service_date: date
    route_id: str
    direction_id: int
    station_id: str
    stop_name: str | None
    our_n: int
    lamp_n: int
    our_p50_s: float | None
    lamp_p50_s: float | None
    abs_diff_s: float | None
    rel_diff: float | None
    status: str


@dataclass(frozen=True)
class MatchedTripSummary:
    """Trip-matched headway comparison aggregated across all dates per station."""

    route_id: str
    direction_id: int
    station_id: str
    stop_name: str | None
    matched_n: int
    our_p50_s: float | None
    lamp_p50_s: float | None
    rel_diff: float | None
    median_abs_diff_s: float | None
    p90_abs_diff_s: float | None
    status: str


def lamp_parquet_url(service_date: date) -> str:
    """Return the official MBTA LAMP Parquet URL for the given service date."""
    return f"{LAMP_BASE_URL}/{service_date.isoformat()}-subway-on-time-performance-v1.parquet"


def download_lamp_day(
    service_date: date,
    cache_dir: Path,
    client: httpx.Client | None = None,
    force: bool = False,
) -> Path | None:
    """Download and cache one day of LAMP subway data, returning None on HTTP 403/404."""
    cache_dir.mkdir(parents=True, exist_ok=True)
    target = cache_dir / f"{service_date.isoformat()}.parquet"
    if target.is_file() and not force:
        return target

    url = lamp_parquet_url(service_date)
    tmp_path: Path | None = None

    def _fetch(active_client: httpx.Client) -> Path | None:
        nonlocal tmp_path
        with active_client.stream("GET", url) as response:
            if response.status_code in (403, 404):
                return None
            response.raise_for_status()
            fd, raw_tmp = tempfile.mkstemp(
                dir=cache_dir,
                prefix=f".tmp-{service_date.isoformat()}-",
                suffix=".parquet",
            )
            tmp_path = Path(raw_tmp)
            with os.fdopen(fd, "wb") as handle:
                for chunk in response.iter_bytes():
                    handle.write(chunk)
                handle.flush()
            tmp_path.replace(target)
            tmp_path = None
            return target

    try:
        if client is not None:
            return _fetch(client)
        with httpx.Client(follow_redirects=True, timeout=60.0) as owned_client:
            return _fetch(owned_client)
    finally:
        if tmp_path is not None and tmp_path.exists():
            tmp_path.unlink(missing_ok=True)


def _mart_file(marts_dir: Path, table: str) -> str:
    return str(marts_dir / table / f"{table}.parquet")


def _classify_comparison(
    our_n: int,
    lamp_n: int,
    our_p50_s: float | None,
    lamp_p50_s: float | None,
    min_samples: int,
    tolerance_pct: float,
) -> tuple[float | None, str]:
    rel_diff = (
        our_p50_s / lamp_p50_s - 1.0
        if our_p50_s is not None and lamp_p50_s is not None and lamp_p50_s > 0
        else None
    )
    if our_n < min_samples or lamp_n < min_samples:
        return rel_diff, "insufficient_sample"
    if lamp_p50_s is None or lamp_p50_s <= 0 or our_p50_s is None:
        return None, "invalid_baseline"
    assert rel_diff is not None
    status = "pass" if abs(rel_diff) <= tolerance_pct + 1e-12 else "fail"
    return rel_diff, status


def _lamp_columns(con: duckdb.DuckDBPyConnection, lamp_paths: list[str]) -> set[str]:
    rows = con.execute(
        "DESCRIBE SELECT * FROM read_parquet(?, union_by_name = true)",
        [lamp_paths],
    ).fetchall()
    return {row[0] for row in rows}


def _query_daily_station_results(
    con: duckdb.DuckDBPyConnection,
    marts_dir: Path,
    lamp_files: list[Path],
    *,
    restrict_to_reported_hours: bool,
    min_samples: int,
    tolerance_pct: float,
) -> list[DailyStationResult]:
    if not lamp_files:
        return []

    lamp_paths = [str(p) for p in lamp_files]
    routes_path = _mart_file(marts_dir, "dim_routes")
    stops_path = _mart_file(marts_dir, "dim_stops")
    fct_path = _mart_file(marts_dir, "fct_headways")

    params: list[object] = [routes_path, stops_path, lamp_paths]

    if restrict_to_reported_hours:
        agg_path = _mart_file(marts_dir, "agg_route_hour_reliability")
        reported_cte = """
        reported_hours AS (
            SELECT DISTINCT
                agg.service_date,
                agg.route_id,
                agg.direction_id,
                agg.station_id,
                agg.hour_start_ts
            FROM read_parquet(?) AS agg
            INNER JOIN rapid_routes AS r
                ON r.route_id = agg.route_id
            INNER JOIN lamp_dates AS d
                ON d.service_date = agg.service_date
            WHERE agg.headway_status = 'reported'
        ),
        our_daily AS (
            SELECT
                f.service_date,
                f.route_id,
                f.direction_id,
                f.station_id,
                COUNT(*) FILTER (
                    WHERE f.headway_status = 'valid' AND f.headway_s IS NOT NULL
                )::BIGINT AS our_n,
                quantile_disc(f.headway_s::DOUBLE, 0.5) FILTER (
                    WHERE f.headway_status = 'valid' AND f.headway_s IS NOT NULL
                ) AS our_p50_s
            FROM read_parquet(?) AS f
            INNER JOIN reported_hours AS rh
                ON rh.service_date = f.service_date
                AND rh.route_id = f.route_id
                AND rh.direction_id = f.direction_id
                AND rh.station_id = f.station_id
                AND rh.hour_start_ts = f.hour_start_ts
            GROUP BY f.service_date, f.route_id, f.direction_id, f.station_id
        ),
        lamp_events AS (
            SELECT
                strptime(CAST(l.service_date AS VARCHAR), '%Y%m%d')::DATE AS service_date,
                l.route_id,
                CAST(l.direction_id AS INT) AS direction_id,
                l.parent_station AS station_id,
                (floor(COALESCE(l.stop_timestamp, l.move_timestamp) / 3600.0) * 3600)::BIGINT
                    AS hour_start_ts,
                CASE
                    WHEN l.route_id LIKE 'Green-%' THEN l.headway_branch_seconds
                    ELSE l.headway_trunk_seconds
                END::DOUBLE AS headway_s
            FROM read_parquet(?, union_by_name = true) AS l
            INNER JOIN rapid_routes AS r
                ON r.route_id = l.route_id
            WHERE l.parent_station IS NOT NULL
              AND COALESCE(l.stop_timestamp, l.move_timestamp) IS NOT NULL
        ),
        lamp_daily AS (
            SELECT
                le.service_date,
                le.route_id,
                le.direction_id,
                le.station_id,
                COUNT(*)::BIGINT AS lamp_n,
                quantile_disc(le.headway_s, 0.5) AS lamp_p50_s
            FROM lamp_events AS le
            INNER JOIN reported_hours AS rh
                ON rh.service_date = le.service_date
                AND rh.route_id = le.route_id
                AND rh.direction_id = le.direction_id
                AND rh.station_id = le.station_id
                AND rh.hour_start_ts = le.hour_start_ts
            WHERE le.headway_s IS NOT NULL
            GROUP BY le.service_date, le.route_id, le.direction_id, le.station_id
        )
        """
        params.extend([agg_path, fct_path, lamp_paths])
    else:
        reported_cte = """
        our_daily AS (
            SELECT
                f.service_date,
                f.route_id,
                f.direction_id,
                f.station_id,
                COUNT(*) FILTER (
                    WHERE f.headway_status = 'valid' AND f.headway_s IS NOT NULL
                )::BIGINT AS our_n,
                quantile_disc(f.headway_s::DOUBLE, 0.5) FILTER (
                    WHERE f.headway_status = 'valid' AND f.headway_s IS NOT NULL
                ) AS our_p50_s
            FROM read_parquet(?) AS f
            INNER JOIN rapid_routes AS r
                ON r.route_id = f.route_id
            INNER JOIN lamp_dates AS d
                ON d.service_date = f.service_date
            GROUP BY f.service_date, f.route_id, f.direction_id, f.station_id
        ),
        lamp_daily AS (
            SELECT
                strptime(CAST(l.service_date AS VARCHAR), '%Y%m%d')::DATE AS service_date,
                l.route_id,
                CAST(l.direction_id AS INT) AS direction_id,
                l.parent_station AS station_id,
                COUNT(*)::BIGINT AS lamp_n,
                quantile_disc(
                    CASE
                        WHEN l.route_id LIKE 'Green-%' THEN l.headway_branch_seconds
                        ELSE l.headway_trunk_seconds
                    END::DOUBLE,
                    0.5
                ) AS lamp_p50_s
            FROM read_parquet(?, union_by_name = true) AS l
            INNER JOIN rapid_routes AS r
                ON r.route_id = l.route_id
            WHERE l.parent_station IS NOT NULL
              AND (
                  CASE
                      WHEN l.route_id LIKE 'Green-%' THEN l.headway_branch_seconds
                      ELSE l.headway_trunk_seconds
                  END
              ) IS NOT NULL
            GROUP BY 1, 2, 3, 4
        )
        """
        params.extend([fct_path, lamp_paths])

    query = f"""
        WITH rapid_routes AS (
            SELECT DISTINCT route_id
            FROM read_parquet(?)
            WHERE mode IN ('subway', 'light_rail')
        ),
        stations AS (
            SELECT
                station_id,
                COALESCE(
                    MAX(stop_name) FILTER (WHERE stop_id = station_id),
                    MAX(stop_name)
                ) AS stop_name
            FROM read_parquet(?)
            GROUP BY station_id
        ),
        lamp_dates AS (
            SELECT DISTINCT
                strptime(CAST(service_date AS VARCHAR), '%Y%m%d')::DATE AS service_date
            FROM read_parquet(?, union_by_name = true)
        ),
        {reported_cte}
        SELECT
            o.service_date,
            o.route_id,
            o.direction_id,
            o.station_id,
            s.stop_name,
            o.our_n,
            COALESCE(l.lamp_n, 0)::BIGINT AS lamp_n,
            o.our_p50_s,
            l.lamp_p50_s
        FROM our_daily AS o
        LEFT JOIN lamp_daily AS l
            ON l.service_date = o.service_date
            AND l.route_id = o.route_id
            AND l.direction_id = o.direction_id
            AND l.station_id = o.station_id
        LEFT JOIN stations AS s
            ON s.station_id = o.station_id
        ORDER BY o.service_date, o.route_id, o.direction_id, o.station_id
    """

    rows = con.execute(query, params).fetchall()
    results: list[DailyStationResult] = []
    for (
        service_date,
        route_id,
        direction_id,
        station_id,
        stop_name,
        our_n,
        lamp_n,
        our_p50_s,
        lamp_p50_s,
    ) in rows:
        abs_diff_s = (
            abs(our_p50_s - lamp_p50_s)
            if our_p50_s is not None and lamp_p50_s is not None
            else None
        )
        rel_diff, status = _classify_comparison(
            our_n,
            lamp_n,
            our_p50_s,
            lamp_p50_s,
            min_samples,
            tolerance_pct,
        )
        results.append(
            DailyStationResult(
                service_date=service_date,
                route_id=route_id,
                direction_id=int(direction_id),
                station_id=station_id,
                stop_name=stop_name,
                our_n=int(our_n),
                lamp_n=int(lamp_n),
                our_p50_s=float(our_p50_s) if our_p50_s is not None else None,
                lamp_p50_s=float(lamp_p50_s) if lamp_p50_s is not None else None,
                abs_diff_s=float(abs_diff_s) if abs_diff_s is not None else None,
                rel_diff=rel_diff,
                status=status,
            )
        )
    return results


def compare_daily_station_p50(
    con: duckdb.DuckDBPyConnection,
    marts_dir: Path,
    lamp_files: list[Path],
    min_samples: int = 20,
    tolerance_pct: float = 0.10,
) -> list[DailyStationResult]:
    """Compare daily station headway p50 across all valid rapid transit rows."""
    return _query_daily_station_results(
        con,
        marts_dir,
        lamp_files,
        restrict_to_reported_hours=False,
        min_samples=min_samples,
        tolerance_pct=tolerance_pct,
    )


def compare_matched_reported_hours(
    con: duckdb.DuckDBPyConnection,
    marts_dir: Path,
    lamp_files: list[Path],
    min_samples: int = 20,
    tolerance_pct: float = 0.10,
) -> list[DailyStationResult]:
    """Compare daily station headway p50 restricted to reported hours."""
    return _query_daily_station_results(
        con,
        marts_dir,
        lamp_files,
        restrict_to_reported_hours=True,
        min_samples=min_samples,
        tolerance_pct=tolerance_pct,
    )


def compare_matched_trips(
    con: duckdb.DuckDBPyConnection,
    marts_dir: Path,
    lamp_files: list[Path],
    min_samples: int = 20,
    tolerance_pct: float = 0.10,
) -> list[MatchedTripSummary]:
    """Inner-join valid rapid transit headways to LAMP by trip and aggregate per station."""
    if not lamp_files:
        return []

    lamp_paths = [str(p) for p in lamp_files]
    cols = _lamp_columns(con, lamp_paths)
    has_ts = "stop_timestamp" in cols and "move_timestamp" in cols
    dedup_order = (
        "COALESCE(stop_timestamp, move_timestamp) DESC NULLS LAST, headway_s"
        if has_ts
        else "headway_s"
    )

    routes_path = _mart_file(marts_dir, "dim_routes")
    stops_path = _mart_file(marts_dir, "dim_stops")
    fct_path = _mart_file(marts_dir, "fct_headways")

    query = f"""
        WITH rapid_routes AS (
            SELECT DISTINCT route_id
            FROM read_parquet(?)
            WHERE mode IN ('subway', 'light_rail')
        ),
        stations AS (
            SELECT
                station_id,
                COALESCE(
                    MAX(stop_name) FILTER (WHERE stop_id = station_id),
                    MAX(stop_name)
                ) AS stop_name
            FROM read_parquet(?)
            GROUP BY station_id
        ),
        lamp_trips AS (
            SELECT
                strptime(CAST(l.service_date AS VARCHAR), '%Y%m%d')::DATE AS service_date,
                l.route_id,
                CAST(l.direction_id AS INT) AS direction_id,
                l.parent_station AS station_id,
                l.trip_id,
                CASE
                    WHEN l.route_id LIKE 'Green-%' THEN l.headway_branch_seconds
                    ELSE l.headway_trunk_seconds
                END::DOUBLE AS headway_s
            FROM read_parquet(?, union_by_name = true) AS l
            INNER JOIN rapid_routes AS r
                ON r.route_id = l.route_id
            WHERE l.parent_station IS NOT NULL
              AND l.trip_id IS NOT NULL
              AND (
                  CASE
                      WHEN l.route_id LIKE 'Green-%' THEN l.headway_branch_seconds
                      ELSE l.headway_trunk_seconds
                  END
              ) IS NOT NULL
            QUALIFY row_number() OVER (
                PARTITION BY
                    strptime(CAST(l.service_date AS VARCHAR), '%Y%m%d')::DATE,
                    l.route_id,
                    CAST(l.direction_id AS INT),
                    l.parent_station,
                    l.trip_id
                ORDER BY {dedup_order}
            ) = 1
        ),
        our_trips AS (
            SELECT
                f.service_date,
                f.route_id,
                f.direction_id,
                f.station_id,
                f.trip_id,
                f.headway_s::DOUBLE AS headway_s
            FROM read_parquet(?) AS f
            INNER JOIN rapid_routes AS r
                ON r.route_id = f.route_id
            WHERE f.headway_status = 'valid'
              AND f.headway_s IS NOT NULL
              AND f.trip_id IS NOT NULL
            QUALIFY row_number() OVER (
                PARTITION BY
                    f.service_date,
                    f.route_id,
                    f.direction_id,
                    f.station_id,
                    f.trip_id
                ORDER BY f.headway_s
            ) = 1
        ),
        matched AS (
            SELECT
                o.route_id,
                o.direction_id,
                o.station_id,
                o.headway_s AS our_headway_s,
                l.headway_s AS lamp_headway_s,
                abs(o.headway_s - l.headway_s) AS abs_diff_s
            FROM our_trips AS o
            INNER JOIN lamp_trips AS l
                ON l.service_date = o.service_date
                AND l.route_id = o.route_id
                AND l.direction_id = o.direction_id
                AND l.station_id = o.station_id
                AND l.trip_id = o.trip_id
        )
        SELECT
            m.route_id,
            m.direction_id,
            m.station_id,
            s.stop_name,
            COUNT(*)::BIGINT AS matched_n,
            quantile_disc(m.our_headway_s, 0.5) AS our_p50_s,
            quantile_disc(m.lamp_headway_s, 0.5) AS lamp_p50_s,
            quantile_disc(m.abs_diff_s, 0.5) AS median_abs_diff_s,
            quantile_disc(m.abs_diff_s, 0.9) AS p90_abs_diff_s
        FROM matched AS m
        LEFT JOIN stations AS s
            ON s.station_id = m.station_id
        GROUP BY m.route_id, m.direction_id, m.station_id, s.stop_name
        ORDER BY m.route_id, m.direction_id, m.station_id
    """

    rows = con.execute(query, [routes_path, stops_path, lamp_paths, fct_path]).fetchall()
    summaries: list[MatchedTripSummary] = []
    for (
        route_id,
        direction_id,
        station_id,
        stop_name,
        matched_n,
        our_p50_s,
        lamp_p50_s,
        median_abs_diff_s,
        p90_abs_diff_s,
    ) in rows:
        rel_diff, status = _classify_comparison(
            matched_n,
            matched_n,
            our_p50_s,
            lamp_p50_s,
            min_samples,
            tolerance_pct,
        )
        summaries.append(
            MatchedTripSummary(
                route_id=route_id,
                direction_id=int(direction_id),
                station_id=station_id,
                stop_name=stop_name,
                matched_n=int(matched_n),
                our_p50_s=float(our_p50_s) if our_p50_s is not None else None,
                lamp_p50_s=float(lamp_p50_s) if lamp_p50_s is not None else None,
                rel_diff=rel_diff,
                median_abs_diff_s=float(median_abs_diff_s)
                if median_abs_diff_s is not None
                else None,
                p90_abs_diff_s=float(p90_abs_diff_s) if p90_abs_diff_s is not None else None,
                status=status,
            )
        )
    return summaries


def _status_counts(items: Sequence[DailyStationResult | MatchedTripSummary]) -> dict[str, int]:
    counts = {"pass": 0, "fail": 0, "insufficient_sample": 0, "invalid_baseline": 0}
    for item in items:
        counts[item.status] = counts.get(item.status, 0) + 1
    return counts


def _fmt_float(value: float | None, decimals: int = 1) -> str:
    if value is None:
        return "-"
    return f"{value:.{decimals}f}"


def _fmt_pct(value: float | None) -> str:
    if value is None:
        return "-"
    return f"{value:+.1%}"


def _format_summary_line(
    label: str,
    items: Sequence[DailyStationResult | MatchedTripSummary],
) -> str:
    c = _status_counts(items)
    evaluable = c["pass"] + c["fail"]
    rate = f"{c['pass'] / evaluable:.1%}" if evaluable else "n/a"
    return (
        f"{label}: total={len(items)}, pass={c['pass']}, fail={c['fail']}, "
        f"insufficient_sample={c['insufficient_sample']}, "
        f"invalid_baseline={c['invalid_baseline']}, pass_rate={rate}"
    )


def format_markdown_report(
    tier1: list[DailyStationResult],
    tier2a: list[DailyStationResult],
    tier2b: list[MatchedTripSummary],
    start_date: date,
    end_date: date,
    min_samples: int,
    tolerance_pct: float,
) -> str:
    """Format Tier 1, Tier 2a, and Tier 2b validation results as a Markdown report."""
    title_range = f"{start_date.isoformat()} to {end_date.isoformat()}"
    lines: list[str] = [
        f"# MBTA LAMP Rapid Transit Headway Validation ({title_range})",
        "",
        f"- Minimum sample threshold: {min_samples}",
        f"- Relative p50 tolerance: {tolerance_pct:.1%}",
        "",
        "## Summary",
        "",
        f"- {_format_summary_line('Tier 1 (Daily station p50)', tier1)}",
        f"- {_format_summary_line('Tier 2a (Matched reported hours)', tier2a)}",
        f"- {_format_summary_line('Tier 2b (Matched trips)', tier2b)}",
        "",
    ]

    daily_header = (
        "| Date | Route | Dir | Station | Stop Name | Our N | LAMP N | "
        "Our p50 (s) | LAMP p50 (s) | Abs Diff (s) | Rel Diff | Status |"
    )
    for heading, rows in (
        ("Tier 1: Daily Station p50", tier1),
        ("Tier 2a: Matched Reported Hours", tier2a),
    ):
        lines.extend(
            [
                f"## {heading}",
                "",
                daily_header,
                "| --- | --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |",
            ]
        )
        for r in rows:
            lines.append(
                f"| {r.service_date.isoformat()} | {r.route_id} | {r.direction_id} | "
                f"{r.station_id} | {r.stop_name or '-'} | {r.our_n} | {r.lamp_n} | "
                f"{_fmt_float(r.our_p50_s)} | {_fmt_float(r.lamp_p50_s)} | "
                f"{_fmt_float(r.abs_diff_s)} | {_fmt_pct(r.rel_diff)} | {r.status} |"
            )
        lines.append("")

    trips_header = (
        "| Route | Dir | Station | Stop Name | Matched N | Our p50 (s) | "
        "LAMP p50 (s) | Rel Diff | Median Abs Diff (s) | p90 Abs Diff (s) | Status |"
    )
    lines.extend(
        [
            "## Tier 2b: Matched Trips Summary",
            "",
            trips_header,
            "| --- | --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | --- |",
        ]
    )
    for t in tier2b:
        lines.append(
            f"| {t.route_id} | {t.direction_id} | {t.station_id} | {t.stop_name or '-'} | "
            f"{t.matched_n} | {_fmt_float(t.our_p50_s)} | {_fmt_float(t.lamp_p50_s)} | "
            f"{_fmt_pct(t.rel_diff)} | {_fmt_float(t.median_abs_diff_s)} | "
            f"{_fmt_float(t.p90_abs_diff_s)} | {t.status} |"
        )

    lines.extend(
        [
            "",
            "## Attribution and Metric Limits",
            "",
            "- LAMP performance data is provided by MassDOT / MBTA (`performancedata.mbta.com`).",
            "- This validation report is part of an unofficial project.",
            (
                "- Local captures can contain Mac sleep coverage gaps and "
                "`crossing_uncertainty_s > 90` exclusions; Tier 2a controls for reported hours."
            ),
            (
                "- Our pipeline measures station crossings from VehiclePositions, whereas LAMP "
                "reports platform arrival and departure timestamps; Tier 2b isolates that "
                "definition difference on matched trips."
            ),
        ]
    )
    return "\n".join(lines)


def _date_range(start_date: date, end_date: date) -> list[date]:
    days: list[date] = []
    cur = start_date
    while cur <= end_date:
        days.append(cur)
        cur += timedelta(days=1)
    return days


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for MBTA LAMP rapid transit headway validation."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--marts-dir", type=Path, default=Path("data/marts"))
    parser.add_argument("--cache-dir", type=Path, default=Path("data/cache/lamp"))
    parser.add_argument("--start-date", type=date.fromisoformat, required=True)
    parser.add_argument("--end-date", type=date.fromisoformat, required=True)
    parser.add_argument("--min-samples", type=int, default=20)
    parser.add_argument("--tolerance", type=float, default=0.10)
    parser.add_argument("--offline", action="store_true")
    parser.add_argument("--format", choices=("markdown", "summary"), default="markdown")
    args = parser.parse_args(argv)

    if args.start_date > args.end_date:
        print("--start-date must not be after --end-date", file=sys.stderr)
        return 2

    dates = _date_range(args.start_date, args.end_date)
    lamp_files: list[Path] = []

    if args.offline:
        for d in dates:
            cached = args.cache_dir / f"{d.isoformat()}.parquet"
            if cached.is_file():
                lamp_files.append(cached)
    else:
        with httpx.Client(follow_redirects=True, timeout=60.0) as client:
            for d in dates:
                downloaded = download_lamp_day(d, args.cache_dir, client=client)
                if downloaded is not None:
                    lamp_files.append(downloaded)

    con = duckdb.connect(":memory:")
    try:
        tier1 = compare_daily_station_p50(
            con,
            args.marts_dir,
            lamp_files,
            min_samples=args.min_samples,
            tolerance_pct=args.tolerance,
        )
        tier2a = compare_matched_reported_hours(
            con,
            args.marts_dir,
            lamp_files,
            min_samples=args.min_samples,
            tolerance_pct=args.tolerance,
        )
        tier2b = compare_matched_trips(
            con,
            args.marts_dir,
            lamp_files,
            min_samples=args.min_samples,
            tolerance_pct=args.tolerance,
        )
    finally:
        con.close()

    if args.format == "summary":
        print(_format_summary_line("Tier 1", tier1))
        print(_format_summary_line("Tier 2a", tier2a))
        print(_format_summary_line("Tier 2b", tier2b))
    else:
        print(
            format_markdown_report(
                tier1=tier1,
                tier2a=tier2a,
                tier2b=tier2b,
                start_date=args.start_date,
                end_date=args.end_date,
                min_samples=args.min_samples,
                tolerance_pct=args.tolerance,
            )
        )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
