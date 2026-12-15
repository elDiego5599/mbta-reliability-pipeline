from __future__ import annotations

import sys
from datetime import date
from pathlib import Path

import duckdb
import httpx
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from scripts.validation.headway_lamp_check import (  # noqa: E402
    LAMP_BASE_URL,
    DailyStationResult,
    MatchedTripSummary,
    compare_daily_station_p50,
    compare_matched_reported_hours,
    compare_matched_trips,
    download_lamp_day,
    format_markdown_report,
    lamp_parquet_url,
    main,
)


def _write_marts(
    marts_dir: Path,
    *,
    fct_headways: list[dict] | None = None,
    agg_hours: list[dict] | None = None,
    dim_routes: list[dict] | None = None,
    dim_stops: list[dict] | None = None,
) -> Path:
    default_routes = [
        {"route_id": "Red", "mode": "subway"},
        {"route_id": "Orange", "mode": "subway"},
        {"route_id": "Blue", "mode": "subway"},
        {"route_id": "Green-B", "mode": "light_rail"},
        {"route_id": "Green-E", "mode": "light_rail"},
        {"route_id": "1", "mode": "bus"},
    ]
    default_stops = [
        {"stop_id": "place-dwnxg", "stop_name": "Downtown Crossing", "station_id": "place-dwnxg"},
        {"stop_id": "place-kencl", "stop_name": "Kenmore", "station_id": "place-kencl"},
        {"stop_id": "place-boyls", "stop_name": "Boylston", "station_id": "place-boyls"},
        {"stop_id": "place-armnl", "stop_name": "Arlington", "station_id": "place-armnl"},
        {"stop_id": "place-gover", "stop_name": "Government Center", "station_id": "place-gover"},
    ]

    tables = {
        "fct_headways": (
            fct_headways or [],
            pa.schema(
                [
                    ("service_date", pa.date32()),
                    ("route_id", pa.string()),
                    ("direction_id", pa.int32()),
                    ("station_id", pa.string()),
                    ("trip_id", pa.string()),
                    ("hour_start_ts", pa.int64()),
                    ("headway_s", pa.float64()),
                    ("headway_status", pa.string()),
                ]
            ),
        ),
        "agg_route_hour_reliability": (
            agg_hours or [],
            pa.schema(
                [
                    ("service_date", pa.date32()),
                    ("route_id", pa.string()),
                    ("direction_id", pa.int32()),
                    ("hour_start_ts", pa.int64()),
                    ("station_id", pa.string()),
                    ("headway_status", pa.string()),
                ]
            ),
        ),
        "dim_routes": (
            dim_routes if dim_routes is not None else default_routes,
            pa.schema([("route_id", pa.string()), ("mode", pa.string())]),
        ),
        "dim_stops": (
            dim_stops if dim_stops is not None else default_stops,
            pa.schema(
                [
                    ("stop_id", pa.string()),
                    ("stop_name", pa.string()),
                    ("station_id", pa.string()),
                ]
            ),
        ),
    }

    for name, (rows, schema) in tables.items():
        table_dir = marts_dir / name
        table_dir.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pylist(rows, schema=schema), table_dir / f"{name}.parquet")

    return marts_dir


def _write_lamp_day(path: Path, rows: list[dict]) -> Path:
    schema = pa.schema(
        [
            ("service_date", pa.int64()),
            ("route_id", pa.string()),
            ("direction_id", pa.bool_()),
            ("parent_station", pa.string()),
            ("trip_id", pa.string()),
            ("stop_timestamp", pa.int64()),
            ("move_timestamp", pa.int64()),
            ("headway_trunk_seconds", pa.float64()),
            ("headway_branch_seconds", pa.float64()),
        ]
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows, schema=schema), path)
    return path


def test_green_uses_branch_and_others_use_trunk(tmp_path: Path) -> None:
    d = date(2026, 12, 1)
    d_int = 20261201
    h0 = 1796126400

    fct_rows = [
        {
            "service_date": d,
            "route_id": "Green-B",
            "direction_id": 0,
            "station_id": "place-kencl",
            "trip_id": f"gb-{i}",
            "hour_start_ts": h0,
            "headway_s": 400.0,
            "headway_status": "valid",
        }
        for i in range(20)
    ] + [
        {
            "service_date": d,
            "route_id": "Red",
            "direction_id": 0,
            "station_id": "place-dwnxg",
            "trip_id": f"r-{i}",
            "hour_start_ts": h0,
            "headway_s": 300.0,
            "headway_status": "valid",
        }
        for i in range(20)
    ]
    # Excluded rows: bus route and high_uncertainty rail row.
    fct_rows.extend(
        [
            {
                "service_date": d,
                "route_id": "1",
                "direction_id": 0,
                "station_id": "stop-bus",
                "trip_id": f"bus-{i}",
                "hour_start_ts": h0,
                "headway_s": 600.0,
                "headway_status": "valid",
            }
            for i in range(25)
        ]
    )
    fct_rows.append(
        {
            "service_date": d,
            "route_id": "Red",
            "direction_id": 0,
            "station_id": "place-dwnxg",
            "trip_id": "r-bad",
            "hour_start_ts": h0,
            "headway_s": 9999.0,
            "headway_status": "high_uncertainty",
        }
    )

    lamp_rows = [
        {
            "service_date": d_int,
            "route_id": "Green-B",
            "direction_id": False,
            "parent_station": "place-kencl",
            "trip_id": f"gb-{i}",
            "stop_timestamp": h0 + i * 60,
            "move_timestamp": h0 + i * 60 + 20,
            "headway_trunk_seconds": 100.0,
            "headway_branch_seconds": 400.0,
        }
        for i in range(20)
    ] + [
        {
            "service_date": d_int,
            "route_id": "Red",
            "direction_id": False,
            "parent_station": "place-dwnxg",
            "trip_id": f"r-{i}",
            "stop_timestamp": h0 + i * 60,
            "move_timestamp": h0 + i * 60 + 20,
            "headway_trunk_seconds": 300.0,
            "headway_branch_seconds": 600.0,
        }
        for i in range(20)
    ]
    # Null headway row in LAMP must be filtered out.
    lamp_rows.append(
        {
            "service_date": d_int,
            "route_id": "Red",
            "direction_id": False,
            "parent_station": "place-dwnxg",
            "trip_id": "r-null",
            "stop_timestamp": h0 + 5,
            "move_timestamp": None,
            "headway_trunk_seconds": None,
            "headway_branch_seconds": None,
        }
    )

    marts_dir = _write_marts(tmp_path / "marts", fct_headways=fct_rows)
    lamp_file = _write_lamp_day(tmp_path / "lamp" / "2026-12-01.parquet", lamp_rows)

    con = duckdb.connect(":memory:")
    try:
        results = compare_daily_station_p50(con, marts_dir, [lamp_file])
    finally:
        con.close()

    assert len(results) == 2
    by_route = {r.route_id: r for r in results}
    assert set(by_route) == {"Green-B", "Red"}
    assert by_route["Green-B"].lamp_p50_s == 400.0
    assert by_route["Green-B"].our_p50_s == 400.0
    assert by_route["Green-B"].status == "pass"
    assert by_route["Red"].lamp_p50_s == 300.0
    assert by_route["Red"].our_p50_s == 300.0
    assert by_route["Red"].status == "pass"


def test_direction_bool_to_int_and_station_join(tmp_path: Path) -> None:
    d1, d2 = date(2026, 12, 1), date(2026, 12, 2)
    h0 = 1796126400

    fct_rows = []
    for direction_id, hw in ((0, 480.0), (1, 520.0)):
        for i in range(20):
            fct_rows.append(
                {
                    "service_date": d1,
                    "route_id": "Green-E",
                    "direction_id": direction_id,
                    "station_id": "place-boyls",
                    "trip_id": f"d1-{direction_id}-{i}",
                    "hour_start_ts": h0,
                    "headway_s": hw,
                    "headway_status": "valid",
                }
            )
    for direction_id, hw in ((0, 490.0), (1, 530.0)):
        for i in range(20):
            fct_rows.append(
                {
                    "service_date": d2,
                    "route_id": "Green-E",
                    "direction_id": direction_id,
                    "station_id": "place-armnl",
                    "trip_id": f"d2-{direction_id}-{i}",
                    "hour_start_ts": h0 + 86400,
                    "headway_s": hw,
                    "headway_status": "valid",
                }
            )

    def _lamp_day_rows(d_int: int, base_ts: int) -> list[dict]:
        rows = []
        for station, dir0_hw, dir1_hw in (
            ("place-boyls", 480.0, 520.0),
            ("place-armnl", 490.0, 530.0),
            ("place-symny", 700.0, 710.0),
        ):
            for dir_bool, hw in ((False, dir0_hw), (True, dir1_hw)):
                for i in range(20):
                    rows.append(
                        {
                            "service_date": d_int,
                            "route_id": "Green-E",
                            "direction_id": dir_bool,
                            "parent_station": station,
                            "trip_id": f"{d_int}-{station}-{int(dir_bool)}-{i}",
                            "stop_timestamp": base_ts + i * 60,
                            "move_timestamp": None,
                            "headway_trunk_seconds": 120.0,
                            "headway_branch_seconds": hw,
                        }
                    )
        return rows

    marts_dir = _write_marts(tmp_path / "marts", fct_headways=fct_rows)
    lamp_1 = _write_lamp_day(
        tmp_path / "lamp" / "2026-12-01.parquet",
        _lamp_day_rows(20261201, h0),
    )
    lamp_2 = _write_lamp_day(
        tmp_path / "lamp" / "2026-12-02.parquet",
        _lamp_day_rows(20261202, h0 + 86400),
    )

    con = duckdb.connect(":memory:")
    try:
        results = compare_daily_station_p50(con, marts_dir, [lamp_1, lamp_2])
    finally:
        con.close()

    keys = [(r.service_date, r.direction_id, r.station_id, r.stop_name, r.status) for r in results]
    assert keys == [
        (d1, 0, "place-boyls", "Boylston", "pass"),
        (d1, 1, "place-boyls", "Boylston", "pass"),
        (d2, 0, "place-armnl", "Arlington", "pass"),
        (d2, 1, "place-armnl", "Arlington", "pass"),
    ]


def test_min_samples_and_zero_baseline_handling(tmp_path: Path) -> None:
    d = date(2026, 12, 1)
    d_int = 20261201
    h0 = 1796126400

    cases = [
        # (station_id, our_n, lamp_n, our_hw, lamp_hw)
        ("place-s1", 19, 25, 500.0, 500.0),  # our_n < 20 -> insufficient_sample
        ("place-s2", 25, 19, 500.0, 500.0),  # lamp_n < 20 -> insufficient_sample
        ("place-s3", 20, 20, 500.0, 0.0),  # lamp_p50 <= 0 -> invalid_baseline
        ("place-s4", 20, 20, 550.0, 500.0),  # exact 0.10 -> pass
        ("place-s5", 20, 20, 550.5, 500.0),  # 0.101 -> fail
    ]

    fct_rows = []
    lamp_rows = []
    stops = []
    for station_id, our_n, lamp_n, our_hw, lamp_hw in cases:
        stops.append({"stop_id": station_id, "stop_name": station_id, "station_id": station_id})
        for i in range(our_n):
            fct_rows.append(
                {
                    "service_date": d,
                    "route_id": "Red",
                    "direction_id": 0,
                    "station_id": station_id,
                    "trip_id": f"{station_id}-o-{i}",
                    "hour_start_ts": h0,
                    "headway_s": our_hw,
                    "headway_status": "valid",
                }
            )
        for i in range(lamp_n):
            lamp_rows.append(
                {
                    "service_date": d_int,
                    "route_id": "Red",
                    "direction_id": False,
                    "parent_station": station_id,
                    "trip_id": f"{station_id}-l-{i}",
                    "stop_timestamp": h0 + i * 30,
                    "move_timestamp": None,
                    "headway_trunk_seconds": lamp_hw,
                    "headway_branch_seconds": None,
                }
            )

    marts_dir = _write_marts(tmp_path / "marts", fct_headways=fct_rows, dim_stops=stops)
    lamp_file = _write_lamp_day(tmp_path / "lamp" / "2026-12-01.parquet", lamp_rows)

    con = duckdb.connect(":memory:")
    try:
        results = compare_daily_station_p50(con, marts_dir, [lamp_file], min_samples=20)
    finally:
        con.close()

    by_station = {r.station_id: r for r in results}
    assert by_station["place-s1"].status == "insufficient_sample"
    assert by_station["place-s2"].status == "insufficient_sample"
    assert by_station["place-s3"].status == "invalid_baseline"
    assert by_station["place-s4"].status == "pass"
    assert by_station["place-s4"].abs_diff_s == pytest.approx(50.0)
    assert by_station["place-s4"].rel_diff == pytest.approx(0.10)
    assert by_station["place-s5"].status == "fail"
    assert by_station["place-s5"].rel_diff == pytest.approx(0.101)


def test_matched_reported_hours_filters_unreported_hours(tmp_path: Path) -> None:
    d = date(2026, 12, 1)
    d_int = 20261201
    h_rep = 1796126400
    h_unrep = 1796130000

    agg_rows = [
        {
            "service_date": d,
            "route_id": "Orange",
            "direction_id": 0,
            "hour_start_ts": h_rep,
            "station_id": "place-dwnxg",
            "headway_status": "reported",
        },
        {
            "service_date": d,
            "route_id": "Orange",
            "direction_id": 0,
            "hour_start_ts": h_unrep,
            "station_id": "place-dwnxg",
            "headway_status": "low_coverage",
        },
    ]

    fct_rows = [
        {
            "service_date": d,
            "route_id": "Orange",
            "direction_id": 0,
            "station_id": "place-dwnxg",
            "trip_id": f"rep-{i}",
            "hour_start_ts": h_rep,
            "headway_s": 400.0,
            "headway_status": "valid",
        }
        for i in range(20)
    ] + [
        {
            "service_date": d,
            "route_id": "Orange",
            "direction_id": 0,
            "station_id": "place-dwnxg",
            "trip_id": f"unrep-{i}",
            "hour_start_ts": h_unrep,
            "headway_s": 900.0,
            "headway_status": "valid",
        }
        for i in range(25)
    ]

    lamp_rows = [
        {
            "service_date": d_int,
            "route_id": "Orange",
            "direction_id": False,
            "parent_station": "place-dwnxg",
            "trip_id": f"rep-{i}",
            # Test fallback to move_timestamp when stop_timestamp is None.
            "stop_timestamp": None if i == 0 else h_rep + i * 60,
            "move_timestamp": h_rep + 30 if i == 0 else None,
            "headway_trunk_seconds": 400.0,
            "headway_branch_seconds": None,
        }
        for i in range(20)
    ] + [
        {
            "service_date": d_int,
            "route_id": "Orange",
            "direction_id": False,
            "parent_station": "place-dwnxg",
            "trip_id": f"unrep-{i}",
            "stop_timestamp": h_unrep + i * 60,
            "move_timestamp": None,
            "headway_trunk_seconds": 200.0,
            "headway_branch_seconds": None,
        }
        for i in range(25)
    ]

    marts_dir = _write_marts(tmp_path / "marts", fct_headways=fct_rows, agg_hours=agg_rows)
    lamp_file = _write_lamp_day(tmp_path / "lamp" / "2026-12-01.parquet", lamp_rows)

    con = duckdb.connect(":memory:")
    try:
        tier1 = compare_daily_station_p50(con, marts_dir, [lamp_file])
        tier2a = compare_matched_reported_hours(con, marts_dir, [lamp_file])
    finally:
        con.close()

    assert len(tier1) == 1
    assert tier1[0].our_n == 45
    assert tier1[0].our_p50_s == 900.0
    assert tier1[0].lamp_p50_s == 200.0
    assert tier1[0].status == "fail"

    assert len(tier2a) == 1
    assert tier2a[0].our_n == 20
    assert tier2a[0].lamp_n == 20
    assert tier2a[0].our_p50_s == 400.0
    assert tier2a[0].lamp_p50_s == 400.0
    assert tier2a[0].status == "pass"


def test_matched_trips_computes_diffs_and_p50(tmp_path: Path) -> None:
    d1, d2 = date(2026, 12, 1), date(2026, 12, 2)
    h0 = 1796126400

    # 20 matched trips split across 2 days (10 per day):
    # lamp_hw = 300.0 for all 20; abs_diffs = [1, 2, ..., 20] -> our_hw = 300.0 + diff
    # For 20 sorted elements (1..20): quantile_disc(0.5) = 10, quantile_disc(0.9) = 18.
    fct_rows = []
    lamp_rows_1 = []
    lamp_rows_2 = []
    for idx in range(20):
        diff = float(idx + 1)
        d = d1 if idx < 10 else d2
        d_int = 20261201 if idx < 10 else 20261202
        target_lamp = lamp_rows_1 if idx < 10 else lamp_rows_2
        trip_id = f"b-{idx}"
        fct_rows.append(
            {
                "service_date": d,
                "route_id": "Blue",
                "direction_id": 1,
                "station_id": "place-gover",
                "trip_id": trip_id,
                "hour_start_ts": h0,
                "headway_s": 300.0 + diff,
                "headway_status": "valid",
            }
        )
        target_lamp.append(
            {
                "service_date": d_int,
                "route_id": "Blue",
                "direction_id": True,
                "parent_station": "place-gover",
                "trip_id": trip_id,
                "stop_timestamp": h0 + idx * 60,
                "move_timestamp": None,
                "headway_trunk_seconds": 300.0,
                "headway_branch_seconds": None,
            }
        )

    # Duplicate local row for trip b-0 on day 1 must not double-count.
    fct_rows.append(
        {
            "service_date": d1,
            "route_id": "Blue",
            "direction_id": 1,
            "station_id": "place-gover",
            "trip_id": "b-0",
            "hour_start_ts": h0,
            "headway_s": 999.0,
            "headway_status": "valid",
        }
    )
    # Duplicate platform event for trip b-0 on day 1 must not double-count.
    lamp_rows_1.append(
        {
            "service_date": 20261201,
            "route_id": "Blue",
            "direction_id": True,
            "parent_station": "place-gover",
            "trip_id": "b-0",
            "stop_timestamp": h0 + 10,
            "move_timestamp": None,
            "headway_trunk_seconds": 300.0,
            "headway_branch_seconds": None,
        }
    )
    # Unmatched trips must be ignored by inner join.
    fct_rows.append(
        {
            "service_date": d1,
            "route_id": "Blue",
            "direction_id": 1,
            "station_id": "place-gover",
            "trip_id": "only-ours",
            "hour_start_ts": h0,
            "headway_s": 999.0,
            "headway_status": "valid",
        }
    )
    lamp_rows_1.append(
        {
            "service_date": 20261201,
            "route_id": "Blue",
            "direction_id": True,
            "parent_station": "place-gover",
            "trip_id": "only-lamp",
            "stop_timestamp": h0 + 900,
            "move_timestamp": None,
            "headway_trunk_seconds": 999.0,
            "headway_branch_seconds": None,
        }
    )

    marts_dir = _write_marts(tmp_path / "marts", fct_headways=fct_rows)
    lamp_1 = _write_lamp_day(tmp_path / "lamp" / "2026-12-01.parquet", lamp_rows_1)
    lamp_2 = _write_lamp_day(tmp_path / "lamp" / "2026-12-02.parquet", lamp_rows_2)

    con = duckdb.connect(":memory:")
    try:
        summaries = compare_matched_trips(con, marts_dir, [lamp_1, lamp_2])
    finally:
        con.close()

    assert len(summaries) == 1
    s = summaries[0]
    assert s.route_id == "Blue"
    assert s.direction_id == 1
    assert s.station_id == "place-gover"
    assert s.stop_name == "Government Center"
    assert s.matched_n == 20
    assert s.our_p50_s == 310.0
    assert s.lamp_p50_s == 300.0
    assert s.rel_diff == pytest.approx(10.0 / 300.0)
    assert s.median_abs_diff_s == 10.0
    assert s.p90_abs_diff_s == 18.0
    assert s.status == "pass"


def test_download_lamp_day_caches_and_handles_missing(tmp_path: Path) -> None:
    requests: list[str] = []

    class BrokenStream(httpx.SyncByteStream):
        def __iter__(self):
            yield b"PAR1"
            raise httpx.ReadError("stream interrupted")

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(str(request.url))
        if request.url.path.endswith("2026-12-01-subway-on-time-performance-v1.parquet"):
            return httpx.Response(200, content=b"PAR1test")
        if request.url.path.endswith("2026-12-02-subway-on-time-performance-v1.parquet"):
            return httpx.Response(404)
        if request.url.path.endswith("2026-12-03-subway-on-time-performance-v1.parquet"):
            return httpx.Response(403)
        if request.url.path.endswith("2026-12-04-subway-on-time-performance-v1.parquet"):
            return httpx.Response(500)
        if request.url.path.endswith("2026-12-06-subway-on-time-performance-v1.parquet"):
            return httpx.Response(200, stream=BrokenStream())
        raise httpx.ConnectError("network down")

    cache_dir = tmp_path / "cache"
    client = httpx.Client(transport=httpx.MockTransport(handler))

    assert (
        lamp_parquet_url(date(2026, 12, 1))
        == f"{LAMP_BASE_URL}/2026-12-01-subway-on-time-performance-v1.parquet"
    )

    p1 = download_lamp_day(date(2026, 12, 1), cache_dir, client=client)
    assert p1 == cache_dir / "2026-12-01.parquet"
    assert p1.read_bytes() == b"PAR1test"
    assert len(requests) == 1

    # Cached hit makes no HTTP call.
    p1_cached = download_lamp_day(date(2026, 12, 1), cache_dir, client=client)
    assert p1_cached == p1
    assert len(requests) == 1

    # force=True bypasses cache.
    p1_forced = download_lamp_day(date(2026, 12, 1), cache_dir, client=client, force=True)
    assert p1_forced == p1
    assert len(requests) == 2

    assert download_lamp_day(date(2026, 12, 2), cache_dir, client=client) is None
    assert download_lamp_day(date(2026, 12, 3), cache_dir, client=client) is None

    with pytest.raises(httpx.HTTPStatusError):
        download_lamp_day(date(2026, 12, 4), cache_dir, client=client)

    with pytest.raises(httpx.ConnectError):
        download_lamp_day(date(2026, 12, 5), cache_dir, client=client)

    with pytest.raises(httpx.ReadError):
        download_lamp_day(date(2026, 12, 6), cache_dir, client=client)

    assert not (cache_dir / "2026-12-06.parquet").exists()
    assert [p for p in cache_dir.iterdir() if p.name.startswith(".tmp-")] == []


def test_empty_lamp_files_and_cli_offline_report(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    marts_dir = _write_marts(tmp_path / "marts")
    cache_dir = tmp_path / "cache"
    cache_dir.mkdir()

    con = duckdb.connect(":memory:")
    try:
        assert compare_daily_station_p50(con, marts_dir, []) == []
        assert compare_matched_reported_hours(con, marts_dir, []) == []
        assert compare_matched_trips(con, marts_dir, []) == []
    finally:
        con.close()

    report = format_markdown_report(
        tier1=[
            DailyStationResult(
                service_date=date(2026, 12, 1),
                route_id="Red",
                direction_id=0,
                station_id="place-dwnxg",
                stop_name="Downtown Crossing",
                our_n=25,
                lamp_n=25,
                our_p50_s=300.0,
                lamp_p50_s=300.0,
                abs_diff_s=0.0,
                rel_diff=0.0,
                status="pass",
            )
        ],
        tier2a=[],
        tier2b=[
            MatchedTripSummary(
                route_id="Red",
                direction_id=0,
                station_id="place-dwnxg",
                stop_name="Downtown Crossing",
                matched_n=25,
                our_p50_s=300.0,
                lamp_p50_s=300.0,
                rel_diff=0.0,
                median_abs_diff_s=5.0,
                p90_abs_diff_s=12.0,
                status="pass",
            )
        ],
        start_date=date(2026, 12, 1),
        end_date=date(2026, 12, 1),
        min_samples=20,
        tolerance_pct=0.10,
    )
    assert "MassDOT" in report
    assert "unofficial" in report.lower()

    rc = main(
        [
            "--marts-dir",
            str(marts_dir),
            "--cache-dir",
            str(cache_dir),
            "--start-date",
            "2026-12-01",
            "--end-date",
            "2026-12-01",
            "--offline",
            "--format",
            "summary",
        ]
    )
    assert rc == 0
    out = capsys.readouterr().out
    assert "Tier 1" in out
