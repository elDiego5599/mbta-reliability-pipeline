"""Run mutation checks against copies of the synthetic dbt fixture."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

import duckdb

ROOT = Path(__file__).resolve().parents[1]
DBT_DIR = ROOT / "dbt"

SERVICE_EPOCH = 1795608000  # 2026-11-25T12:00:00Z
JUDGED_EPOCH = SERVICE_EPOCH
OPEN_EPOCH = SERVICE_EPOCH + 3600  # 2026-11-25T13:00:00Z
FAILED_AT = SERVICE_EPOCH + 2 * 3600  # 2026-11-25T14:00:00Z
PRIOR_EPOCH = SERVICE_EPOCH - 7 * 86400
STALE_SYNTHETIC_EPOCH = 1795694400  # 2026-11-26T12:00:00Z
SECONDS_PER_MINUTE = 60


@dataclass(frozen=True)
class MutationCase:
    """Single mutation scenario against a copied fixture and warehouse."""

    name: str
    test_name: str
    expect_pass: bool
    mutate: Callable[[Path, Path], None]
    rebuild_fetch_log: bool = False


def _is_allowed_path(path: Path) -> bool:
    resolved = path.resolve()
    allowed_roots = [Path(tempfile.gettempdir()).resolve()]
    runner_temp = os.environ.get("RUNNER_TEMP")
    if runner_temp:
        allowed_roots.append(Path(runner_temp).resolve())
    if any(resolved.is_relative_to(root) for root in allowed_roots):
        return True
    return any(part == ".briefs" for part in resolved.parent.parts)


def _require_no_symlinks(data_dir: Path) -> None:
    """Reject any symlink inside data_dir to prevent directory traversal outside fixture."""
    for root, dirnames, filenames in os.walk(data_dir, followlinks=False):
        for name in dirnames:
            p = Path(root) / name
            if p.is_symlink():
                print(f"refusing symlink directory in fixture: {p}", file=sys.stderr)
                raise SystemExit(2)
        for name in filenames:
            p = Path(root) / name
            if p.is_symlink():
                print(f"refusing symlink file in fixture: {p}", file=sys.stderr)
                raise SystemExit(2)


def _require_safe_inputs() -> tuple[Path, Path, str]:
    raw_data_dir = os.environ.get("MBTA_DATA_DIR")
    raw_warehouse = os.environ.get("MBTA_WAREHOUSE")
    if not raw_data_dir or not raw_warehouse:
        print(
            "MBTA_DATA_DIR and MBTA_WAREHOUSE must both be set",
            file=sys.stderr,
        )
        raise SystemExit(2)

    data_dir = Path(raw_data_dir).resolve()
    warehouse = Path(raw_warehouse).resolve()

    for label, path in (("MBTA_DATA_DIR", data_dir), ("MBTA_WAREHOUSE", warehouse)):
        if not _is_allowed_path(path):
            print(
                f"refusing {label} outside temp directory, RUNNER_TEMP, or .briefs: {path}",
                file=sys.stderr,
            )
            raise SystemExit(2)

    if not data_dir.is_dir():
        print(f"MBTA_DATA_DIR does not exist or is not a directory: {data_dir}", file=sys.stderr)
        raise SystemExit(2)
    if not warehouse.is_file():
        print(f"MBTA_WAREHOUSE does not exist: {warehouse}", file=sys.stderr)
        raise SystemExit(2)

    _require_no_symlinks(data_dir)

    dbt_bin = shutil.which("dbt")
    if dbt_bin is None:
        print("dbt executable not found on PATH", file=sys.stderr)
        raise SystemExit(2)

    try:
        with duckdb.connect(str(warehouse), read_only=True) as con:
            row = con.execute(
                "select count(*) from staging.stg_static__routes where route_id = 'fixture-route'"
            ).fetchone()
    except duckdb.Error as exc:
        print(f"failed to verify synthetic fixture warehouse {warehouse}: {exc}", file=sys.stderr)
        raise SystemExit(2) from exc

    if row is None or row[0] < 1:
        print(
            f"refusing warehouse without synthetic fixture-route row: {warehouse}",
            file=sys.stderr,
        )
        raise SystemExit(2)

    return data_dir, warehouse, dbt_bin


def _copy_fixture(data_dir: Path, warehouse: Path, scratch_dir: Path) -> tuple[Path, Path]:
    copied_data_dir = scratch_dir / "fixture"
    shutil.copytree(data_dir, copied_data_dir)
    if warehouse.is_relative_to(data_dir):
        copied_warehouse = copied_data_dir / warehouse.relative_to(data_dir)
    else:
        copied_warehouse = scratch_dir / warehouse.name
        shutil.copy2(warehouse, copied_warehouse)
    return copied_data_dir, copied_warehouse


def _run_dbt(
    dbt_bin: str,
    args: list[str],
    data_dir: Path,
    warehouse: Path,
) -> subprocess.CompletedProcess[str]:
    env = os.environ | {
        "MBTA_DATA_DIR": str(data_dir),
        "MBTA_WAREHOUSE": str(warehouse),
        "DBT_PROFILES_DIR": ".",
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    }
    return subprocess.run(
        [dbt_bin, *args],
        cwd=DBT_DIR,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


def _tail_lines(proc: subprocess.CompletedProcess[str], limit: int = 30) -> str:
    combined = "\n".join(part for part in (proc.stdout, proc.stderr) if part)
    lines = combined.splitlines()
    return "\n".join(lines[-limit:])


def _classify_test_result(
    target_dir: Path, expected_test_name: str, returncode: int
) -> tuple[str, str]:
    """Inspect dbt run_results.json: verify pass, failure with rows, or execution error."""
    run_results_path = target_dir / "run_results.json"
    if not run_results_path.is_file():
        return "error", f"missing {run_results_path}"

    try:
        data = json.loads(run_results_path.read_text(encoding="utf-8"))
    except Exception as exc:
        return "error", f"failed to read run_results.json: {exc}"

    results = data.get("results")
    if not results or not isinstance(results, list):
        return "error", "no results list in run_results.json"

    matching = [r for r in results if r.get("unique_id", "").endswith(f".{expected_test_name}")]
    if not matching:
        return "error", f"no result for test {expected_test_name} in run_results.json"

    result = matching[0]
    status = result.get("status")
    failures = result.get("failures")
    message = result.get("message")

    if status == "pass":
        if failures == 0 and returncode == 0:
            return "pass", "failures=0"
        return "error", f"pass result inconsistent with failures={failures}, exit={returncode}"
    if status in ("fail", "warn"):
        if failures is not None and failures > 0 and returncode != 0:
            return "fail", f"failures={failures}"
        detail = f"test status {status} inconsistent with failures={failures}, exit={returncode}"
        return "error", detail
    if status == "error":
        return "error", f"dbt error: {message}"

    return "error", f"unexpected status: {status}"


def _run_case(case: MutationCase, data_dir: Path, warehouse: Path, dbt_bin: str) -> bool:
    scratch_dir = Path(tempfile.mkdtemp(prefix="quality-checks-"))
    target_dir = scratch_dir / "dbt_target"
    try:
        copied_data_dir, copied_warehouse = _copy_fixture(data_dir, warehouse, scratch_dir)
        case.mutate(copied_data_dir, copied_warehouse)

        if case.rebuild_fetch_log:
            rebuild_args = ["run", "--select", "stg_fetch_log", "--no-partial-parse"]
            rebuild = _run_dbt(dbt_bin, rebuild_args, copied_data_dir, copied_warehouse)
            if rebuild.returncode != 0:
                print(f"FAIL {case.name}")
                print(f"command: {' '.join([dbt_bin, *rebuild_args])}")
                print(_tail_lines(rebuild))
                return False

        test_args = [
            "test",
            "--target-path",
            str(target_dir),
            "--select",
            case.test_name,
            "--warn-error",
            "--no-partial-parse",
        ]
        result = _run_dbt(dbt_bin, test_args, copied_data_dir, copied_warehouse)

        outcome, detail = _classify_test_result(target_dir, case.test_name, result.returncode)
        expected_outcome = "pass" if case.expect_pass else "fail"

        if outcome == expected_outcome:
            print(f"ok {case.name}")
            return True

        print(f"FAIL {case.name}")
        print(f"command: {' '.join([dbt_bin, *test_args])}")
        print(f"expected outcome '{expected_outcome}', got '{outcome}' ({detail})")
        print(f"exit code: {result.returncode}")
        print(_tail_lines(result))
        return False
    finally:
        shutil.rmtree(scratch_dir, ignore_errors=True)


def _fetch_log_row(
    feed: str,
    attempt_at: int,
    *,
    outcome: str,
    stale: bool | None,
    status: int = 200,
    error: str | None = None,
    header_ts: int | None = None,
) -> dict[str, object]:
    return {
        "feed": feed,
        "attempt": 1,
        "attempt_at": float(attempt_at),
        "status": status,
        "bytes": 0,
        "latency_ms": 0,
        "error": error,
        "header_ts": header_ts,
        "stale": stale,
        "outcome": outcome,
    }


def _sql_mutate(warehouse: Path, query: str, params: tuple[object, ...] = ()) -> None:
    with duckdb.connect(str(warehouse)) as con:
        con.execute(query, params)


def _set_vp_coverage(warehouse: Path, start_ts: int, end_ts: int, fresh_successes: int) -> None:
    _sql_mutate(
        warehouse,
        """
        update intermediate.int_feed_coverage
        set fresh_successes = ?
        where feed = 'VehiclePositions'
          and minute_ts >= ?
          and minute_ts < ?
        """,
        (fresh_successes, start_ts, end_ts),
    )


def _mutate_coverage_exact_09(_data_dir: Path, warehouse: Path) -> None:
    _set_vp_coverage(warehouse, JUDGED_EPOCH, JUDGED_EPOCH + 6 * SECONDS_PER_MINUTE, 0)


def _mutate_coverage_below_09(_data_dir: Path, warehouse: Path) -> None:
    _set_vp_coverage(warehouse, JUDGED_EPOCH, JUDGED_EPOCH + 6 * SECONDS_PER_MINUTE, 0)
    _set_vp_coverage(
        warehouse,
        JUDGED_EPOCH + 6 * SECONDS_PER_MINUTE,
        JUDGED_EPOCH + 7 * SECONDS_PER_MINUTE,
        1,
    )


def _mutate_coverage_open_hour(_data_dir: Path, warehouse: Path) -> None:
    _set_vp_coverage(warehouse, OPEN_EPOCH, OPEN_EPOCH + 3600, 0)


def _mutate_coverage_empty(_data_dir: Path, warehouse: Path) -> None:
    _sql_mutate(warehouse, "delete from intermediate.int_feed_coverage")


def _mutate_coverage_failed_closes_hour(data_dir: Path, warehouse: Path) -> None:
    _mutate_coverage_open_hour(data_dir, warehouse)
    day_dir = data_dir / "fetch_log" / "date=2026-11-25"
    log_files = sorted(day_dir.glob("*.jsonl"))
    target = log_files[0] if log_files else day_dir / "quality.jsonl"
    row = _fetch_log_row(
        "VehiclePositions",
        FAILED_AT,
        outcome="failed",
        stale=None,
        status=500,
        error="mutation failed",
    )
    with target.open("a", encoding="utf-8") as handle:
        handle.write(json.dumps(row) + "\n")


def _write_stale_day(data_dir: Path, *, stale_vp: int, include_other_feeds: bool) -> None:
    day_dir = data_dir / "fetch_log" / "date=2026-11-26"
    day_dir.mkdir(parents=True, exist_ok=True)
    rows = [
        _fetch_log_row(
            "VehiclePositions",
            STALE_SYNTHETIC_EPOCH,
            outcome="written",
            stale=index < stale_vp,
            header_ts=STALE_SYNTHETIC_EPOCH,
        )
        for index in range(20)
    ]
    if include_other_feeds:
        rows.append(
            _fetch_log_row(
                "TripUpdates",
                STALE_SYNTHETIC_EPOCH,
                outcome="written",
                stale=False,
                header_ts=STALE_SYNTHETIC_EPOCH,
            )
        )
        rows.append(
            _fetch_log_row(
                "Alerts",
                STALE_SYNTHETIC_EPOCH,
                outcome="unchanged",
                stale=False,
                status=304,
            )
        )
    target = day_dir / "quality.jsonl"
    target.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")


def _mutate_trip_match_unmatched(_data_dir: Path, warehouse: Path) -> None:
    _sql_mutate(
        warehouse,
        "delete from staging.stg_static__trips where trip_id = 'fixture-trip-00'",
    )


def _mutate_trip_match_exclusions(_data_dir: Path, warehouse: Path) -> None:
    _sql_mutate(
        warehouse,
        """
        insert into staging.stg_vehicle_positions (
            header_ts,
            entity_id,
            trip__trip_id,
            trip__start_date,
            trip__schedule_relationship,
            vehicle__id
        ) values
            (?, 'added-entity', 'fixture-added-trip', '20261125', 'ADDED', 'added-vehicle'),
            (?, 'null-entity', null, null, 'SCHEDULED', 'null-vehicle')
        """,
        (SERVICE_EPOCH, SERVICE_EPOCH),
    )


def _clear_observed_trips(_data_dir: Path, warehouse: Path) -> None:
    _sql_mutate(warehouse, "delete from staging.stg_vehicle_positions")


def _set_uncertainty(warehouse: Path, uncertainty_s: int) -> None:
    _sql_mutate(
        warehouse,
        """
        update intermediate.int_stop_crossings
        set crossing_uncertainty_s = ?
        where service_date = date '2026-11-25'
        """,
        (uncertainty_s,),
    )


def _vp_parquet_path(data_dir: Path, date_str: str) -> Path:
    return data_dir / "silver" / "VehiclePositions" / f"date={date_str}" / "hour=12.parquet"


def _write_vp_hour(path: Path, count: int, start_ts: int) -> None:
    escaped = str(path).replace("'", "''")
    with duckdb.connect(":memory:") as con:
        con.execute(
            f"copy (select cast({start_ts} + i as bigint) as header_ts "
            f"from range(0, {count}) as t(i)) to '{escaped}' (format parquet)"
        )


def _set_volume_pair(data_dir: Path, current_count: int | None, prior_count: int) -> None:
    current_path = _vp_parquet_path(data_dir, "2026-11-25")
    if current_count is None:
        current_path.unlink()
    else:
        _write_vp_hour(current_path, current_count, SERVICE_EPOCH)
    _write_vp_hour(_vp_parquet_path(data_dir, "2026-11-18"), prior_count, PRIOR_EPOCH)


CASES: tuple[MutationCase, ...] = (
    # Coverage
    MutationCase(
        "coverage exact 0.9 passes",
        "assert_feed_coverage",
        True,
        _mutate_coverage_exact_09,
    ),
    MutationCase(
        "coverage below 0.9 fails",
        "assert_feed_coverage",
        False,
        _mutate_coverage_below_09,
    ),
    MutationCase(
        "coverage open hour ignored",
        "assert_feed_coverage",
        True,
        _mutate_coverage_open_hour,
    ),
    MutationCase(
        "coverage empty window fails",
        "assert_feed_coverage",
        False,
        _mutate_coverage_empty,
    ),
    MutationCase(
        "coverage failed attempt closes hour",
        "assert_feed_coverage",
        False,
        _mutate_coverage_failed_closes_hour,
        rebuild_fetch_log=True,
    ),
    # Stale share
    MutationCase(
        "stale at 5 percent passes",
        "assert_stale_share",
        True,
        lambda d, _w: _write_stale_day(d, stale_vp=1, include_other_feeds=True),
        rebuild_fetch_log=True,
    ),
    MutationCase(
        "stale above 5 percent fails",
        "assert_stale_share",
        False,
        lambda d, _w: _write_stale_day(d, stale_vp=2, include_other_feeds=True),
        rebuild_fetch_log=True,
    ),
    MutationCase(
        "stale missing feed fails",
        "assert_stale_share",
        False,
        lambda d, _w: _write_stale_day(d, stale_vp=1, include_other_feeds=False),
        rebuild_fetch_log=True,
    ),
    # Trip match
    MutationCase(
        "trip match unmatched fails",
        "assert_trip_match_rate",
        False,
        _mutate_trip_match_unmatched,
    ),
    MutationCase(
        "trip match exclusions pass",
        "assert_trip_match_rate",
        True,
        _mutate_trip_match_exclusions,
    ),
    MutationCase(
        "trip match no observed fails",
        "assert_trip_match_rate",
        False,
        _clear_observed_trips,
    ),
    # Uncertainty
    MutationCase(
        "uncertainty 45 passes",
        "assert_crossing_uncertainty_p90",
        True,
        lambda _d, w: _set_uncertainty(w, 45),
    ),
    MutationCase(
        "uncertainty 46 fails",
        "assert_crossing_uncertainty_p90",
        False,
        lambda _d, w: _set_uncertainty(w, 46),
    ),
    MutationCase(
        "uncertainty no crossings fails",
        "assert_crossing_uncertainty_p90",
        False,
        lambda _d, w: _sql_mutate(
            w, "delete from intermediate.int_stop_crossings where service_date = date '2026-11-25'"
        ),
    ),
    MutationCase(
        "uncertainty no observed skips",
        "assert_crossing_uncertainty_p90",
        True,
        _clear_observed_trips,
    ),
    # Row volume
    MutationCase(
        "volume 0.6 passes",
        "assert_silver_row_volume",
        True,
        lambda d, _w: _set_volume_pair(d, 60, 100),
    ),
    MutationCase(
        "volume below 0.6 fails",
        "assert_silver_row_volume",
        False,
        lambda d, _w: _set_volume_pair(d, 59, 100),
    ),
    MutationCase(
        "volume 1.4 passes",
        "assert_silver_row_volume",
        True,
        lambda d, _w: _set_volume_pair(d, 140, 100),
    ),
    MutationCase(
        "volume above 1.4 fails",
        "assert_silver_row_volume",
        False,
        lambda d, _w: _set_volume_pair(d, 141, 100),
    ),
    MutationCase(
        "volume missing current fails",
        "assert_silver_row_volume",
        False,
        lambda d, _w: _set_volume_pair(d, None, 100),
    ),
    MutationCase(
        "volume missing prior skips",
        "assert_silver_row_volume",
        True,
        lambda d, _w: _vp_parquet_path(d, "2026-11-18").unlink(),
    ),
)


def main() -> int:
    """Run every mutation case against copies of the synthetic fixture."""
    data_dir, warehouse, dbt_bin = _require_safe_inputs()
    start = time.monotonic()
    passed = 0
    for case in CASES:
        if _run_case(case, data_dir, warehouse, dbt_bin):
            passed += 1
    elapsed = time.monotonic() - start
    total = len(CASES)
    print(f"{passed}/{total} cases ok in {elapsed:.1f}s")
    return 0 if passed == total else 1


if __name__ == "__main__":
    raise SystemExit(main())
