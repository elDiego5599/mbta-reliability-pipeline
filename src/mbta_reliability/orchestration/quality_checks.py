"""Dagster checks for pipeline quality signals not represented as dbt tests."""

import json
from datetime import UTC, datetime
from pathlib import Path

import pyarrow.parquet as pq
from dagster import (
    AssetCheckResult,
    AssetCheckSeverity,
    AssetKey,
    MetadataValue,
    asset_check,
)

from mbta_reliability.compact import is_hour_closed
from mbta_reliability.orchestration.shadow_paths import (
    dagster_data_dir,
    dagster_static_data_dir,
)
from mbta_reliability.silver import silver_path
from mbta_reliability.static import static_dir
from mbta_reliability.status import freshness


def vehicle_positions_freshness_result(data_dir: Path, now: datetime) -> AssetCheckResult:
    """Evaluate VehiclePositions freshness at an injected clock and data path."""
    result = freshness(data_dir, now)
    metadata = {"age_seconds": result.age_s} if result.age_s is not None else {}
    return AssetCheckResult(
        passed=result.ok,
        severity=AssetCheckSeverity.WARN,
        metadata=metadata,
    )


@asset_check(
    asset=AssetKey(["staging", "stg_vehicle_positions"]),
    name="vehicle_positions_freshness",
    description=(
        "Diagnostic signal: the most recent successful VehiclePositions fetch "
        "is within five minutes."
    ),
    blocking=False,
)
def vehicle_positions_freshness() -> AssetCheckResult:
    data_dir = dagster_data_dir()
    return vehicle_positions_freshness_result(data_dir, datetime.now(UTC))


def static_versions_valid_result(data_dir: Path) -> AssetCheckResult:
    """Verify static/versions.parquet exists, is readable, and has valid version rows."""
    versions_path = static_dir(data_dir) / "versions.parquet"
    if not versions_path.is_file():
        return AssetCheckResult(
            passed=False,
            severity=AssetCheckSeverity.ERROR,
            metadata={"reason": "versions.parquet not found"},
        )
    try:
        rows = pq.read_table(versions_path).to_pylist()
    except Exception as exc:
        return AssetCheckResult(
            passed=False,
            severity=AssetCheckSeverity.ERROR,
            metadata={"reason": str(exc)},
        )
    valid = len(rows) >= 1 and all(
        bool(row.get("feed_version")) and bool(row.get("sha12")) for row in rows
    )
    return AssetCheckResult(
        passed=valid,
        severity=AssetCheckSeverity.ERROR,
        metadata={"row_count": len(rows)},
    )


@asset_check(
    asset=AssetKey(["static", "versions"]),
    name="static_versions_valid",
    description="Blocking check: static/versions.parquet is readable with >=1 valid row.",
    blocking=True,
)
def static_versions_valid() -> AssetCheckResult:
    data_dir = dagster_static_data_dir()
    return static_versions_valid_result(data_dir)


def silver_missing_bronze_result(
    data_dir: Path,
    feed: str,
    now: datetime | None = None,
) -> AssetCheckResult:
    """Warn if fetch_log has written rows for closed UTC hours whose silver file is missing."""
    current_time = now if now is not None else datetime.now(UTC)
    fetch_log_root = Path(data_dir) / "fetch_log"
    if not fetch_log_root.is_dir():
        return AssetCheckResult(
            passed=True,
            severity=AssetCheckSeverity.WARN,
            metadata={"checked_hours": 0, "missing_hours": MetadataValue.json([])},
        )

    written_hours: set[datetime] = set()
    for day_dir in sorted(p for p in fetch_log_root.glob("date=*") if p.is_dir()):
        for log_file in day_dir.glob("*.jsonl"):
            try:
                lines = log_file.open()
            except OSError:
                continue
            with lines:
                for line in lines:
                    try:
                        row = json.loads(line)
                    except ValueError:
                        continue
                    if row.get("feed") != feed or row.get("outcome") != "written":
                        continue
                    try:
                        ts = float(row["attempt_at"])
                    except (KeyError, TypeError, ValueError):
                        continue
                    hour_start = datetime.fromtimestamp(ts, UTC).replace(
                        minute=0, second=0, microsecond=0
                    )
                    if is_hour_closed(hour_start, current_time):
                        written_hours.add(hour_start)

    missing_hours = [
        hour_start.strftime("%Y-%m-%d-%H")
        for hour_start in sorted(written_hours)
        if not silver_path(data_dir, feed, f"{hour_start:%Y-%m-%d}", hour_start.hour).is_file()
    ]
    return AssetCheckResult(
        passed=len(missing_hours) == 0,
        severity=AssetCheckSeverity.WARN,
        metadata={
            "checked_hours": len(written_hours),
            "missing_hours": MetadataValue.json(missing_hours),
        },
    )


def _make_silver_missing_bronze_check(asset_name: str, feed: str):
    @asset_check(
        asset=AssetKey([asset_name]),
        name=f"{asset_name}_missing_bronze",
        description=(
            f"Diagnostic signal: closed UTC hours with written {feed} fetches have silver output."
        ),
        blocking=False,
    )
    def _check() -> AssetCheckResult:
        return silver_missing_bronze_result(dagster_data_dir(), feed)

    return _check


SILVER_MISSING_BRONZE_CHECKS = (
    _make_silver_missing_bronze_check("silver_vehicle_positions", "VehiclePositions"),
    _make_silver_missing_bronze_check("silver_trip_updates", "TripUpdates"),
    _make_silver_missing_bronze_check("silver_alerts", "Alerts"),
)
