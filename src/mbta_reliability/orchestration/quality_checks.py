"""Dagster checks for pipeline quality signals not represented as dbt tests."""

from datetime import UTC, datetime
from pathlib import Path

from dagster import AssetCheckResult, AssetCheckSeverity, AssetKey, asset_check

from mbta_reliability.orchestration.shadow_paths import dagster_data_dir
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
