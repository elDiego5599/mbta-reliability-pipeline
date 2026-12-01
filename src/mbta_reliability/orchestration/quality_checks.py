"""Dagster checks for pipeline quality signals not represented as dbt tests."""

import os
from datetime import UTC, datetime
from pathlib import Path

from dagster import AssetCheckResult, AssetCheckSeverity, AssetKey, asset_check

from mbta_reliability.status import freshness


def vehicle_positions_freshness_result(data_dir: Path, now: datetime) -> AssetCheckResult:
    """Evaluate VehiclePositions freshness at an injected clock and data path."""
    result = freshness(data_dir, now)
    metadata = {"age_seconds": result.age_s} if result.age_s is not None else {}
    return AssetCheckResult(
        passed=result.ok,
        severity=AssetCheckSeverity.ERROR,
        metadata=metadata,
    )


@asset_check(
    asset=AssetKey(["staging", "stg_vehicle_positions"]),
    name="vehicle_positions_freshness",
    description="The most recent successful VehiclePositions fetch is within five minutes.",
    blocking=True,
)
def vehicle_positions_freshness() -> AssetCheckResult:
    data_dir = Path(os.environ.get("MBTA_DATA_DIR", "data"))
    return vehicle_positions_freshness_result(data_dir, datetime.now(UTC))
