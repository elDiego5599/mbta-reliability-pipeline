"""Dagster orchestration for the daily static GTFS version sync."""

import os
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path

import httpx
from dagster import (
    AssetExecutionContext,
    DefaultScheduleStatus,
    Failure,
    MaterializeResult,
    MetadataValue,
    ResourceParam,
    ScheduleDefinition,
    asset,
    define_asset_job,
    resource,
)

from mbta_reliability.poller import USER_AGENT
from mbta_reliability.static import (
    STATIC_HTTP_TIMEOUT_S,
    static_dir,
    sync_static,
    version_dir,
)

REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
PRODUCTION_DATA_DIR = REPOSITORY_ROOT / "data"
DEFAULT_STATIC_SHADOW_DATA_DIR = REPOSITORY_ROOT / ".dagster" / "static-shadow-data"


@resource
def static_http_client(_context) -> Iterator[httpx.Client]:
    """Create the same bounded HTTP client used by the static CLI."""
    with httpx.Client(
        timeout=STATIC_HTTP_TIMEOUT_S,
        headers={"User-Agent": USER_AGENT},
    ) as client:
        yield client


def _static_data_dir() -> Path:
    configured_data_dir = os.environ.get("MBTA_DATA_DIR")
    data_dir = Path(configured_data_dir) if configured_data_dir else DEFAULT_STATIC_SHADOW_DATA_DIR
    if data_dir.resolve().is_relative_to(PRODUCTION_DATA_DIR.resolve()):
        raise Failure("Dagster static shadow cannot write inside the production data directory")
    return data_dir


@asset(name="static_gtfs")
def static_gtfs(
    context: AssetExecutionContext,
    static_http_client: ResourceParam[httpx.Client],
) -> MaterializeResult:
    """Sync one static GTFS version without replacing previously stored versions."""
    data_dir = _static_data_dir()
    result = sync_static(
        static_http_client,
        data_dir,
        now=lambda: datetime.now(UTC),
    )
    target = version_dir(data_dir, result.sha12)
    context.log.info(
        "Static GTFS %s: feed_version=%s sha12=%s",
        result.outcome,
        result.feed_version,
        result.sha12,
    )
    return MaterializeResult(
        metadata={
            "outcome": result.outcome,
            "sha12": result.sha12,
            "feed_version": result.feed_version,
            "tables": result.tables,
            "version_path": MetadataValue.path(str(target)),
            "versions_path": MetadataValue.path(str(static_dir(data_dir) / "versions.parquet")),
        }
    )


STATIC_ASSETS = (static_gtfs,)
STATIC_DAILY_JOB = define_asset_job(
    name="static_daily_job",
    selection=STATIC_ASSETS,
)
STATIC_DAILY_SCHEDULE = ScheduleDefinition(
    name="static_daily_schedule",
    job=STATIC_DAILY_JOB,
    cron_schedule="0 4 * * *",
    execution_timezone="America/Bogota",
    default_status=DefaultScheduleStatus.STOPPED,
)
