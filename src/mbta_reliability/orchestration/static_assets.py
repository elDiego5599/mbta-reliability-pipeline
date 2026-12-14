"""Dagster orchestration for the daily static GTFS version sync."""

from collections.abc import Iterator
from datetime import UTC, datetime

import httpx
from dagster import (
    AssetExecutionContext,
    AssetKey,
    AssetOut,
    AssetSelection,
    DefaultScheduleStatus,
    MaterializeResult,
    MetadataValue,
    ResourceParam,
    ScheduleDefinition,
    define_asset_job,
    multi_asset,
    resource,
)

from mbta_reliability.orchestration.shadow_paths import (
    DEFAULT_DAGSTER_STATIC_DATA_DIR,
    dagster_static_data_dir,
)
from mbta_reliability.poller import USER_AGENT
from mbta_reliability.static import (
    STATIC_HTTP_TIMEOUT_S,
    static_dir,
    sync_static,
    version_dir,
)

DEFAULT_STATIC_SHADOW_DATA_DIR = DEFAULT_DAGSTER_STATIC_DATA_DIR
_static_data_dir = dagster_static_data_dir

STATIC_SOURCE_TABLES = (
    "calendar",
    "calendar_dates",
    "route_patterns",
    "routes",
    "shapes",
    "stop_times",
    "stops",
    "trips",
    "versions",
)


@resource
def static_http_client(_context) -> Iterator[httpx.Client]:
    """Create the same bounded HTTP client used by the static CLI."""
    with httpx.Client(
        timeout=STATIC_HTTP_TIMEOUT_S,
        headers={"User-Agent": USER_AGENT},
    ) as client:
        yield client


@multi_asset(
    name="static_gtfs",
    outs={table: AssetOut(key=AssetKey(["static", table])) for table in STATIC_SOURCE_TABLES},
)
def static_gtfs(
    context: AssetExecutionContext,
    static_http_client: ResourceParam[httpx.Client],
) -> Iterator[MaterializeResult]:
    """Sync one static GTFS version without replacing previously stored versions."""
    data_dir = dagster_static_data_dir()
    result = sync_static(
        static_http_client,
        data_dir,
        now=lambda: datetime.now(UTC),
    )
    target = version_dir(data_dir, result.sha12)
    versions_path = static_dir(data_dir) / "versions.parquet"
    context.log.info(
        "Static GTFS %s: feed_version=%s sha12=%s",
        result.outcome,
        result.feed_version,
        result.sha12,
    )
    shared_metadata = {
        "outcome": result.outcome,
        "sha12": result.sha12,
        "feed_version": result.feed_version,
        "tables": result.tables,
        "version_path": MetadataValue.path(str(target)),
        "versions_path": MetadataValue.path(str(versions_path)),
    }
    for table in STATIC_SOURCE_TABLES:
        yield MaterializeResult(
            asset_key=AssetKey(["static", table]),
            metadata=shared_metadata,
        )


STATIC_ASSETS = (static_gtfs,)
STATIC_DAILY_JOB = define_asset_job(
    name="static_daily_job",
    selection=AssetSelection.assets(*STATIC_ASSETS),
    tags={"static_sync": "daily"},
)
STATIC_DAILY_SCHEDULE = ScheduleDefinition(
    name="static_daily_schedule",
    job=STATIC_DAILY_JOB,
    cron_schedule="0 4 * * *",
    execution_timezone="America/Bogota",
    default_status=DefaultScheduleStatus.STOPPED,
)
