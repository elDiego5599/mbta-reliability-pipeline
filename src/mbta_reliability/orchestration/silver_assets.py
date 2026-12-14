"""Dagster orchestration for hourly silver compaction."""

from datetime import UTC, datetime, timedelta

import pyarrow.parquet as pq
from dagster import (
    AssetExecutionContext,
    AssetSelection,
    DefaultScheduleStatus,
    Failure,
    HourlyPartitionsDefinition,
    MaterializeResult,
    MetadataValue,
    RunRequest,
    ScheduleEvaluationContext,
    asset,
    define_asset_job,
    schedule,
)

from mbta_reliability.compact import is_hour_closed
from mbta_reliability.orchestration.shadow_paths import dagster_data_dir
from mbta_reliability.silver import compact_hour

SILVER_HOURLY_PARTITIONS = HourlyPartitionsDefinition(
    start_date=datetime(2026, 11, 24, tzinfo=UTC),
    timezone="UTC",
    fmt="%Y-%m-%d-%H",
)
PARTITION_FORMAT = "%Y-%m-%d-%H"


def _previous_closed_hour(context: ScheduleEvaluationContext) -> RunRequest:
    scheduled_at = context.scheduled_execution_time
    if scheduled_at is None:
        raise Failure("silver schedule requires a scheduled execution time")
    hour_start = scheduled_at.astimezone(UTC).replace(minute=0, second=0, microsecond=0)
    hour_start -= timedelta(hours=1)
    return RunRequest(partition_key=hour_start.strftime(PARTITION_FORMAT))


def _compact_feed(context: AssetExecutionContext, feed: str) -> MaterializeResult:
    hour_start = context.partition_time_window.start
    now = datetime.now(UTC)
    if not is_hour_closed(hour_start, now):
        raise Failure(f"UTC hour {context.partition_key} has not passed the close grace")

    data_dir = dagster_data_dir()
    result = compact_hour(data_dir, feed, f"{hour_start:%Y-%m-%d}", hour_start.hour)
    if result is None:
        context.log.info("No bronze snapshots for %s at %s", feed, context.partition_key)
        outcome = {"status": "no_bronze"}
    else:
        path, bronze_files = result
        rows = pq.read_metadata(path).num_rows
        context.log.info(
            "Compacted %s at %s: %s rows from %s bronze files",
            feed,
            context.partition_key,
            rows,
            bronze_files,
        )
        outcome = {
            "status": "written",
            "bronze_files": bronze_files,
            "rows": rows,
            "silver_path": str(path),
        }
    return MaterializeResult(
        metadata={
            "hour_utc": context.partition_key,
            "feed": feed,
            "feed_outcome": MetadataValue.json(outcome),
        }
    )


@asset(name="silver_vehicle_positions", partitions_def=SILVER_HOURLY_PARTITIONS)
def silver_vehicle_positions(context: AssetExecutionContext) -> MaterializeResult:
    """Compact one closed UTC hour of VehiclePositions snapshots."""
    return _compact_feed(context, "VehiclePositions")


@asset(name="silver_trip_updates", partitions_def=SILVER_HOURLY_PARTITIONS)
def silver_trip_updates(context: AssetExecutionContext) -> MaterializeResult:
    """Compact one closed UTC hour of TripUpdates snapshots."""
    return _compact_feed(context, "TripUpdates")


@asset(name="silver_alerts", partitions_def=SILVER_HOURLY_PARTITIONS)
def silver_alerts(context: AssetExecutionContext) -> MaterializeResult:
    """Compact one closed UTC hour of Alerts snapshots."""
    return _compact_feed(context, "Alerts")


SILVER_ASSETS = (silver_vehicle_positions, silver_trip_updates, silver_alerts)

SILVER_HOURLY_JOB = define_asset_job(
    name="silver_hourly_job",
    selection=AssetSelection.assets(*SILVER_ASSETS),
    tags={"silver_compaction": "hourly"},
)


@schedule(
    job=SILVER_HOURLY_JOB,
    cron_schedule="5 * * * *",
    execution_timezone="UTC",
    default_status=DefaultScheduleStatus.STOPPED,
)
def silver_hourly_schedule(context: ScheduleEvaluationContext) -> RunRequest:
    """Materialize the previous closed UTC hour; disabled until explicit cutover."""
    return _previous_closed_hour(context)
