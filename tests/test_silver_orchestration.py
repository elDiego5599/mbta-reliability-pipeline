import shutil
from datetime import UTC, datetime
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from dagster import (
    DagsterUnknownPartitionError,
    DefaultScheduleStatus,
    build_schedule_context,
    materialize,
)

from mbta_reliability.compact import main as compact_main
from mbta_reliability.orchestration import silver_assets
from mbta_reliability.orchestration.definitions import defs
from mbta_reliability.orchestration.shadow_paths import PRODUCTION_DATA_DIR
from mbta_reliability.orchestration.silver_assets import (
    SILVER_ASSETS,
    silver_hourly_schedule,
    silver_trip_updates,
    silver_vehicle_positions,
)
from mbta_reliability.silver import FEEDS, CompactionError, silver_path

FIXTURE_BRONZE = Path(__file__).parent / "fixtures" / "bronze"
CLI_NOW = datetime(2026, 11, 25, tzinfo=UTC)


def _copy_fixture_bronze(data_dir: Path) -> tuple[str, int]:
    partition = None
    for source in FIXTURE_BRONZE.glob("*/*.pb.zst"):
        timestamp = int(source.name.removesuffix(".pb.zst"))
        hour = datetime.fromtimestamp(timestamp, UTC)
        current_partition = hour.strftime("%Y-%m-%d-%H")
        assert partition in (None, current_partition)
        partition = current_partition
        target = (
            data_dir
            / "bronze"
            / source.parent.name
            / f"date={hour:%Y-%m-%d}"
            / f"hour={hour:%H}"
            / source.name
        )
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, target)
    assert partition is not None
    return partition, int(partition[-2:])


def test_dagster_shadow_matches_cli_and_replay_is_idempotent(tmp_path, monkeypatch):
    launchd_data = tmp_path / "launchd"
    shadow_data = tmp_path / "shadow"
    partition, hour = _copy_fixture_bronze(launchd_data)
    _copy_fixture_bronze(shadow_data)
    date = partition[:10]

    exit_code = compact_main(
        ["--data-dir", str(launchd_data), "--hour", f"{date}T{hour:02d}"],
        now=lambda: CLI_NOW,
    )
    assert exit_code == 0

    monkeypatch.setenv("MBTA_DAGSTER_DATA_DIR", str(shadow_data))
    result = materialize(SILVER_ASSETS, partition_key=partition)

    assert result.success
    for feed in FEEDS:
        expected = pq.read_table(silver_path(launchd_data, feed, date, hour))
        actual = pq.read_table(silver_path(shadow_data, feed, date, hour))
        assert actual.schema == expected.schema
        assert actual.to_pylist() == expected.to_pylist()

    first_outputs = {
        feed: silver_path(shadow_data, feed, date, hour).read_bytes() for feed in FEEDS
    }
    replay = materialize(SILVER_ASSETS, partition_key=partition)

    assert replay.success
    for feed in FEEDS:
        assert silver_path(shadow_data, feed, date, hour).read_bytes() == first_outputs[feed]


def test_silver_schedule_is_stopped_and_targets_previous_closed_hour():
    assert silver_hourly_schedule.default_status is DefaultScheduleStatus.STOPPED
    assert silver_hourly_schedule.cron_schedule == "5 * * * *"
    assert silver_hourly_schedule.execution_timezone == "UTC"

    tick = silver_hourly_schedule.evaluate_tick(
        build_schedule_context(
            repository_def=defs.get_repository_def(),
            scheduled_execution_time=datetime(2026, 12, 7, 12, 5, tzinfo=UTC),
        )
    )

    assert len(tick.run_requests) == 1
    assert tick.run_requests[0].partition_key == "2026-12-07-11"


def test_hour_without_bronze_is_a_successful_no_op(tmp_path, monkeypatch):
    data_dir = tmp_path / "empty"
    (data_dir / "bronze").mkdir(parents=True)
    monkeypatch.setenv("MBTA_DAGSTER_DATA_DIR", str(data_dir))

    result = materialize(SILVER_ASSETS, partition_key="2026-11-24-20")

    assert result.success
    assert not list(data_dir.rglob("*.parquet"))


def test_open_utc_hour_is_not_a_materializable_partition():
    open_partition = datetime.now(UTC).strftime("%Y-%m-%d-%H")

    with pytest.raises(DagsterUnknownPartitionError):
        materialize(SILVER_ASSETS, partition_key=open_partition)


def test_failed_compaction_can_be_reexecuted_safely(tmp_path, monkeypatch):
    data_dir = tmp_path / "shadow"
    partition, hour = _copy_fixture_bronze(data_dir)
    date = partition[:10]
    monkeypatch.setenv("MBTA_DAGSTER_DATA_DIR", str(data_dir))
    original_compact_hour = silver_assets.compact_hour
    failed = False

    def fail_once(data_dir, feed, date, hour):
        nonlocal failed
        if feed == "TripUpdates" and not failed:
            failed = True
            raise CompactionError("injected compaction failure")
        return original_compact_hour(data_dir, feed, date, hour)

    monkeypatch.setattr(silver_assets, "compact_hour", fail_once)
    failed_result = materialize(
        [silver_trip_updates], partition_key=partition, raise_on_error=False
    )

    assert not failed_result.success
    assert not silver_path(data_dir, "TripUpdates", date, hour).exists()

    replay = materialize([silver_trip_updates], partition_key=partition)

    assert replay.success
    assert silver_path(data_dir, "TripUpdates", date, hour).is_file()


def test_silver_asset_rejects_production_data_path_before_compaction(monkeypatch):
    calls = []
    monkeypatch.setenv("MBTA_DAGSTER_DATA_DIR", str(PRODUCTION_DATA_DIR))
    monkeypatch.setattr(silver_assets, "compact_hour", lambda *args: calls.append(args))

    result = materialize(
        [silver_vehicle_positions],
        partition_key="2026-11-24-20",
        raise_on_error=False,
    )

    assert not result.success
    assert calls == []
