from datetime import UTC, datetime

from dagster import AssetKey, DefaultScheduleStatus, Definitions

from mbta_reliability.orchestration.definitions import (
    DBT_DAILY_JOB,
    DBT_DAILY_SCHEDULE,
    INTERMEDIATE_SELECT,
    STAGING_SELECT,
    defs,
)
from mbta_reliability.orchestration.quality_checks import (
    vehicle_positions_freshness_result,
)
from mbta_reliability.orchestration.silver_assets import SILVER_ASSETS, SILVER_HOURLY_PARTITIONS


def test_dagster_definitions_are_loadable() -> None:
    Definitions.validate_loadable(defs)


def test_dbt_models_are_unpartitioned_full_history_assets() -> None:
    asset_specs = {spec.key.to_user_string(): spec for spec in defs.resolve_all_asset_specs()}

    assert "staging/stg_vehicle_positions" in asset_specs
    assert "intermediate/int_stop_crossings" in asset_specs
    assert "marts/fct_headways" in asset_specs
    dbt_specs = [
        spec
        for key, spec in asset_specs.items()
        if key.split("/", maxsplit=1)[0] in {"staging", "intermediate", "marts"}
    ]
    assert all(spec.partitions_def is None for spec in dbt_specs)
    assert {spec.key.to_user_string() for spec in SILVER_ASSETS} == {
        "silver_vehicle_positions",
        "silver_trip_updates",
        "silver_alerts",
    }
    assert all(
        asset_specs[spec.key.to_user_string()].partitions_def == SILVER_HOURLY_PARTITIONS
        for spec in SILVER_ASSETS
    )


def test_daily_schedule_materializes_the_complete_dbt_asset_graph() -> None:
    assert DBT_DAILY_SCHEDULE.cron_schedule == "40 4 * * *"
    assert DBT_DAILY_SCHEDULE.execution_timezone == "America/Bogota"
    assert DBT_DAILY_SCHEDULE.default_status is DefaultScheduleStatus.STOPPED

    expected_keys = {
        spec.key
        for spec in defs.resolve_all_asset_specs()
        if spec.key.path[0] in {"staging", "intermediate", "marts"}
    }
    selected_keys = DBT_DAILY_JOB.selection.resolve(defs.resolve_asset_graph())

    assert selected_keys == expected_keys


def test_only_error_severity_dbt_check_blocks_downstream_assets() -> None:
    checks = {spec.name: spec for asset_def in defs.assets for spec in asset_def.check_specs}

    assert checks["assert_trip_match_rate"].blocking
    assert not checks["assert_feed_coverage"].blocking
    assert not checks["assert_silver_row_volume"].blocking
    assert not checks["assert_stale_share"].blocking
    assert not checks["assert_crossing_uncertainty_p90"].blocking


def test_each_quality_dbt_check_is_selected_with_its_asset_group() -> None:
    staging_checks = {"assert_silver_row_volume", "assert_stale_share"}
    intermediate_checks = {
        "assert_feed_coverage",
        "assert_trip_match_rate",
        "assert_crossing_uncertainty_p90",
    }

    assert staging_checks <= set(STAGING_SELECT.split())
    assert intermediate_checks <= set(INTERMEDIATE_SELECT.split())


def test_vehicle_positions_freshness_is_a_non_blocking_warning() -> None:
    specs = [spec for definition in defs.asset_checks for spec in definition.check_specs]

    check = next(spec for spec in specs if spec.name == "vehicle_positions_freshness")
    assert not check.blocking
    assert check.asset_key == AssetKey(["staging", "stg_vehicle_positions"])


def test_vehicle_positions_freshness_check_fails_when_no_fetch_log_exists(
    tmp_path,
) -> None:
    result = vehicle_positions_freshness_result(tmp_path, datetime(2026, 11, 30, tzinfo=UTC))

    assert not result.passed
    assert result.severity.value == "WARN"


def test_vehicle_positions_freshness_check_passes_at_five_minute_boundary(
    tmp_path,
) -> None:
    fetch_log = tmp_path / "fetch_log" / "date=2026-11-30"
    fetch_log.mkdir(parents=True)
    now = datetime(2026, 11, 30, 12, 0, tzinfo=UTC)
    attempt_at = now.timestamp() - 300
    (fetch_log / "fetch.jsonl").write_text(
        f'{{"feed":"VehiclePositions","attempt_at":{attempt_at},"outcome":"written"}}\n'
    )

    result = vehicle_positions_freshness_result(tmp_path, now)

    assert result.passed
    assert result.severity.value == "WARN"
    assert result.metadata["age_seconds"].value == 300
