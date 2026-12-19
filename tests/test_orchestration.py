import json
import subprocess
from datetime import UTC, date, datetime

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from dagster import (
    AllPartitionMapping,
    AssetKey,
    DefaultScheduleStatus,
    Definitions,
    Failure,
    in_process_executor,
)

from mbta_reliability.export_marts import MART_SCHEMA, MART_TABLES
from mbta_reliability.orchestration.definitions import (
    DBT_DAILY_JOB,
    DBT_DAILY_SCHEDULE,
    INTERMEDIATE_SELECT,
    STAGING_SELECT,
    _sync_marts_to_s3,
    defs,
    exported_marts,
    intermediate_assets,
    marts_assets,
    staging_assets,
)
from mbta_reliability.orchestration.quality_checks import (
    silver_missing_bronze_result,
    static_versions_valid_result,
    vehicle_positions_freshness_result,
)
from mbta_reliability.orchestration.silver_assets import (
    SILVER_ASSETS,
    SILVER_HOURLY_JOB,
    SILVER_HOURLY_PARTITIONS,
)
from mbta_reliability.orchestration.static_assets import (
    STATIC_DAILY_JOB,
    STATIC_SOURCE_TABLES,
)
from mbta_reliability.silver import silver_path
from mbta_reliability.static import VERSIONS_SCHEMA, static_dir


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
    } | {AssetKey(["exported_marts"])}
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


def test_silver_and_static_assets_are_linked_to_dbt_staging_models() -> None:
    graph = defs.resolve_asset_graph()

    silver_links = {
        "silver_vehicle_positions": AssetKey(["staging", "stg_vehicle_positions"]),
        "silver_trip_updates": AssetKey(["staging", "stg_trip_updates"]),
        "silver_alerts": AssetKey(["staging", "stg_alerts"]),
    }
    for silver_name, stg_key in silver_links.items():
        silver_key = AssetKey([silver_name])
        assert stg_key in graph.get(silver_key).child_keys
        assert silver_key in graph.get(stg_key).parent_keys

    assert len(STATIC_SOURCE_TABLES) == 9
    for table_name in STATIC_SOURCE_TABLES:
        static_key = AssetKey(["static", table_name])
        stg_key = AssetKey(["staging", f"stg_static__{table_name}"])
        assert graph.get(static_key).is_executable is True
        assert stg_key in graph.get(static_key).child_keys
        assert static_key in graph.get(stg_key).parent_keys

    assert graph.get(AssetKey(["ops", "fetch_log"])).is_executable is False


def test_hourly_silver_to_unpartitioned_dbt_uses_all_partition_mapping() -> None:
    graph = defs.resolve_asset_graph()
    mapping = graph.get_partition_mapping(
        AssetKey(["staging", "stg_vehicle_positions"]),
        AssetKey(["silver_vehicle_positions"]),
    )
    assert isinstance(mapping, AllPartitionMapping)

    selected = DBT_DAILY_JOB.selection.resolve(graph)
    assert not any(key.path[0].startswith("silver_") for key in selected)


def test_dbt_daily_job_uses_in_process_executor_and_concurrency_tags() -> None:
    assert DBT_DAILY_JOB.executor_def == in_process_executor
    assert DBT_DAILY_JOB.tags == {"duckdb_writer": "warehouse"}
    assert SILVER_HOURLY_JOB.tags == {"silver_compaction": "hourly"}
    assert STATIC_DAILY_JOB.tags == {"static_sync": "daily"}


def test_definitions_and_dbt_assets_protect_adhoc_ui_runs() -> None:
    assert defs.executor == in_process_executor
    for dbt_asset_def in (staging_assets, intermediate_assets, marts_assets, exported_marts):
        assert dbt_asset_def.op.tags.get("duckdb_writer") == "warehouse"


def _write_minimal_warehouse(db_path) -> None:
    con = duckdb.connect(str(db_path))
    try:
        con.execute(f"CREATE SCHEMA {MART_SCHEMA}")
        for table in MART_TABLES:
            con.execute(f"CREATE TABLE {MART_SCHEMA}.{table} (service_date DATE, val INTEGER)")
            con.execute(
                f"INSERT INTO {MART_SCHEMA}.{table} VALUES (?, ?)",
                [date(2026, 12, 19), 1],
            )
    finally:
        con.close()


def test_exported_marts_depends_on_all_mart_assets() -> None:
    spec = exported_marts.get_asset_spec()
    assert {dep.asset_key for dep in spec.deps} == set(marts_assets.keys)


def test_exported_marts_shadow_export_and_s3_guard(tmp_path, monkeypatch) -> None:
    shadow_data = tmp_path / "shadow-data"
    warehouse = tmp_path / "shadow.duckdb"
    _write_minimal_warehouse(warehouse)

    monkeypatch.setenv("MBTA_DAGSTER_MODE", "shadow")
    monkeypatch.setenv("MBTA_DAGSTER_DATA_DIR", str(shadow_data))
    monkeypatch.setenv("MBTA_WAREHOUSE", str(warehouse))
    monkeypatch.delenv("MBTA_S3_MARTS_URI", raising=False)

    called = []
    monkeypatch.setattr(subprocess, "run", lambda *a, **kw: called.append((a, kw)))

    result = exported_marts()
    assert not called
    out_dir = shadow_data / "marts"
    assert (out_dir / "marts_manifest.json").is_file()
    manifest = json.loads((out_dir / "marts_manifest.json").read_text(encoding="utf-8"))
    assert manifest["max_service_date"] == "2026-12-19"
    assert result.metadata["s3_synced"] is False
    assert result.metadata["tables"] == len(MART_TABLES)

    monkeypatch.setenv("MBTA_S3_MARTS_URI", "s3://example-bucket/marts")
    with pytest.raises(Failure, match="shadow mode"):
        exported_marts()


def test_sync_marts_to_s3_validation_and_command(tmp_path, monkeypatch) -> None:
    with pytest.raises(Failure, match="s3://"):
        _sync_marts_to_s3(tmp_path, "https://not-s3/bucket")

    commands = []

    def fake_ok(cmd, **kwargs):
        commands.append(cmd)
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(subprocess, "run", fake_ok)
    _sync_marts_to_s3(tmp_path, "s3://example-bucket/marts")
    assert commands == [
        [
            "aws",
            "s3",
            "sync",
            str(tmp_path),
            "s3://example-bucket/marts",
            "--delete",
            "--only-show-errors",
        ]
    ]

    monkeypatch.setattr(
        subprocess,
        "run",
        lambda cmd, **kwargs: subprocess.CompletedProcess(
            cmd, 1, stdout="", stderr="access denied"
        ),
    )
    with pytest.raises(Failure, match="access denied"):
        _sync_marts_to_s3(tmp_path, "s3://example-bucket/marts")


def test_static_versions_check_fails_on_missing_or_empty_parquet(tmp_path) -> None:
    missing = static_versions_valid_result(tmp_path)
    assert not missing.passed
    assert missing.severity.value == "ERROR"

    sdir = static_dir(tmp_path)
    sdir.mkdir(parents=True, exist_ok=True)
    versions_file = sdir / "versions.parquet"

    empty_table = pa.table(
        {field.name: pa.array([], type=field.type) for field in VERSIONS_SCHEMA},
        schema=VERSIONS_SCHEMA,
    )
    pq.write_table(empty_table, versions_file)
    empty_res = static_versions_valid_result(tmp_path)
    assert not empty_res.passed
    assert empty_res.severity.value == "ERROR"

    now = datetime(2026, 12, 1, 12, 0, tzinfo=UTC)
    valid_table = pa.table(
        {
            "sha12": ["abc123def456"],
            "sha256": ["abc123def456" * 5 + "abcd"],
            "feed_version": ["2026-12-01"],
            "feed_start_date": ["20261201"],
            "feed_end_date": ["20261231"],
            "zip_bytes": [1024],
            "etag": ['"e1"'],
            "last_modified": ["Mon, 01 Dec 2026 00:00:00 GMT"],
            "first_seen_at": [now],
            "last_checked_at": [now],
        },
        schema=VERSIONS_SCHEMA,
    )
    pq.write_table(valid_table, versions_file)
    valid_res = static_versions_valid_result(tmp_path)
    assert valid_res.passed
    assert valid_res.severity.value == "ERROR"

    specs = {spec.name: spec for d in defs.asset_checks for spec in d.check_specs}
    assert specs["static_versions_valid"].blocking is True
    assert specs["static_versions_valid"].asset_key == AssetKey(["static", "versions"])


def test_silver_missing_bronze_check(tmp_path) -> None:
    now = datetime(2026, 12, 1, 12, 15, tzinfo=UTC)
    clean_res = silver_missing_bronze_result(tmp_path, "VehiclePositions", now=now)
    assert clean_res.passed
    assert clean_res.severity.value == "WARN"

    fetch_log = tmp_path / "fetch_log" / "date=2026-12-01"
    fetch_log.mkdir(parents=True)
    closed_hour_ts = datetime(2026, 12, 1, 10, 30, tzinfo=UTC).timestamp()
    (fetch_log / "fetch.jsonl").write_text(
        f'{{"feed":"VehiclePositions","attempt_at":{closed_hour_ts},"outcome":"written"}}\n'
    )

    missing_res = silver_missing_bronze_result(tmp_path, "VehiclePositions", now=now)
    assert not missing_res.passed
    assert missing_res.severity.value == "WARN"

    spath = silver_path(tmp_path, "VehiclePositions", "2026-12-01", 10)
    spath.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.table({"x": [1]}), spath)

    present_res = silver_missing_bronze_result(tmp_path, "VehiclePositions", now=now)
    assert present_res.passed
    assert present_res.severity.value == "WARN"

    specs = {spec.name: spec for d in defs.asset_checks for spec in d.check_specs}
    for feed_asset in ("silver_vehicle_positions", "silver_trip_updates", "silver_alerts"):
        check_name = f"{feed_asset}_missing_bronze"
        assert check_name in specs
        assert specs[check_name].blocking is False
