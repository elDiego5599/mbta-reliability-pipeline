"""Dagster asset graph for pipeline transformations."""

import os
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

from dagster import (
    AssetKey,
    AssetSelection,
    DefaultScheduleStatus,
    Definitions,
    ScheduleDefinition,
    define_asset_job,
    in_process_executor,
    resource,
)
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

from mbta_reliability.orchestration.quality_checks import (
    SILVER_MISSING_BRONZE_CHECKS,
    static_versions_valid,
    vehicle_positions_freshness,
)
from mbta_reliability.orchestration.shadow_paths import (
    dagster_mode,
    dagster_warehouse_environment,
    dagster_warehouse_path,
    validate_manifest_freshness,
)
from mbta_reliability.orchestration.silver_assets import (
    SILVER_ASSETS,
    SILVER_HOURLY_JOB,
    silver_hourly_schedule,
)
from mbta_reliability.orchestration.static_assets import (
    STATIC_ASSETS,
    STATIC_DAILY_JOB,
    STATIC_DAILY_SCHEDULE,
    static_http_client,
)

REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
DBT_PROJECT_DIR = REPOSITORY_ROOT / "dbt"
DBT_DAGSTER_PROFILES_DIR = DBT_PROJECT_DIR / "dagster_profiles"
DBT_PROJECT = DbtProject(
    project_dir=DBT_PROJECT_DIR,
    profiles_dir=DBT_DAGSTER_PROFILES_DIR,
    install_deps=False,
)

_SILVER_SOURCE_KEYS = {
    "vehicle_positions": AssetKey(["silver_vehicle_positions"]),
    "trip_updates": AssetKey(["silver_trip_updates"]),
    "alerts": AssetKey(["silver_alerts"]),
}


class MbtaDbtTranslator(DagsterDbtTranslator):
    """Link dbt silver sources to Dagster-native silver_* partitioned assets."""

    def get_asset_key(self, dbt_resource_props: Mapping[str, Any]) -> AssetKey:
        if (
            dbt_resource_props.get("resource_type") == "source"
            and dbt_resource_props.get("source_name") == "silver"
        ):
            name = dbt_resource_props.get("name")
            if name in _SILVER_SOURCE_KEYS:
                return _SILVER_SOURCE_KEYS[name]
        return super().get_asset_key(dbt_resource_props)


MBTA_DBT_TRANSLATOR = MbtaDbtTranslator()

with dagster_warehouse_environment(create_parent=False):
    if os.environ.get("MBTA_DAGSTER_REFRESH_MANIFEST") == "1" or (
        not DBT_PROJECT.manifest_path.exists() and dagster_mode() == "shadow"
    ):
        DBT_PROJECT.preparer.prepare(DBT_PROJECT)
    else:
        DBT_PROJECT.prepare_if_dev()
    if dagster_mode() == "production":
        validate_manifest_freshness(DBT_PROJECT_DIR, DBT_PROJECT.manifest_path, mode="production")


@resource
def shadow_dbt_resource(_context) -> Iterator[DbtCliResource]:
    """Run dbt with the validated absolute warehouse and data paths for the job lifetime."""
    with dagster_warehouse_environment():
        yield DbtCliResource(project_dir=DBT_PROJECT)


DBT_BUILD_ARGS = ["build", "--indirect-selection", "cautious"]
STAGING_SELECT = "path:models/staging assert_silver_row_volume assert_stale_share"
INTERMEDIATE_SELECT = (
    "path:models/intermediate assert_feed_coverage assert_trip_match_rate "
    "assert_crossing_uncertainty_p90"
)


def _shadow_dbt_cli(context, dbt: DbtCliResource):
    dagster_warehouse_path()
    return dbt.cli(DBT_BUILD_ARGS, context=context)


@dbt_assets(
    manifest=DBT_PROJECT.manifest_path,
    select=STAGING_SELECT,
    project=DBT_PROJECT,
    dagster_dbt_translator=MBTA_DBT_TRANSLATOR,
    op_tags={"duckdb_writer": "warehouse"},
)
def staging_assets(context, dbt: DbtCliResource):
    yield from _shadow_dbt_cli(context, dbt).stream()


@dbt_assets(
    manifest=DBT_PROJECT.manifest_path,
    select=INTERMEDIATE_SELECT,
    project=DBT_PROJECT,
    dagster_dbt_translator=MBTA_DBT_TRANSLATOR,
    op_tags={"duckdb_writer": "warehouse"},
)
def intermediate_assets(context, dbt: DbtCliResource):
    yield from _shadow_dbt_cli(context, dbt).stream()


@dbt_assets(
    manifest=DBT_PROJECT.manifest_path,
    select="path:models/marts",
    project=DBT_PROJECT,
    dagster_dbt_translator=MBTA_DBT_TRANSLATOR,
    op_tags={"duckdb_writer": "warehouse"},
)
def marts_assets(context, dbt: DbtCliResource):
    yield from _shadow_dbt_cli(context, dbt).stream()


DBT_DAILY_JOB = define_asset_job(
    name="dbt_daily_job",
    selection=AssetSelection.assets(staging_assets, intermediate_assets, marts_assets),
    executor_def=in_process_executor,
    tags={"duckdb_writer": "warehouse"},
)
DBT_DAILY_SCHEDULE = ScheduleDefinition(
    name="dbt_daily_schedule",
    job=DBT_DAILY_JOB,
    cron_schedule="40 4 * * *",
    execution_timezone="America/Bogota",
    default_status=DefaultScheduleStatus.STOPPED,
)


defs = Definitions(
    assets=[*SILVER_ASSETS, *STATIC_ASSETS, staging_assets, intermediate_assets, marts_assets],
    asset_checks=[
        vehicle_positions_freshness,
        static_versions_valid,
        *SILVER_MISSING_BRONZE_CHECKS,
    ],
    jobs=[SILVER_HOURLY_JOB, STATIC_DAILY_JOB, DBT_DAILY_JOB],
    schedules=[silver_hourly_schedule, STATIC_DAILY_SCHEDULE, DBT_DAILY_SCHEDULE],
    executor=in_process_executor,
    resources={
        "dbt": shadow_dbt_resource,
        "static_http_client": static_http_client,
    },
)
