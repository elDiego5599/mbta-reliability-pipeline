"""Dagster asset graph for pipeline transformations."""

from collections.abc import Iterator
from pathlib import Path

from dagster import (
    AssetSelection,
    DefaultScheduleStatus,
    Definitions,
    ScheduleDefinition,
    define_asset_job,
    resource,
)
from dagster_dbt import DbtCliResource, DbtProject, dbt_assets

from mbta_reliability.orchestration.quality_checks import vehicle_positions_freshness
from mbta_reliability.orchestration.shadow_paths import (
    dagster_warehouse_environment,
    dagster_warehouse_path,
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
with dagster_warehouse_environment(create_parent=False):
    DBT_PROJECT.prepare_if_dev()


@resource
def shadow_dbt_resource(_context) -> Iterator[DbtCliResource]:
    """Run dbt with the validated absolute warehouse path for the job lifetime."""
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
)
def staging_assets(context, dbt: DbtCliResource):
    yield from _shadow_dbt_cli(context, dbt).stream()


@dbt_assets(
    manifest=DBT_PROJECT.manifest_path,
    select=INTERMEDIATE_SELECT,
    project=DBT_PROJECT,
)
def intermediate_assets(context, dbt: DbtCliResource):
    yield from _shadow_dbt_cli(context, dbt).stream()


@dbt_assets(
    manifest=DBT_PROJECT.manifest_path,
    select="path:models/marts",
    project=DBT_PROJECT,
)
def marts_assets(context, dbt: DbtCliResource):
    yield from _shadow_dbt_cli(context, dbt).stream()


DBT_DAILY_JOB = define_asset_job(
    name="dbt_daily_job",
    selection=AssetSelection.assets(staging_assets, intermediate_assets, marts_assets),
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
    asset_checks=[vehicle_positions_freshness],
    jobs=[SILVER_HOURLY_JOB, STATIC_DAILY_JOB, DBT_DAILY_JOB],
    schedules=[silver_hourly_schedule, STATIC_DAILY_SCHEDULE, DBT_DAILY_SCHEDULE],
    resources={
        "dbt": shadow_dbt_resource,
        "static_http_client": static_http_client,
    },
)
