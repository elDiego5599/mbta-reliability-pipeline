import os

import pytest
from dagster import Failure, build_resources

from mbta_reliability.orchestration import definitions, static_assets
from mbta_reliability.orchestration.shadow_paths import (
    DEFAULT_DAGSTER_DATA_DIR,
    DEFAULT_DAGSTER_WAREHOUSE,
    PRODUCTION_DATA_DIR,
    dagster_data_dir,
    dagster_warehouse_path,
)


def test_data_dir_defaults_to_shadow_even_if_cli_data_dir_is_production(
    monkeypatch,
):
    monkeypatch.delenv("MBTA_DAGSTER_DATA_DIR", raising=False)
    monkeypatch.setenv("MBTA_DATA_DIR", str(PRODUCTION_DATA_DIR))

    assert dagster_data_dir() == DEFAULT_DAGSTER_DATA_DIR.resolve()
    assert not dagster_data_dir().is_relative_to(PRODUCTION_DATA_DIR.resolve())


@pytest.mark.parametrize(
    "unsafe_path",
    [PRODUCTION_DATA_DIR, PRODUCTION_DATA_DIR / "silver"],
)
def test_data_dir_rejects_production_and_nested_paths(monkeypatch, unsafe_path):
    monkeypatch.setenv("MBTA_DAGSTER_DATA_DIR", str(unsafe_path))

    with pytest.raises(Failure, match="production data directory"):
        dagster_data_dir()


def test_data_dir_rejects_symlink_into_production(tmp_path, monkeypatch):
    production_link = tmp_path / "production-data"
    production_link.symlink_to(PRODUCTION_DATA_DIR, target_is_directory=True)
    monkeypatch.setenv("MBTA_DAGSTER_DATA_DIR", str(production_link))

    with pytest.raises(Failure, match="production data directory"):
        dagster_data_dir()


def test_warehouse_defaults_to_dagster_shadow(monkeypatch):
    monkeypatch.delenv("MBTA_WAREHOUSE", raising=False)

    assert dagster_warehouse_path() == DEFAULT_DAGSTER_WAREHOUSE.resolve()
    assert not dagster_warehouse_path().is_relative_to(PRODUCTION_DATA_DIR.resolve())


@pytest.mark.parametrize("raise_error", [False, True])
def test_warehouse_environment_restores_preexisting_value(tmp_path, monkeypatch, raise_error):
    from mbta_reliability.orchestration import shadow_paths

    previous = tmp_path / "previous.duckdb"
    shadow = tmp_path / "shadow" / "warehouse.duckdb"
    monkeypatch.setenv("MBTA_WAREHOUSE", str(previous))
    monkeypatch.setattr(shadow_paths, "dagster_warehouse_path", lambda: shadow)

    def raise_inside_context():
        with shadow_paths.dagster_warehouse_environment() as warehouse:
            assert warehouse == shadow
            assert os.environ["MBTA_WAREHOUSE"] == str(shadow)
            raise RuntimeError("sentinel")

    if raise_error:
        with pytest.raises(RuntimeError, match="sentinel"):
            raise_inside_context()
    else:
        with shadow_paths.dagster_warehouse_environment() as warehouse:
            assert warehouse == shadow
            assert os.environ["MBTA_WAREHOUSE"] == str(shadow)

    assert os.environ["MBTA_WAREHOUSE"] == str(previous)


@pytest.mark.parametrize(
    "unsafe_path",
    [
        PRODUCTION_DATA_DIR / "warehouse.duckdb",
        PRODUCTION_DATA_DIR / "nested" / "warehouse.duckdb",
    ],
)
def test_warehouse_rejects_production_paths(monkeypatch, unsafe_path):
    monkeypatch.setenv("MBTA_WAREHOUSE", str(unsafe_path))

    with pytest.raises(Failure, match="production data directory"):
        dagster_warehouse_path()


def test_warehouse_rejects_relative_path_to_production(monkeypatch):
    production_warehouse = PRODUCTION_DATA_DIR / "warehouse.duckdb"
    relative_path = os.path.relpath(
        production_warehouse,
        start=definitions.DBT_PROJECT_DIR,
    )
    monkeypatch.setenv("MBTA_WAREHOUSE", relative_path)

    with pytest.raises(Failure, match="production data directory"):
        dagster_warehouse_path()


def test_dbt_cli_rejects_production_warehouse_before_starting_dbt(monkeypatch):
    class DbtSpy:
        called = False

        def cli(self, args, *, context):
            self.called = True

    dbt = DbtSpy()
    monkeypatch.setenv("MBTA_WAREHOUSE", str(PRODUCTION_DATA_DIR / "warehouse.duckdb"))

    with pytest.raises(Failure, match="production data directory"):
        definitions._shadow_dbt_cli(None, dbt)

    assert not dbt.called


def test_dagster_dbt_uses_shadow_profile_by_default(monkeypatch):
    monkeypatch.delenv("MBTA_WAREHOUSE", raising=False)

    assert definitions.DBT_PROJECT.profiles_dir == (
        definitions.DBT_PROJECT_DIR / "dagster_profiles"
    )
    profile = definitions.DBT_PROJECT.profiles_dir / "profiles.yml"
    assert "env_var('MBTA_WAREHOUSE')" in profile.read_text()
    assert dagster_warehouse_path() == DEFAULT_DAGSTER_WAREHOUSE.resolve()


def test_dbt_debug_connects_to_the_validated_absolute_shadow_path(tmp_path, monkeypatch):
    from mbta_reliability.orchestration import shadow_paths

    monkeypatch.delenv("MBTA_WAREHOUSE", raising=False)
    monkeypatch.setattr(
        shadow_paths,
        "DEFAULT_DAGSTER_WAREHOUSE",
        tmp_path / "nested" / "warehouse.duckdb",
    )

    warehouse = (tmp_path / "nested" / "warehouse.duckdb").resolve()
    with build_resources({"dbt": definitions.shadow_dbt_resource}) as resources:
        assert os.environ["MBTA_WAREHOUSE"] == str(warehouse)
        assert warehouse.parent.is_dir()
        invocation = resources.dbt.cli(["debug"])
        invocation.wait()

    assert invocation.is_successful()
    assert warehouse.is_file()
    assert "MBTA_WAREHOUSE" not in os.environ


def test_static_guard_rejects_main_checkout_data_from_a_worktree(monkeypatch):
    monkeypatch.setenv("MBTA_DATA_DIR", str(PRODUCTION_DATA_DIR))

    with pytest.raises(Failure, match="production data directory"):
        static_assets._static_data_dir()
