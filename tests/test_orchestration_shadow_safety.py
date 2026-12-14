import os

import pytest
from dagster import Failure, build_resources

from mbta_reliability.orchestration import definitions, static_assets
from mbta_reliability.orchestration.shadow_paths import (
    DEFAULT_DAGSTER_DATA_DIR,
    DEFAULT_DAGSTER_STATIC_DATA_DIR,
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


def test_invalid_dagster_mode_is_rejected(monkeypatch):
    from mbta_reliability.orchestration import shadow_paths

    monkeypatch.setenv("MBTA_DAGSTER_MODE", "staging")
    with pytest.raises(Failure, match="MBTA_DAGSTER_MODE"):
        shadow_paths.dagster_mode()


def test_production_mode_requires_explicit_env_and_main_checkout(tmp_path, monkeypatch):
    from mbta_reliability.orchestration import shadow_paths

    main_root = tmp_path / "main-repo"
    main_root.mkdir()
    other_root = tmp_path / "worktree-repo"
    other_root.mkdir()
    prod_data = main_root / "data"
    prod_data.mkdir()
    prod_warehouse = prod_data / "warehouse.duckdb"

    monkeypatch.setenv("MBTA_DAGSTER_MODE", "production")

    # (c) non-main worktree raises Failure even with valid paths
    monkeypatch.setattr(shadow_paths, "REPOSITORY_ROOT", other_root)
    monkeypatch.setattr(shadow_paths, "_main_checkout_root", lambda: main_root)
    monkeypatch.setenv("MBTA_DAGSTER_DATA_DIR", str(prod_data))
    monkeypatch.setenv("MBTA_WAREHOUSE", str(prod_warehouse))
    monkeypatch.delenv("MBTA_DATA_DIR", raising=False)
    with pytest.raises(Failure, match="main checkout"):
        shadow_paths.dagster_data_dir()

    # Simulate main checkout
    monkeypatch.setattr(shadow_paths, "REPOSITORY_ROOT", main_root)

    # (a) unset MBTA_WAREHOUSE or MBTA_DAGSTER_DATA_DIR raises Failure
    monkeypatch.delenv("MBTA_WAREHOUSE", raising=False)
    with pytest.raises(Failure, match="MBTA_WAREHOUSE"):
        shadow_paths.dagster_warehouse_path()

    monkeypatch.setenv("MBTA_WAREHOUSE", str(prod_warehouse))
    monkeypatch.delenv("MBTA_DAGSTER_DATA_DIR", raising=False)
    with pytest.raises(Failure, match="MBTA_DAGSTER_DATA_DIR"):
        shadow_paths.dagster_data_dir()

    # (b) mismatched MBTA_DAGSTER_DATA_DIR vs MBTA_DATA_DIR raises Failure
    monkeypatch.setenv("MBTA_DAGSTER_DATA_DIR", str(prod_data))
    monkeypatch.setenv("MBTA_DATA_DIR", str(tmp_path / "other-data"))
    with pytest.raises(Failure, match="MBTA_DATA_DIR"):
        shadow_paths.dagster_data_dir()

    # (d) valid main-checkout production paths succeed and restore both env vars
    monkeypatch.setenv("MBTA_DATA_DIR", str(prod_data))
    assert shadow_paths.dagster_data_dir() == prod_data.resolve()
    assert shadow_paths.dagster_warehouse_path() == prod_warehouse.resolve()

    prev_wh = str(tmp_path / "prev.duckdb")
    prev_dd = str(prod_data)
    monkeypatch.setenv("MBTA_WAREHOUSE", prev_wh)
    monkeypatch.setenv("MBTA_DATA_DIR", prev_dd)
    monkeypatch.setattr(shadow_paths, "dagster_warehouse_path", lambda: prod_warehouse.resolve())

    with shadow_paths.dagster_warehouse_environment() as wh:
        assert wh == prod_warehouse.resolve()
        assert os.environ["MBTA_WAREHOUSE"] == str(prod_warehouse.resolve())
        assert os.environ["MBTA_DATA_DIR"] == str(prod_data.resolve())
    assert os.environ["MBTA_WAREHOUSE"] == prev_wh
    assert os.environ["MBTA_DATA_DIR"] == prev_dd

    def raise_in_env():
        with shadow_paths.dagster_warehouse_environment():
            assert os.environ["MBTA_DATA_DIR"] == str(prod_data.resolve())
            raise RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        raise_in_env()
    assert os.environ["MBTA_WAREHOUSE"] == prev_wh
    assert os.environ["MBTA_DATA_DIR"] == prev_dd


def test_manifest_freshness_validation(tmp_path):
    import json
    import time

    from mbta_reliability.orchestration.shadow_paths import validate_manifest_freshness

    dbt_dir = tmp_path / "dbt"
    models_dir = dbt_dir / "models" / "staging"
    models_dir.mkdir(parents=True)
    target_dir = dbt_dir / "target"
    target_dir.mkdir()

    project_yml = dbt_dir / "dbt_project.yml"
    sources_yml = models_dir / "_sources.yml"
    manifest_json = target_dir / "manifest.json"

    project_yml.write_text("name: mbta\n")
    sources_yml.write_text("version: 2\n")
    time.sleep(0.02)
    manifest_json.write_text(
        json.dumps(
            {
                "sources": {
                    "source.mbta.silver.vehicle_positions": {
                        "meta": {"external_location": "read_parquet('/data/silver/*.parquet')"}
                    }
                }
            }
        )
    )

    # Fresh manifest passes in both shadow and production
    validate_manifest_freshness(dbt_dir, manifest_json, mode="shadow")
    validate_manifest_freshness(dbt_dir, manifest_json, mode="production")

    # Stale manifest (source file newer than manifest.json) fails
    time.sleep(0.02)
    sources_yml.write_text("version: 2\n# updated\n")
    with pytest.raises(Failure, match="stale"):
        validate_manifest_freshness(dbt_dir, manifest_json, mode="shadow")

    # Temp external_location in production mode fails
    time.sleep(0.02)
    manifest_json.write_text(
        json.dumps(
            {
                "sources": {
                    "source.mbta.silver.vehicle_positions": {
                        "meta": {
                            "external_location": (
                                "read_parquet('/private/var/folders/xx/silver/*.parquet')"
                            )
                        }
                    }
                }
            }
        )
    )
    validate_manifest_freshness(dbt_dir, manifest_json, mode="shadow")
    with pytest.raises(Failure, match="temp"):
        validate_manifest_freshness(dbt_dir, manifest_json, mode="production")


def test_default_shadow_data_dir_is_unified() -> None:
    assert DEFAULT_DAGSTER_DATA_DIR == DEFAULT_DAGSTER_STATIC_DATA_DIR
    assert DEFAULT_DAGSTER_DATA_DIR.name == "shadow-data"


def test_main_checkout_root_uses_first_worktree_even_when_detached_or_branched(
    tmp_path, monkeypatch
) -> None:
    import subprocess

    from mbta_reliability.orchestration import shadow_paths

    primary = tmp_path / "primary-checkout"
    primary.mkdir()
    secondary = tmp_path / "secondary-worktree"
    secondary.mkdir()

    porcelain = (
        f"worktree {primary}\n"
        "HEAD abcdef1234567890\n"
        "detached\n"
        "\n"
        f"worktree {secondary}\n"
        "HEAD 1234567890abcdef\n"
        "branch refs/heads/feature/x\n"
    )
    monkeypatch.setattr(subprocess, "check_output", lambda *args, **kwargs: porcelain)

    assert shadow_paths._main_checkout_root() == primary.resolve()


def test_manifest_freshness_watches_macros_and_rejects_dagster_paths(tmp_path) -> None:
    import json
    import time

    from mbta_reliability.orchestration.shadow_paths import validate_manifest_freshness

    dbt_dir = tmp_path / "dbt"
    (dbt_dir / "models").mkdir(parents=True)
    macros_dir = dbt_dir / "macros"
    macros_dir.mkdir()
    tests_dir = dbt_dir / "tests"
    tests_dir.mkdir()
    profiles_dir = dbt_dir / "dagster_profiles"
    profiles_dir.mkdir()
    target_dir = dbt_dir / "target"
    target_dir.mkdir()

    (dbt_dir / "dbt_project.yml").write_text("name: mbta\n")
    macro_file = macros_dir / "custom.sql"
    macro_file.write_text("{% macro m() %}{% endmacro %}\n")
    manifest_json = target_dir / "manifest.json"
    time.sleep(0.02)
    manifest_json.write_text(json.dumps({"sources": {}}))

    validate_manifest_freshness(dbt_dir, manifest_json, mode="shadow")

    # Modifying a macro makes the manifest stale
    time.sleep(0.02)
    macro_file.write_text("{% macro m() %}select 1{% endmacro %}\n")
    with pytest.raises(Failure, match="stale"):
        validate_manifest_freshness(dbt_dir, manifest_json, mode="shadow")

    # .dagster external_location is rejected in production mode
    time.sleep(0.02)
    manifest_json.write_text(
        json.dumps(
            {
                "sources": {
                    "source.mbta.silver.vehicle_positions": {
                        "meta": {
                            "external_location": (
                                "read_parquet('/repo/.dagster/shadow-data/silver/*.parquet')"
                            )
                        }
                    }
                }
            }
        )
    )
    validate_manifest_freshness(dbt_dir, manifest_json, mode="shadow")
    with pytest.raises(Failure, match="temp"):
        validate_manifest_freshness(dbt_dir, manifest_json, mode="production")
