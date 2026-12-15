import os
import re
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def dbt_build_command(*args: str, env: dict[str, str] | None = None) -> str:
    base = {k: v for k, v in os.environ.items() if k != "MBTA_DATA_DIR"}
    result = subprocess.run(
        ["make", "-n", "dbt-build", *args],
        cwd=ROOT,
        env={**base, **(env or {})},
        capture_output=True,
        text=True,
        check=True,
    )
    return result.stdout


def assert_absolute_data_dir(command: str, suffix: str) -> None:
    match = re.search(r"MBTA_DATA_DIR=(\S+)", command)
    assert match, command
    value = match.group(1)
    assert Path(value).is_absolute(), value
    assert value.endswith(suffix), value


def test_dbt_build_sets_absolute_default_data_dir():
    assert_absolute_data_dir(dbt_build_command(), "/data")


def test_dbt_build_uses_absolute_overridden_data_dir():
    assert_absolute_data_dir(dbt_build_command("DATA_DIR=foo"), "/foo")


def test_dbt_build_keeps_data_dir_from_environment():
    command = dbt_build_command(env={"MBTA_DATA_DIR": "elsewhere"})
    assert_absolute_data_dir(command, "/elsewhere")


def export_marts_command(*args: str, env: dict[str, str] | None = None) -> str:
    stripped = {"MBTA_DATA_DIR", "MBTA_WAREHOUSE", "MARTS_DIR", "DATA_DIR"}
    base = {k: v for k, v in os.environ.items() if k not in stripped}
    result = subprocess.run(
        ["make", "-n", "export-marts", *args],
        cwd=ROOT,
        env={**base, **(env or {})},
        capture_output=True,
        text=True,
        check=True,
    )
    return result.stdout


def assert_export_paths(command: str, warehouse_suffix: str, out_suffix: str) -> None:
    wh_match = re.search(r"--warehouse\s+(\S+)", command)
    out_match = re.search(r"--out\s+(\S+)", command)
    assert wh_match, command
    assert out_match, command
    wh_val = wh_match.group(1)
    out_val = out_match.group(1)
    assert Path(wh_val).is_absolute(), wh_val
    assert Path(out_val).is_absolute(), out_val
    assert wh_val.endswith(warehouse_suffix), wh_val
    assert out_val.endswith(out_suffix), out_val


def test_export_marts_sets_absolute_default_paths():
    assert_export_paths(export_marts_command(), "/data/warehouse.duckdb", "/data/marts")


def test_export_marts_uses_overridden_data_dir():
    assert_export_paths(
        export_marts_command("DATA_DIR=custom_data"),
        "/custom_data/warehouse.duckdb",
        "/custom_data/marts",
    )


def test_export_marts_uses_overridden_warehouse_and_marts_dir():
    assert_export_paths(
        export_marts_command("MBTA_WAREHOUSE=alt/wh.duckdb", "MARTS_DIR=alt/out_marts"),
        "/alt/wh.duckdb",
        "/alt/out_marts",
    )
