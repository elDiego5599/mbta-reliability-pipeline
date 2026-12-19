from __future__ import annotations

import json
import os
import subprocess
from datetime import date, datetime
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from mbta_reliability.export_marts import MART_SCHEMA, MART_TABLES, ExportResult, export_marts, main

REPO_ROOT = Path(__file__).resolve().parents[1]
CHECK_MARTS_SCRIPT = REPO_ROOT / "dashboard" / "scripts" / "check_marts.mjs"


def _create_mart_warehouse(
    db_path: Path,
    tables: tuple[str, ...] = MART_TABLES,
    row_multiplier: int = 1,
) -> dict[str, int]:
    con = duckdb.connect(str(db_path))
    row_counts: dict[str, int] = {}
    try:
        con.execute(f"CREATE SCHEMA {MART_SCHEMA}")
        for idx, table in enumerate(tables, start=1):
            con.execute(
                f"""
                CREATE TABLE {MART_SCHEMA}.{table} (
                    id_str VARCHAR,
                    count_i32 INTEGER,
                    count_i64 BIGINT,
                    metric_f64 DOUBLE,
                    is_active BOOLEAN,
                    service_date DATE,
                    observed_at TIMESTAMP
                )
                """
            )
            num_rows = idx * row_multiplier
            for row_idx in range(num_rows):
                con.execute(
                    f"INSERT INTO {MART_SCHEMA}.{table} VALUES (?, ?, ?, ?, ?, ?, ?)",
                    [
                        f"{table}-{row_idx}",
                        row_idx + idx,
                        (row_idx + 1) * 10_000_000_000,
                        0.25 * (row_idx + 1),
                        row_idx % 2 == 0,
                        date(2026, 1, 1 + row_idx),
                        datetime(2026, 1, 1 + row_idx, 8, 30, 0),
                    ],
                )
            row_counts[table] = num_rows
    finally:
        con.close()
    return row_counts


def test_export_marts_happy_path(tmp_path: Path) -> None:
    warehouse = tmp_path / "warehouse.duckdb"
    out_dir = tmp_path / "marts"
    expected_counts = _create_mart_warehouse(warehouse)

    results = export_marts(warehouse, out_dir)

    assert len(results) == len(MART_TABLES)
    assert all(isinstance(r, ExportResult) for r in results)

    for result in results:
        expected_path = out_dir / result.table / f"{result.table}.parquet"
        assert result.path == expected_path
        assert expected_path.is_file()
        assert result.rows == expected_counts[result.table]
        assert result.bytes_written == expected_path.stat().st_size
        assert result.bytes_written > 0

        pf = pq.ParquetFile(expected_path)
        assert pf.metadata.num_rows == expected_counts[result.table]
        for col_idx in range(pf.metadata.num_columns):
            assert pf.metadata.row_group(0).column(col_idx).compression == "ZSTD"

        schema = pf.schema_arrow
        assert schema.field("id_str").type == pa.string()
        assert schema.field("count_i32").type == pa.int32()
        assert schema.field("count_i64").type == pa.int64()
        assert schema.field("metric_f64").type == pa.float64()
        assert schema.field("is_active").type == pa.bool_()
        assert schema.field("service_date").type == pa.date32()
        ts_type = schema.field("observed_at").type
        assert pa.types.is_timestamp(ts_type)
        assert ts_type.unit == "us"
        assert ts_type.tz is None


def test_export_marts_reexport_replaces_cleanly(tmp_path: Path) -> None:
    warehouse = tmp_path / "warehouse.duckdb"
    out_dir = tmp_path / "marts"
    _create_mart_warehouse(warehouse, row_multiplier=1)
    export_marts(warehouse, out_dir)

    stale_file = out_dir / "stale.txt"
    stale_file.write_text("stale", encoding="utf-8")

    warehouse.unlink()
    expected_counts = _create_mart_warehouse(warehouse, row_multiplier=2)
    results = export_marts(warehouse, out_dir)

    assert not stale_file.exists()
    for result in results:
        assert result.rows == expected_counts[result.table]
        assert pq.ParquetFile(result.path).metadata.num_rows == expected_counts[result.table]

    leftovers = [
        p.name
        for p in out_dir.parent.iterdir()
        if p.name.startswith(f".{out_dir.name}-staging-")
        or p.name.startswith(f".{out_dir.name}-backup-")
    ]
    assert leftovers == []


def test_export_marts_preserves_existing_out_dir_on_failure(tmp_path: Path) -> None:
    warehouse = tmp_path / "warehouse.duckdb"
    out_dir = tmp_path / "marts"
    out_dir.mkdir()
    sentinel = out_dir / "sentinel.txt"
    sentinel.write_text("keep me", encoding="utf-8")

    _create_mart_warehouse(warehouse, tables=MART_TABLES[:-1])

    with pytest.raises(duckdb.Error):
        export_marts(warehouse, out_dir)

    assert sentinel.is_file()
    assert sentinel.read_text(encoding="utf-8") == "keep me"
    leftovers = [
        p.name
        for p in out_dir.parent.iterdir()
        if p.name.startswith(f".{out_dir.name}-staging-")
        or p.name.startswith(f".{out_dir.name}-backup-")
    ]
    assert leftovers == []


def test_export_marts_validates_inputs(tmp_path: Path) -> None:
    warehouse = tmp_path / "warehouse.duckdb"
    _create_mart_warehouse(warehouse)
    out_dir = tmp_path / "marts"

    with pytest.raises(FileNotFoundError, match="warehouse not found"):
        export_marts(tmp_path / "missing.duckdb", out_dir)

    with pytest.raises(ValueError, match="tables must not be empty"):
        export_marts(warehouse, out_dir, tables=())

    with pytest.raises(ValueError, match="invalid schema identifier"):
        export_marts(warehouse, out_dir, schema="bad-schema")

    with pytest.raises(ValueError, match="invalid table identifier"):
        export_marts(warehouse, out_dir, tables=("dim_routes; DROP TABLE x",))


def test_cli_help(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exc_info:
        main(["--help"])
    assert exc_info.value.code == 0
    captured = capsys.readouterr()
    assert "--warehouse" in captured.out
    assert "--out" in captured.out


def test_cli_missing_warehouse(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    missing = tmp_path / "missing.duckdb"
    code = main(["--warehouse", str(missing), "--out", str(tmp_path / "marts")])
    assert code == 1
    captured = capsys.readouterr()
    assert "error:" in captured.err
    assert str(missing) in captured.err


def test_cli_happy_path(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    warehouse = tmp_path / "warehouse.duckdb"
    out_dir = tmp_path / "marts"
    _create_mart_warehouse(warehouse)

    code = main(["--warehouse", str(warehouse), "--out", str(out_dir)])
    assert code == 0
    captured = capsys.readouterr()
    for table in MART_TABLES:
        assert table in captured.out
        assert (out_dir / table / f"{table}.parquet").is_file()
    assert f"exported {len(MART_TABLES)} tables" in captured.out


def test_export_marts_writes_manifest(tmp_path: Path) -> None:
    warehouse = tmp_path / "warehouse.duckdb"
    out_dir = tmp_path / "marts"
    expected_counts = _create_mart_warehouse(warehouse)

    export_marts(warehouse, out_dir)

    manifest_path = out_dir / "marts_manifest.json"
    assert manifest_path.is_file()
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    assert manifest["exported_at_utc"].endswith("Z")
    assert manifest["max_service_date"] == "2026-01-06"
    assert set(manifest["tables"].keys()) == set(MART_TABLES)
    for table in MART_TABLES:
        assert manifest["tables"][table]["rows"] == expected_counts[table]
        assert manifest["tables"][table]["bytes_written"] > 0


def test_export_marts_manifest_none_without_agg_table(tmp_path: Path) -> None:
    warehouse = tmp_path / "warehouse.duckdb"
    out_dir = tmp_path / "marts"
    _create_mart_warehouse(warehouse, tables=("dim_routes",))

    export_marts(warehouse, out_dir, tables=("dim_routes",))

    manifest = json.loads((out_dir / "marts_manifest.json").read_text(encoding="utf-8"))
    assert manifest["max_service_date"] is None
    assert set(manifest["tables"].keys()) == {"dim_routes"}


def _run_check_marts(
    marts_dir: Path, link_path: Path, **extra_env: str
) -> subprocess.CompletedProcess[str]:
    env = {
        **os.environ,
        "MBTA_MARTS_DIR": str(marts_dir),
        "MBTA_MARTS_LINK_PATH": str(link_path),
    }
    env.pop("MBTA_MARTS_MAX_AGE_DAYS", None)
    env.pop("MBTA_MARTS_NOW_DATE", None)
    env.update(extra_env)
    return subprocess.run(
        ["node", str(CHECK_MARTS_SCRIPT)],
        capture_output=True,
        text=True,
        env=env,
        check=False,
    )


def test_check_marts_freshness_gate(tmp_path: Path) -> None:
    warehouse = tmp_path / "warehouse.duckdb"
    out_dir = tmp_path / "marts"
    link_path = tmp_path / "link"
    _create_mart_warehouse(warehouse)
    export_marts(warehouse, out_dir)
    manifest_path = out_dir / "marts_manifest.json"

    # Without MBTA_MARTS_MAX_AGE_DAYS, passes even if manifest is absent.
    saved_manifest = manifest_path.read_text(encoding="utf-8")
    manifest_path.unlink()
    res = _run_check_marts(out_dir, link_path)
    assert res.returncode == 0, res.stderr

    # With MBTA_MARTS_MAX_AGE_DAYS set and missing manifest, fails.
    res = _run_check_marts(
        out_dir, link_path, MBTA_MARTS_MAX_AGE_DAYS="3", MBTA_MARTS_NOW_DATE="2026-01-08"
    )
    assert res.returncode == 1
    assert "marts_manifest.json" in res.stderr

    # Restore manifest: max_service_date is 2026-01-06.
    manifest_path.write_text(saved_manifest, encoding="utf-8")
    res_fresh = _run_check_marts(
        out_dir, link_path, MBTA_MARTS_MAX_AGE_DAYS="3", MBTA_MARTS_NOW_DATE="2026-01-09"
    )
    assert res_fresh.returncode == 0, res_fresh.stderr

    res_stale = _run_check_marts(
        out_dir, link_path, MBTA_MARTS_MAX_AGE_DAYS="3", MBTA_MARTS_NOW_DATE="2026-01-10"
    )
    assert res_stale.returncode == 1
    assert "stale" in res_stale.stderr.lower()
