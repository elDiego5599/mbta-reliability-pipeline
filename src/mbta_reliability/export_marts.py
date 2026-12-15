"""Export DuckDB mart tables to ZSTD-compressed Parquet files."""

from __future__ import annotations

import argparse
import contextlib
import os
import re
import shutil
import sys
import tempfile
import uuid
from dataclasses import dataclass
from pathlib import Path

import duckdb
import pyarrow.parquet as pq

MART_SCHEMA = "marts"
MART_TABLES: tuple[str, ...] = (
    "dim_routes",
    "dim_stops",
    "fct_headways",
    "fct_schedule_adherence",
    "fct_segment_speeds",
    "agg_route_hour_reliability",
)

_IDENTIFIER_RE = re.compile(r"^[a-z_][a-z0-9_]*$")


@dataclass(frozen=True)
class ExportResult:
    """Summary of a single exported mart table."""

    table: str
    path: Path
    rows: int
    bytes_written: int


def _validate_identifier(name: str, kind: str) -> str:
    if not _IDENTIFIER_RE.fullmatch(name):
        raise ValueError(f"invalid {kind} identifier: {name!r}")
    return name


def _export_staged_tables(
    con: duckdb.DuckDBPyConnection,
    staging_dir: Path,
    schema: str,
    tables: tuple[str, ...],
) -> list[tuple[str, int, int]]:
    staged: list[tuple[str, int, int]] = []
    con.execute("BEGIN TRANSACTION")
    try:
        for table in tables:
            (staging_dir / table).mkdir(parents=True, exist_ok=True)
            target_file = staging_dir / table / f"{table}.parquet"
            row = con.execute(f"SELECT count(*) FROM {schema}.{table}").fetchone()
            if row is None:
                raise RuntimeError(f"failed to count rows for {schema}.{table}")
            expected_rows = int(row[0])

            escaped = str(target_file).replace("'", "''")
            con.execute(
                f"COPY (SELECT * FROM {schema}.{table}) "
                f"TO '{escaped}' (FORMAT PARQUET, COMPRESSION ZSTD)"
            )

            if not target_file.is_file():
                raise RuntimeError(f"exported file missing: {target_file}")
            size = target_file.stat().st_size
            if size <= 0:
                raise RuntimeError(f"exported file is empty: {target_file}")
            actual_rows = pq.ParquetFile(target_file).metadata.num_rows
            if actual_rows != expected_rows:
                raise RuntimeError(
                    f"row count mismatch for {schema}.{table}: "
                    f"expected {expected_rows}, got {actual_rows}"
                )
            staged.append((table, expected_rows, size))
        con.execute("COMMIT")
    except BaseException:
        with contextlib.suppress(duckdb.Error):
            con.execute("ROLLBACK")
        raise
    return staged


def _swap_staging_dir(staging_dir: Path, out_dir: Path) -> None:
    if out_dir.exists():
        backup_dir = (
            out_dir.parent / f".{out_dir.name}-backup-{os.getpid()}-{uuid.uuid4().hex[:8]}"
        )
        os.replace(out_dir, backup_dir)
        try:
            os.replace(staging_dir, out_dir)
        except BaseException:
            os.replace(backup_dir, out_dir)
            raise
        shutil.rmtree(backup_dir)
    else:
        os.replace(staging_dir, out_dir)


def export_marts(
    warehouse_path: Path,
    out_dir: Path,
    tables: tuple[str, ...] = MART_TABLES,
    schema: str = MART_SCHEMA,
) -> list[ExportResult]:
    """Export DuckDB mart tables to ZSTD Parquet files atomically."""
    if not warehouse_path.is_file():
        raise FileNotFoundError(f"warehouse not found: {warehouse_path}")

    _validate_identifier(schema, "schema")
    if not tables:
        raise ValueError("tables must not be empty")
    for table in tables:
        _validate_identifier(table, "table")

    out_dir.parent.mkdir(parents=True, exist_ok=True)
    staging_dir = Path(
        tempfile.mkdtemp(prefix=f".{out_dir.name}-staging-", dir=out_dir.parent)
    )

    try:
        con = duckdb.connect(str(warehouse_path), read_only=True)
        try:
            staged = _export_staged_tables(con, staging_dir, schema, tables)
        finally:
            con.close()

        _swap_staging_dir(staging_dir, out_dir)
        return [
            ExportResult(
                table=table,
                path=out_dir / table / f"{table}.parquet",
                rows=rows,
                bytes_written=size,
            )
            for table, rows, size in staged
        ]
    except BaseException:
        shutil.rmtree(staging_dir, ignore_errors=True)
        raise


def main(argv: list[str] | None = None) -> int:
    """CLI entry point for exporting DuckDB marts to Parquet."""
    parser = argparse.ArgumentParser(
        description="Export DuckDB mart tables to ZSTD-compressed Parquet files."
    )
    parser.add_argument(
        "--warehouse",
        type=Path,
        default=Path(os.environ.get("MBTA_WAREHOUSE", "data/warehouse.duckdb")),
        help="Path to the DuckDB warehouse file.",
    )
    parser.add_argument(
        "--out",
        type=Path,
        default=Path(os.environ.get("MBTA_DATA_DIR", "data")) / "marts",
        help="Output directory for exported mart Parquet files.",
    )
    args = parser.parse_args(argv)

    try:
        results = export_marts(args.warehouse, args.out)
    except (FileNotFoundError, ValueError, RuntimeError, duckdb.Error) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1

    total_rows = sum(r.rows for r in results)
    total_bytes = sum(r.bytes_written for r in results)
    for r in results:
        print(f"{r.table}: {r.rows} rows, {r.bytes_written} bytes -> {r.path}")
    print(f"exported {len(results)} tables ({total_rows} rows, {total_bytes} bytes)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
