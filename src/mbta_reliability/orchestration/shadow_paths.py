"""Resolve Dagster shadow/production paths and validate manifest freshness."""

import json
import os
import subprocess
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from dagster import Failure

REPOSITORY_ROOT = Path(__file__).resolve().parents[3]
DBT_PROJECT_DIR = REPOSITORY_ROOT / "dbt"
DEFAULT_DAGSTER_DATA_DIR = REPOSITORY_ROOT / ".dagster" / "silver-shadow-data"
DEFAULT_DAGSTER_STATIC_DATA_DIR = REPOSITORY_ROOT / ".dagster" / "static-shadow-data"
DEFAULT_DAGSTER_WAREHOUSE = REPOSITORY_ROOT / ".dagster" / "dbt-shadow" / "warehouse.duckdb"
ALLOWED_DAGSTER_MODES = frozenset({"shadow", "production"})
_WAREHOUSE_ENV_LOCK = threading.Lock()


def _main_checkout_root() -> Path:
    """Find the primary main checkout when Dagster is loaded from a worktree."""
    try:
        output = subprocess.check_output(
            ["git", "worktree", "list", "--porcelain"],
            cwd=REPOSITORY_ROOT,
            text=True,
            stderr=subprocess.DEVNULL,
        )
    except (OSError, subprocess.CalledProcessError):
        return REPOSITORY_ROOT

    for entry in output.split("\n\n"):
        lines = entry.splitlines()
        if "branch refs/heads/main" not in lines:
            continue
        worktree_line = next((line for line in lines if line.startswith("worktree ")), None)
        if worktree_line is not None:
            return Path(worktree_line.removeprefix("worktree ")).resolve()
    return REPOSITORY_ROOT


PRODUCTION_DATA_DIR = _main_checkout_root() / "data"


def dagster_mode() -> str:
    """Return the validated Dagster execution mode ('shadow' or 'production')."""
    mode = os.environ.get("MBTA_DAGSTER_MODE", "shadow").strip()
    if mode not in ALLOWED_DAGSTER_MODES:
        raise Failure(
            f"Invalid MBTA_DAGSTER_MODE={mode!r}; expected one of {sorted(ALLOWED_DAGSTER_MODES)}"
        )
    return mode


def _require_main_checkout() -> None:
    """Refuse production mode outside the primary main checkout."""
    if REPOSITORY_ROOT.resolve() != _main_checkout_root().resolve():
        raise Failure("Dagster production mode must run from the main checkout")


def require_shadow_path(path: Path, *, destination: str) -> Path:
    """Return a canonical path unless it is inside the production data tree."""
    resolved = path.resolve()
    production = PRODUCTION_DATA_DIR.resolve()
    if resolved == production or resolved.is_relative_to(production):
        raise Failure(
            f"Dagster {destination} must use a shadow path outside the production data directory"
        )
    return resolved


def _production_data_dir() -> Path:
    """Resolve and validate the explicit production data directory."""
    _require_main_checkout()
    configured = os.environ.get("MBTA_DAGSTER_DATA_DIR")
    if configured is None or not configured.strip():
        raise Failure("MBTA_DAGSTER_DATA_DIR must be explicitly set in production mode")
    resolved = Path(configured).resolve()

    cli_data_dir = os.environ.get("MBTA_DATA_DIR")
    if (
        cli_data_dir is not None
        and cli_data_dir.strip()
        and Path(cli_data_dir).resolve() != resolved
    ):
        raise Failure("MBTA_DATA_DIR must match MBTA_DAGSTER_DATA_DIR in production mode")
    return resolved


def dagster_data_dir() -> Path:
    """Return the data root used by Dagster silver, checks, and dbt."""
    if dagster_mode() == "production":
        return _production_data_dir()
    configured = os.environ.get("MBTA_DAGSTER_DATA_DIR")
    path = Path(configured) if configured else DEFAULT_DAGSTER_DATA_DIR
    return require_shadow_path(path, destination="data directory")


def dagster_static_data_dir() -> Path:
    """Return the data root used by Dagster static GTFS sync."""
    if dagster_mode() == "production":
        return _production_data_dir()
    configured = os.environ.get("MBTA_DAGSTER_DATA_DIR") or os.environ.get("MBTA_DATA_DIR")
    path = Path(configured) if configured else DEFAULT_DAGSTER_STATIC_DATA_DIR
    return require_shadow_path(path, destination="static data directory")


def dagster_warehouse_path() -> Path:
    """Resolve the warehouse path using dbt's project-relative path semantics."""
    configured = os.environ.get("MBTA_WAREHOUSE")
    if dagster_mode() == "production":
        _require_main_checkout()
        if configured is None or not configured.strip():
            raise Failure("MBTA_WAREHOUSE must be explicitly set in production mode")
        path = Path(configured)
        if not path.is_absolute():
            path = DBT_PROJECT_DIR / path
        return path.resolve()

    if configured is not None and not configured.strip():
        raise Failure("Dagster warehouse path must not be empty")
    path = Path(configured) if configured else DEFAULT_DAGSTER_WAREHOUSE
    if not path.is_absolute():
        path = DBT_PROJECT_DIR / path
    return require_shadow_path(path, destination="warehouse")


@contextmanager
def dagster_warehouse_environment(*, create_parent: bool = True) -> Iterator[Path]:
    """Set dbt's warehouse and data dir to validated paths for an invocation."""
    warehouse = dagster_warehouse_path()
    data_dir = dagster_data_dir()
    if create_parent:
        warehouse.parent.mkdir(parents=True, exist_ok=True)
    with _WAREHOUSE_ENV_LOCK:
        prev_warehouse = os.environ.get("MBTA_WAREHOUSE")
        prev_data_dir = os.environ.get("MBTA_DATA_DIR")
        os.environ["MBTA_WAREHOUSE"] = str(warehouse)
        os.environ["MBTA_DATA_DIR"] = str(data_dir)
        try:
            yield warehouse
        finally:
            if prev_warehouse is None:
                os.environ.pop("MBTA_WAREHOUSE", None)
            else:
                os.environ["MBTA_WAREHOUSE"] = prev_warehouse
            if prev_data_dir is None:
                os.environ.pop("MBTA_DATA_DIR", None)
            else:
                os.environ["MBTA_DATA_DIR"] = prev_data_dir


def validate_manifest_freshness(
    dbt_project_dir: Path,
    manifest_path: Path,
    *,
    mode: str | None = None,
) -> None:
    """Verify manifest.json is newer than dbt sources and free of temp paths in production."""
    active_mode = mode if mode is not None else dagster_mode()
    if not manifest_path.is_file():
        raise Failure(f"dbt manifest not found at {manifest_path}")

    manifest_mtime = manifest_path.stat().st_mtime
    watched_files: list[Path] = []
    project_yml = dbt_project_dir / "dbt_project.yml"
    if project_yml.is_file():
        watched_files.append(project_yml)
    models_dir = dbt_project_dir / "models"
    if models_dir.is_dir():
        watched_files.extend(p for p in models_dir.rglob("*") if p.is_file())

    for watched in watched_files:
        if watched.stat().st_mtime > manifest_mtime:
            raise Failure(f"dbt manifest is stale relative to {watched}")

    if active_mode == "production":
        manifest_data = json.loads(manifest_path.read_text())
        for source in manifest_data.get("sources", {}).values():
            ext_loc = source.get("meta", {}).get("external_location", "")
            if "/tmp" in ext_loc or "/var/folders" in ext_loc:
                raise Failure(
                    f"dbt manifest contains temp external_location in production mode: {ext_loc}"
                )
