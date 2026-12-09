"""Resolve Dagster-only shadow paths and reject the production data tree."""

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
DEFAULT_DAGSTER_WAREHOUSE = REPOSITORY_ROOT / ".dagster" / "dbt-shadow" / "warehouse.duckdb"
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


def require_shadow_path(path: Path, *, destination: str) -> Path:
    """Return a canonical path unless it is inside the production data tree."""
    resolved = path.resolve()
    production = PRODUCTION_DATA_DIR.resolve()
    if resolved == production or resolved.is_relative_to(production):
        raise Failure(
            f"Dagster {destination} must use a shadow path outside the production data directory"
        )
    return resolved


def dagster_data_dir() -> Path:
    """Return the isolated data root used by Dagster silver and checks."""
    configured = os.environ.get("MBTA_DAGSTER_DATA_DIR")
    path = Path(configured) if configured else DEFAULT_DAGSTER_DATA_DIR
    return require_shadow_path(path, destination="data directory")


def dagster_warehouse_path() -> Path:
    """Resolve the warehouse path using dbt's project-relative path semantics."""
    configured = os.environ.get("MBTA_WAREHOUSE")
    if configured is not None and not configured.strip():
        raise Failure("Dagster warehouse path must not be empty")
    path = Path(configured) if configured else DEFAULT_DAGSTER_WAREHOUSE
    if not path.is_absolute():
        path = DBT_PROJECT_DIR / path
    return require_shadow_path(path, destination="warehouse")


@contextmanager
def dagster_warehouse_environment(*, create_parent: bool = True) -> Iterator[Path]:
    """Set dbt's warehouse to the validated absolute shadow path for an invocation."""
    warehouse = dagster_warehouse_path()
    if create_parent:
        warehouse.parent.mkdir(parents=True, exist_ok=True)
    with _WAREHOUSE_ENV_LOCK:
        previous = os.environ.get("MBTA_WAREHOUSE")
        os.environ["MBTA_WAREHOUSE"] = str(warehouse)
        try:
            yield warehouse
        finally:
            if previous is None:
                os.environ.pop("MBTA_WAREHOUSE", None)
            else:
                os.environ["MBTA_WAREHOUSE"] = previous
