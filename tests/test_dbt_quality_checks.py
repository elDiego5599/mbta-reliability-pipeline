"""Unit tests for dbt_quality_checks safety guards and result classification."""

import importlib.util
import json
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
spec = importlib.util.spec_from_file_location(
    "dbt_quality_checks", ROOT / "tests" / "dbt_quality_checks.py"
)
assert spec is not None
assert spec.loader is not None
dbt_quality_checks = importlib.util.module_from_spec(spec)
sys.modules["dbt_quality_checks"] = dbt_quality_checks
spec.loader.exec_module(dbt_quality_checks)

_classify_test_result = dbt_quality_checks._classify_test_result
_require_no_symlinks = dbt_quality_checks._require_no_symlinks


def test_require_no_symlinks_rejects_file_symlink(tmp_path: Path) -> None:
    data_dir = tmp_path / "fixture"
    data_dir.mkdir()
    real_file = tmp_path / "secret.txt"
    real_file.write_text("secret")
    symlink_file = data_dir / "link.txt"
    symlink_file.symlink_to(real_file)

    with pytest.raises(SystemExit) as exc_info:
        _require_no_symlinks(data_dir)
    assert exc_info.value.code == 2


def test_require_no_symlinks_rejects_dir_symlink(tmp_path: Path) -> None:
    data_dir = tmp_path / "fixture"
    data_dir.mkdir()
    real_dir = tmp_path / "outside_dir"
    real_dir.mkdir()
    symlink_dir = data_dir / "nested_dir"
    symlink_dir.symlink_to(real_dir)

    with pytest.raises(SystemExit) as exc_info:
        _require_no_symlinks(data_dir)
    assert exc_info.value.code == 2


def test_require_no_symlinks_passes_for_clean_dir(tmp_path: Path) -> None:
    data_dir = tmp_path / "fixture"
    (data_dir / "sub").mkdir(parents=True)
    (data_dir / "sub" / "file.parquet").write_bytes(b"data")
    _require_no_symlinks(data_dir)


def test_classify_test_result_pass(tmp_path: Path) -> None:
    target_dir = tmp_path / "target"
    target_dir.mkdir()
    run_results = {
        "results": [
            {
                "unique_id": "test.mbta_reliability.assert_feed_coverage",
                "status": "pass",
                "failures": 0,
            }
        ]
    }
    (target_dir / "run_results.json").write_text(json.dumps(run_results))

    status, detail = _classify_test_result(target_dir, "assert_feed_coverage", 0)
    assert status == "pass"
    assert detail == "failures=0"


def test_classify_test_result_fail_with_rows(tmp_path: Path) -> None:
    target_dir = tmp_path / "target"
    target_dir.mkdir()
    run_results = {
        "results": [
            {
                "unique_id": "test.mbta_reliability.assert_feed_coverage",
                "status": "fail",
                "failures": 3,
            }
        ]
    }
    (target_dir / "run_results.json").write_text(json.dumps(run_results))

    status, detail = _classify_test_result(target_dir, "assert_feed_coverage", 1)
    assert status == "fail"
    assert detail == "failures=3"


@pytest.mark.parametrize(
    ("failures", "returncode"),
    [(1, 0), (None, 0), (0, 1)],
)
def test_classify_test_result_rejects_inconsistent_pass(
    tmp_path: Path, failures: int | None, returncode: int
) -> None:
    target_dir = tmp_path / "target"
    target_dir.mkdir()
    run_results = {
        "results": [
            {
                "unique_id": "test.mbta_reliability.assert_feed_coverage",
                "status": "pass",
                "failures": failures,
            }
        ]
    }
    (target_dir / "run_results.json").write_text(json.dumps(run_results))

    status, _ = _classify_test_result(target_dir, "assert_feed_coverage", returncode)
    assert status == "error"


def test_classify_test_result_rejects_failure_with_success_exit(tmp_path: Path) -> None:
    target_dir = tmp_path / "target"
    target_dir.mkdir()
    run_results = {
        "results": [
            {
                "unique_id": "test.mbta_reliability.assert_feed_coverage",
                "status": "fail",
                "failures": 3,
            }
        ]
    }
    (target_dir / "run_results.json").write_text(json.dumps(run_results))

    status, _ = _classify_test_result(target_dir, "assert_feed_coverage", 0)
    assert status == "error"


def test_classify_test_result_missing_file(tmp_path: Path) -> None:
    target_dir = tmp_path / "target"
    target_dir.mkdir()
    status, detail = _classify_test_result(target_dir, "assert_feed_coverage", 1)
    assert status == "error"
    assert "missing" in detail


def test_classify_test_result_error_status(tmp_path: Path) -> None:
    target_dir = tmp_path / "target"
    target_dir.mkdir()
    run_results = {
        "results": [
            {
                "unique_id": "test.mbta_reliability.assert_feed_coverage",
                "status": "error",
                "message": "Binder Error: table not found",
            }
        ]
    }
    (target_dir / "run_results.json").write_text(json.dumps(run_results))

    status, detail = _classify_test_result(target_dir, "assert_feed_coverage", 1)
    assert status == "error"
    assert "Binder Error" in detail


def test_classify_test_result_node_mismatch(tmp_path: Path) -> None:
    target_dir = tmp_path / "target"
    target_dir.mkdir()
    run_results = {
        "results": [
            {
                "unique_id": "test.mbta_reliability.assert_other_test",
                "status": "pass",
                "failures": 0,
            }
        ]
    }
    (target_dir / "run_results.json").write_text(json.dumps(run_results))

    status, detail = _classify_test_result(target_dir, "assert_feed_coverage", 1)
    assert status == "error"
    assert "no result for test" in detail
