import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_fixture_refuses_non_empty_output_directory(tmp_path: Path) -> None:
    marker = tmp_path / "keep.txt"
    marker.write_text("existing output")

    result = subprocess.run(
        [sys.executable, str(ROOT / "tests/dbt_fixture.py"), str(tmp_path)],
        capture_output=True,
        text=True,
        check=False,
    )

    assert result.returncode != 0
    assert "refusing to write fixture into non-empty output directory" in result.stderr
    assert marker.read_text() == "existing output"
