import plistlib
import shutil
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

LABELS = {
    "poller": "io.github.eldiego5599.mbta.poller",
    "compact": "io.github.eldiego5599.mbta.compact",
    "static": "io.github.eldiego5599.mbta.static",
    "prune": "io.github.eldiego5599.mbta.prune",
}


DEFAULT_AGENT_KEYS = ("poller", "prune")


def render(script_root, out, extra_args=()):
    return subprocess.run(
        [
            "bash",
            str(script_root / "ops/launchd/install.sh"),
            *extra_args,
            "--render-only",
            str(out),
        ],
        capture_output=True,
        text=True,
        check=False,
    )


def rendered_plists(tmp_path, extra_args=(), script_root=ROOT):
    out = tmp_path / "rendered"
    result = render(script_root, out, extra_args=extra_args)
    assert result.returncode == 0, result.stderr
    return out


def test_renders_only_launchd_owned_agents_by_default(tmp_path):
    out = rendered_plists(tmp_path)
    assert sorted(path.name for path in out.iterdir()) == sorted(
        f"{LABELS[key]}.plist" for key in DEFAULT_AGENT_KEYS
    )


def test_renders_legacy_agents_only_with_flag(tmp_path):
    out = rendered_plists(tmp_path, extra_args=("--include-legacy",))
    assert sorted(path.name for path in out.iterdir()) == sorted(
        f"{label}.plist" for label in LABELS.values()
    )
    for path in out.iterdir():
        assert "@" not in path.read_text()


def test_no_placeholder_left(tmp_path):
    out = rendered_plists(tmp_path)
    for path in out.iterdir():
        text = path.read_text()
        assert "@REPO@" not in text
        assert "@" not in text


def test_poller_plist(tmp_path):
    out = rendered_plists(tmp_path)
    with (out / f"{LABELS['poller']}.plist").open("rb") as handle:
        plist = plistlib.load(handle)

    assert plist["Label"] == LABELS["poller"]
    assert plist["ProgramArguments"] == [
        "/usr/bin/caffeinate",
        "-i",
        f"{ROOT}/.venv/bin/mbta-poller",
        "--data-dir",
        f"{ROOT}/data",
    ]
    assert plist["RunAtLoad"] is True
    assert plist["KeepAlive"] is True
    assert plist["ThrottleInterval"] == 30
    assert "StartCalendarInterval" not in plist
    assert plist["WorkingDirectory"] == str(ROOT)
    assert plist["StandardOutPath"] == f"{ROOT}/data/logs/poller.log"
    assert plist["StandardErrorPath"] == f"{ROOT}/data/logs/poller.log"


def test_compact_plist(tmp_path):
    out = rendered_plists(tmp_path, extra_args=("--include-legacy",))
    with (out / f"{LABELS['compact']}.plist").open("rb") as handle:
        plist = plistlib.load(handle)

    assert plist["Label"] == LABELS["compact"]
    assert plist["ProgramArguments"] == [
        f"{ROOT}/.venv/bin/mbta-compact",
        "--data-dir",
        f"{ROOT}/data",
        "--pending",
    ]
    assert plist["StartCalendarInterval"] == {"Minute": 10}
    assert plist["RunAtLoad"] is True
    assert "KeepAlive" not in plist
    assert plist["WorkingDirectory"] == str(ROOT)
    assert plist["StandardOutPath"] == f"{ROOT}/data/logs/compact.log"
    assert plist["StandardErrorPath"] == f"{ROOT}/data/logs/compact.log"


def test_static_plist(tmp_path):
    out = rendered_plists(tmp_path, extra_args=("--include-legacy",))
    with (out / f"{LABELS['static']}.plist").open("rb") as handle:
        plist = plistlib.load(handle)

    assert plist["Label"] == LABELS["static"]
    assert plist["ProgramArguments"] == [
        f"{ROOT}/.venv/bin/mbta-static",
        "--data-dir",
        f"{ROOT}/data",
    ]
    assert plist["StartCalendarInterval"] == {"Hour": 4, "Minute": 0}
    assert plist["RunAtLoad"] is True
    assert "KeepAlive" not in plist
    assert plist["WorkingDirectory"] == str(ROOT)
    assert plist["StandardOutPath"] == f"{ROOT}/data/logs/static.log"
    assert plist["StandardErrorPath"] == f"{ROOT}/data/logs/static.log"


def test_prune_plist_is_a_dry_run(tmp_path):
    out = rendered_plists(tmp_path)
    with (out / f"{LABELS['prune']}.plist").open("rb") as handle:
        plist = plistlib.load(handle)

    assert plist["Label"] == LABELS["prune"]
    # No --apply until the owner has reviewed prune.log; see docs/operations.md.
    assert plist["ProgramArguments"] == [
        f"{ROOT}/.venv/bin/mbta-prune",
        "--data-dir",
        f"{ROOT}/data",
    ]
    assert plist["StartCalendarInterval"] == {"Hour": 4, "Minute": 30}
    assert plist["RunAtLoad"] is True
    assert "KeepAlive" not in plist
    assert plist["WorkingDirectory"] == str(ROOT)
    assert plist["StandardOutPath"] == f"{ROOT}/data/logs/prune.log"
    assert plist["StandardErrorPath"] == f"{ROOT}/data/logs/prune.log"


def test_uninstall_removes_every_agent():
    text = (ROOT / "ops/launchd/uninstall.sh").read_text()
    assert "for agent in poller compact static prune; do" in text


def test_absolute_paths_are_repo_or_caffeinate(tmp_path):
    out = rendered_plists(tmp_path)
    for path in out.iterdir():
        with path.open("rb") as handle:
            plist = plistlib.load(handle)

        def check(value):
            if isinstance(value, dict):
                for nested in value.values():
                    check(nested)
            elif isinstance(value, list):
                for nested in value:
                    check(nested)
            elif isinstance(value, str) and value.startswith("/"):
                assert value.startswith(str(ROOT)) or value == "/usr/bin/caffeinate"

        check(plist)


def test_path_with_space(tmp_path):
    script_root = tmp_path / "my repo"
    shutil.copytree(ROOT / "ops", script_root / "ops")
    out = tmp_path / "rendered-space"
    result = render(script_root, out)

    assert result.returncode == 0, result.stderr
    with (out / f"{LABELS['poller']}.plist").open("rb") as handle:
        plist = plistlib.load(handle)
    assert plist["ProgramArguments"][2] == f"{script_root.resolve()}/.venv/bin/mbta-poller"


def test_path_with_ampersand_is_refused(tmp_path):
    script_root = tmp_path / "a&b"
    shutil.copytree(ROOT / "ops", script_root / "ops")
    out = tmp_path / "rendered-ampersand"
    result = render(script_root, out)

    assert result.returncode != 0
    if out.exists():
        assert not any(path.suffix == ".plist" for path in out.rglob("*"))


def test_unknown_argument_exits_2(tmp_path):
    script = str(ROOT / "ops/launchd/install.sh")
    for args in (
        ["--bogus"],
        ["--render-only"],
        ["--render-only", "--include-legacy"],
    ):
        result = subprocess.run(
            ["bash", script, *args],
            capture_output=True,
            text=True,
            check=False,
        )
        assert result.returncode == 2, f"expected exit 2 for {args}, got {result.returncode}"


DAGSTER_LABELS = {
    "dagster-daemon": "io.github.eldiego5599.mbta.dagster-daemon",
    "dagster-webserver": "io.github.eldiego5599.mbta.dagster-webserver",
}


def render_dagster(script_root, out, extra_args=()):
    return subprocess.run(
        [
            "bash",
            str(script_root / "ops/launchd/install-dagster.sh"),
            *extra_args,
            "--render-only",
            str(out),
        ],
        capture_output=True,
        text=True,
        check=False,
    )


def rendered_dagster_plists(tmp_path, extra_args=(), script_root=ROOT):
    out = tmp_path / "rendered-dagster"
    result = render_dagster(script_root, out, extra_args=extra_args)
    assert result.returncode == 0, result.stderr
    return out


def test_dagster_renders_both_plists(tmp_path):
    out = rendered_dagster_plists(tmp_path)
    assert sorted(path.name for path in out.iterdir()) == sorted(
        f"{label}.plist" for label in DAGSTER_LABELS.values()
    )
    for path in out.iterdir():
        assert "@" not in path.read_text()


def test_dagster_default_shadow_plists(tmp_path):
    out = rendered_dagster_plists(tmp_path)
    expected_env = {
        "PATH": f"{ROOT}/.venv/bin:/usr/local/bin:/usr/bin:/bin",
        "DAGSTER_HOME": f"{ROOT}/.dagster/home",
        "MBTA_DAGSTER_MODE": "shadow",
        "MBTA_DAGSTER_DATA_DIR": f"{ROOT}/.dagster/shadow-data",
        "MBTA_DATA_DIR": f"{ROOT}/.dagster/shadow-data",
        "MBTA_WAREHOUSE": f"{ROOT}/.dagster/dbt-shadow/warehouse.duckdb",
        "DBT_TARGET_PATH": f"{ROOT}/.dagster/dbt-target",
        "PYTHONUNBUFFERED": "1",
    }

    with (out / f"{DAGSTER_LABELS['dagster-daemon']}.plist").open("rb") as handle:
        daemon = plistlib.load(handle)
    assert daemon["Label"] == DAGSTER_LABELS["dagster-daemon"]
    assert daemon["ProgramArguments"] == [
        f"{ROOT}/.venv/bin/dagster-daemon",
        "run",
        "-m",
        "mbta_reliability.orchestration.definitions",
    ]
    assert daemon["WorkingDirectory"] == str(ROOT)
    assert daemon["EnvironmentVariables"] == expected_env
    assert daemon["RunAtLoad"] is True
    assert daemon["KeepAlive"] is True
    assert daemon["ThrottleInterval"] == 30
    assert daemon["StandardOutPath"] == f"{ROOT}/.dagster/logs/dagster-daemon.log"
    assert daemon["StandardErrorPath"] == f"{ROOT}/.dagster/logs/dagster-daemon.log"

    with (out / f"{DAGSTER_LABELS['dagster-webserver']}.plist").open("rb") as handle:
        webserver = plistlib.load(handle)
    assert webserver["Label"] == DAGSTER_LABELS["dagster-webserver"]
    assert webserver["ProgramArguments"] == [
        f"{ROOT}/.venv/bin/dagster-webserver",
        "-m",
        "mbta_reliability.orchestration.definitions",
        "-h",
        "127.0.0.1",
        "-p",
        "3000",
    ]
    assert webserver["WorkingDirectory"] == str(ROOT)
    assert webserver["EnvironmentVariables"] == expected_env
    assert webserver["RunAtLoad"] is True
    assert webserver["KeepAlive"] is True
    assert webserver["ThrottleInterval"] == 30
    assert webserver["StandardOutPath"] == f"{ROOT}/.dagster/logs/dagster-webserver.log"
    assert webserver["StandardErrorPath"] == f"{ROOT}/.dagster/logs/dagster-webserver.log"


def test_dagster_production_mode_render(tmp_path):
    out = rendered_dagster_plists(tmp_path, extra_args=("--mode", "production"))
    for key in ("dagster-daemon", "dagster-webserver"):
        with (out / f"{DAGSTER_LABELS[key]}.plist").open("rb") as handle:
            plist = plistlib.load(handle)
        env = plist["EnvironmentVariables"]
        assert env["MBTA_DAGSTER_MODE"] == "production"
        assert env["MBTA_DAGSTER_DATA_DIR"] == f"{ROOT}/data"
        assert env["MBTA_DATA_DIR"] == f"{ROOT}/data"
        assert env["MBTA_WAREHOUSE"] == f"{ROOT}/data/warehouse.duckdb"


def test_dagster_uninstall_script():
    text = (ROOT / "ops/launchd/uninstall-dagster.sh").read_text()
    assert "dagster-daemon" in text
    assert "dagster-webserver" in text
    assert "poller" not in text


def test_dagster_invalid_mode_and_args_exit_2(tmp_path):
    script = str(ROOT / "ops/launchd/install-dagster.sh")
    for args in (
        ["--mode", "bogus"],
        ["--bogus"],
        ["--render-only"],
        ["--mode"],
        ["extra-arg"],
    ):
        result = subprocess.run(
            ["bash", script, *args],
            capture_output=True,
            text=True,
            check=False,
        )
        assert result.returncode == 2, f"expected exit 2 for {args}, got {result.returncode}"


def test_dagster_path_with_ampersand_is_refused(tmp_path):
    script_root = tmp_path / "a&b"
    shutil.copytree(ROOT / "ops", script_root / "ops")
    out = tmp_path / "rendered-dagster-ampersand"
    result = render_dagster(script_root, out)

    assert result.returncode != 0
    if out.exists():
        assert not any(path.suffix == ".plist" for path in out.rglob("*"))
