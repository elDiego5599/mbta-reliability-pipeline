import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_ci_has_read_only_token_and_pinned_actions():
    workflow = (ROOT / ".github/workflows/ci.yml").read_text()
    assert re.search(r"^permissions:\n  contents: read$", workflow, re.MULTILINE)
    uses = re.findall(r"uses: (\S+)", workflow)
    assert uses
    assert all(re.fullmatch(r"[\w.-]+/[\w.-]+@[0-9a-f]{40}", ref) for ref in uses)
    assert "persist-credentials: false" in workflow


def test_ci_validates_dashboard_build_on_fixture_marts():
    workflow = (ROOT / ".github/workflows/ci.yml").read_text()
    for expected in (
        "mbta-export-marts",
        "actions/setup-node@",
        'node-version: "22"',
        "npm ci",
        "MBTA_MARTS_DIR",
        "npm run build",
        "dashboard/build/index.html",
        "dashboard/build/.nojekyll",
    ):
        assert expected in workflow, f"missing {expected!r} in ci.yml"


def test_dependabot_monitors_dashboard_npm():
    dependabot = (ROOT / ".github/dependabot.yml").read_text()
    assert re.search(
        r"package-ecosystem:\s*npm\s+directory:\s*/dashboard",
        dependabot,
    )


def test_deploy_dashboard_checks_mart_freshness():
    workflow = (ROOT / ".github/workflows/deploy-dashboard.yml").read_text()
    assert '--include "marts_manifest.json"' in workflow
    assert "MBTA_MARTS_MAX_AGE_DAYS" in workflow
