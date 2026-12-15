#!/usr/bin/env bash
# Install the Dagster launchd user agents from the templates next to this script.
# Usage: install-dagster.sh [--mode shadow|production]
#        install-dagster.sh [--mode shadow|production] --render-only DIR
set -euo pipefail

AGENTS="dagster-daemon dagster-webserver"
PREFIX="io.github.eldiego5599.mbta"

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
ROOT="$(cd "$script_dir/../.." && pwd -P)"

usage() {
  echo "usage: $0 [--mode shadow|production] [--render-only DIR]" >&2
}

dagster_mode="shadow"
render_only=0
render_dir=""

while [[ $# -gt 0 ]]; do
  case "$1" in
    --mode)
      [[ $# -ge 2 ]] || { usage; exit 2; }
      case "$2" in
        shadow|production) dagster_mode="$2" ;;
        *) echo "error: invalid mode '$2' (expected shadow or production)" >&2; usage; exit 2 ;;
      esac
      shift 2
      ;;
    --render-only)
      [[ $# -ge 2 && -n "$2" ]] || { usage; exit 2; }
      render_only=1
      render_dir="$2"
      shift 2
      ;;
    *)
      usage
      exit 2
      ;;
  esac
done

case "$ROOT" in
  *'&'* | *'<'* | *'>'*)
    echo "error: the repository path contains &, < or >, which would break the plist XML: $ROOT" >&2
    exit 1 ;;
esac

if [[ "$dagster_mode" == shadow ]]; then
  dagster_data_dir="$ROOT/.dagster/shadow-data"
  dagster_warehouse="$ROOT/.dagster/dbt-shadow/warehouse.duckdb"
else
  dagster_data_dir="$ROOT/data"
  dagster_warehouse="$ROOT/data/warehouse.duckdb"
fi

render() {  # render DIR: write one <label>.plist per agent into DIR
  mkdir -p "$1"
  for agent in $AGENTS; do
    content="$(cat "$script_dir/$agent.plist.template")"
    content="${content//@REPO@/$ROOT}"
    content="${content//@DAGSTER_MODE@/$dagster_mode}"
    content="${content//@DAGSTER_DATA_DIR@/$dagster_data_dir}"
    content="${content//@DAGSTER_WAREHOUSE@/$dagster_warehouse}"
    printf '%s\n' "$content" > "$1/$PREFIX.$agent.plist"
  done
}

if [[ $render_only -eq 1 ]]; then
  render "$render_dir"
  exit 0
fi

[[ "$(uname -s)" == Darwin ]] || { echo "error: launchd agents need macOS" >&2; exit 1; }
for agent in $AGENTS; do
  [[ -x "$ROOT/.venv/bin/$agent" ]] || {
    echo "error: $ROOT/.venv/bin/$agent is missing; run uv sync first" >&2; exit 1; }
done

branch="$(git -C "$ROOT" branch --show-current 2>/dev/null || true)"
if [[ "$branch" != main ]]; then
  echo "warning: $ROOT is on '${branch:-no branch}', not main. The agents run whatever this" >&2
  echo "warning: checkout has checked out; keep it on main and do branch work in worktrees." >&2
fi

mkdir -p "$ROOT/.dagster/home" "$ROOT/.dagster/logs" "$ROOT/.dagster/dbt-target"
if [[ "$dagster_mode" == shadow ]]; then
  mkdir -p "$ROOT/.dagster/shadow-data" "$ROOT/.dagster/dbt-shadow"
fi
cp "$ROOT/ops/dagster/dagster.yaml" "$ROOT/.dagster/home/dagster.yaml"

target="$HOME/Library/LaunchAgents"
render "$target"
domain="gui/$(id -u)"
for agent in $AGENTS; do
  label="$PREFIX.$agent"
  plutil -lint -s "$target/$label.plist"
  if launchctl bootout "$domain/$label" 2>/dev/null; then
    # bootout returns before the job is gone; bootstrapping too early fails with error 5.
    for _ in 1 2 3 4 5 6 7 8 9 10; do
      launchctl print "$domain/$label" >/dev/null 2>&1 || break
      sleep 0.5
    done
  fi
  launchctl bootstrap "$domain" "$target/$label.plist"
  echo "$label: $(launchctl print "$domain/$label" | grep -m1 'state =' | xargs)"
done
