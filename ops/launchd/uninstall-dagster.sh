#!/usr/bin/env bash
# Unload the Dagster launchd user agents and delete their plists. data/ and .dagster/ are never touched.
set -euo pipefail

domain="gui/$(id -u)"
for agent in dagster-daemon dagster-webserver; do
  label="io.github.eldiego5599.mbta.$agent"
  launchctl bootout "$domain/$label" 2>/dev/null || true
  rm -f "$HOME/Library/LaunchAgents/$label.plist"
  echo "removed $label"
done
