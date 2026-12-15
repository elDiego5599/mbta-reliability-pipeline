# MBTA LAMP Validation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement and run a read-only MBTA LAMP rapid transit daily headway p50 validation against `data/marts/` and record the findings in `docs/validation/lamp-validation.md`.

**Architecture:** A standalone validation module in `scripts/validation/headway_lamp_check.py` downloads and caches daily LAMP Parquet files under `data/cache/lamp/`, joins them in DuckDB `:memory:` against `fct_headways`, `agg_route_hour_reliability`, `dim_routes`, and `dim_stops`, and computes Tier 1 (daily station p50), Tier 2a (matched reported hours), and Tier 2b (matched trips).

**Tech Stack:** Python 3.12, DuckDB (`:memory:`), PyArrow, `httpx`, `pytest`, `ruff`.

**Spec:** [2026-12-15-lamp-validation-design.md](../specs/2026-12-15-lamp-validation-design.md)

## Global Constraints

- Never modify or restart `launchd` services or Dagster schedules.
- Never write to `data/warehouse.duckdb`; read only Parquet files from `data/marts/`.
- English only; no emojis; no `Co-Authored-By`; never `--no-verify`.
- No guillemets, em dashes, middle dots as separators, or double hyphens as punctuation in prose.

---

### Task 1: Design Doc and Plan

- [x] Save `docs/superpowers/specs/2026-12-15-lamp-validation-design.md` and `docs/superpowers/plans/2026-12-15-lamp-validation.md`.
- [ ] Commit both documents.

### Task 2: Validation Script and Unit Tests (TDD)

**Files:**
- Create: `scripts/validation/headway_lamp_check.py`
- Test: `tests/test_headway_lamp_check.py`

- [ ] **Step 1:** Write failing unit tests in `tests/test_headway_lamp_check.py` covering branch-vs-trunk selection, `direction_id` bool-to-int cast and `Green-E` station change, minimum-sample and zero-baseline guards (`0.10` boundary), matched reported hours filtering, matched trip diffs, and `httpx.MockTransport` download/caching/404 handling.
- [ ] **Step 2:** Run `uv run pytest tests/test_headway_lamp_check.py -v` and confirm failure before implementation.
- [ ] **Step 3:** Implement `scripts/validation/headway_lamp_check.py` cleanly with `duckdb.connect(":memory:")` and CLI flags (`--marts-dir`, `--cache-dir`, `--start-date`, `--end-date`, `--min-samples`, `--tolerance`, `--offline`, `--format`).
- [ ] **Step 4:** Verify `uv run pytest tests/test_headway_lamp_check.py -v`, `uv run ruff check`, and `uv run ruff format --check`.
- [ ] **Step 5:** Commit script and tests.

### Task 3: Real-Data Execution and Validation Report

**Files:**
- Create: `docs/validation/lamp-validation.md`

- [ ] **Step 1:** Verify `stop_timestamp` and `move_timestamp` units on `2026-12-01` LAMP Parquet.
- [ ] **Step 2:** Run `scripts/validation/headway_lamp_check.py` over `2026-11-25` to `2026-12-14` using read-only `data/marts/` and cache under `data/cache/lamp/`.
- [ ] **Step 3:** Inspect outliers and write `docs/validation/lamp-validation.md` with MassDOT credit, method, Tier 1/2a/2b tables, limits, and reproduce commands.
- [ ] **Step 4:** Run full `uv run pytest`, `uv run ruff check`, and `uv run ruff format --check`.
- [ ] **Step 5:** Commit `docs/validation/lamp-validation.md`.
