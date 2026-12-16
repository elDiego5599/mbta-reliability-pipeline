.PHONY: status dbt-build dbt-fixture export-marts

DATA_DIR ?= data
MBTA_DATA_DIR ?= $(DATA_DIR)
MBTA_WAREHOUSE ?= $(MBTA_DATA_DIR)/warehouse.duckdb
MARTS_DIR ?= $(MBTA_DATA_DIR)/marts

status:
	uv run mbta-status --data-dir $(DATA_DIR)

dbt-build:
	cd dbt && DBT_PROFILES_DIR=. MBTA_DATA_DIR=$(abspath $(MBTA_DATA_DIR)) uv run dbt build

dbt-fixture:
	@set -eu; fixture_dir="$$(mktemp -d)"; trap 'rm -rf "$$fixture_dir"' EXIT; \
	uv run python tests/dbt_fixture.py "$$fixture_dir"; \
	cd dbt && DBT_PROFILES_DIR=. MBTA_DATA_DIR="$$fixture_dir" \
	MBTA_WAREHOUSE="$$fixture_dir/wh.duckdb" \
	DBT_TARGET_PATH="$$fixture_dir/dbt_target" \
	DBT_LOG_PATH="$$fixture_dir/dbt_logs" \
	uv run dbt build --vars '{fixture_build: true}'

export-marts:
	uv run mbta-export-marts --warehouse $(abspath $(MBTA_WAREHOUSE)) --out $(abspath $(MARTS_DIR))
