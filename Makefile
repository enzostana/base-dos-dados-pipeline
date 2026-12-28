.PHONY: setup ingest build flow test report lint docs clean

UV := uv
PYTHON := $(UV) run python
DBT := $(UV) run dbt
DUCKDB_PATH ?= $(CURDIR)/data/processed/elections_gdp.duckdb

setup:
	$(UV) sync --extra dev

ingest:
	$(PYTHON) -m src.ingestion.extract

build:
	DUCKDB_PATH="$(DUCKDB_PATH)" $(DBT) build --project-dir dbt --profiles-dir dbt

flow:
	DO_NOT_TRACK=1 $(PYTHON) -m flows.election_gdp_pipeline

lint:
	$(UV) run ruff check src flows tests

test: lint
	$(UV) run pytest
	$(PYTHON) -m src.ingestion.extract --mode sample
	DUCKDB_PATH="$(DUCKDB_PATH)" $(DBT) parse --project-dir dbt --profiles-dir dbt
	DUCKDB_PATH="$(DUCKDB_PATH)" $(DBT) build --project-dir dbt --profiles-dir dbt

report:
	$(PYTHON) -m src.reporting.build_report

docs:
	DUCKDB_PATH="$(DUCKDB_PATH)" $(DBT) docs generate --project-dir dbt --profiles-dir dbt

clean:
	rm -rf data/raw data/processed dbt/target dbt/logs .pytest_cache .ruff_cache
