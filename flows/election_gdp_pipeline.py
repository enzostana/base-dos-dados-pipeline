"""Prefect flow orchestrating Base dos Dados ingestion, quality checks, and dbt build."""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess
import sys
from pathlib import Path
from typing import Any

import duckdb
from prefect import flow, get_run_logger, task

from src.config import PipelineConfig
from src.ingestion.extract import SchemaValidationError, run_ingestion
from src.quality.checks import (
    TableCheckResult,
    build_mart_expectations,
    build_raw_expectations,
    run_quality_checks,
)

NON_RETRYABLE_TYPES: tuple[type[BaseException], ...] = (
    ValueError,
    TypeError,
    KeyError,
    ImportError,
    FileNotFoundError,
    PermissionError,
    SchemaValidationError,
    duckdb.BinderException,
    duckdb.CatalogException,
    duckdb.ParserException,
    duckdb.InvalidInputException,
    duckdb.ConversionException,
)

NON_RETRYABLE_CLASS_NAMES: frozenset[str] = frozenset(
    {
        "DefaultCredentialsError",
        "RefreshError",
        "GoogleAuthError",
        "Unauthorized",
        "Forbidden",
        "BadRequest",
        "NotFound",
        "ArrowInvalid",
        "SchemaValidationError",
    }
)

TRANSIENT_TYPES: tuple[type[BaseException], ...] = (
    TimeoutError,
    ConnectionError,
)

TRANSIENT_CLASS_NAMES: frozenset[str] = frozenset(
    {
        "ServiceUnavailable",
        "TooManyRequests",
        "InternalServerError",
        "BadGateway",
        "GatewayTimeout",
        "DeadlineExceeded",
        "RetryError",
        "ConnectTimeout",
        "ReadTimeout",
        "ConnectionTimeout",
        "ChunkedEncodingError",
        "RemoteDisconnected",
        "TransientIngestionError",
    }
)


def is_transient_ingestion_error(exc: BaseException | None) -> bool:
    """Return True only for transient network/API errors; never retry auth or schema failures."""
    if exc is None:
        return False

    seen: set[int] = set()
    current: BaseException | None = exc
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        cls_name = type(current).__name__
        if isinstance(current, NON_RETRYABLE_TYPES) or cls_name in NON_RETRYABLE_CLASS_NAMES:
            return False
        if isinstance(current, TRANSIENT_TYPES) or cls_name in TRANSIENT_CLASS_NAMES:
            return True
        current = current.__cause__ or current.__context__

    return False


def should_retry_ingestion(_task: Any, _task_run: Any, state: Any) -> bool:
    """Prefect retry condition: retry ingestion only on transient errors."""
    try:
        result = state.result(raise_on_failure=False)
    except Exception:  # pragma: no cover - defensive fallback
        return False
    return isinstance(result, BaseException) and is_transient_ingestion_error(result)


def _resolve_dbt_executable() -> str:
    """Locate the dbt binary inside the active Python environment or PATH."""
    candidate = Path(sys.executable).parent / "dbt"
    if candidate.exists():
        return str(candidate)
    found = shutil.which("dbt")
    if found:
        return found
    raise FileNotFoundError("Could not find `dbt` executable in the virtual environment or PATH.")


@task(
    name="ingest-base-dos-dados",
    retries=2,
    retry_delay_seconds=5,
    retry_condition_fn=should_retry_ingestion,
)
def ingest_task(mode: str | None = None, config: PipelineConfig | None = None) -> dict[str, int]:
    """Extract tables (offline sample or BigQuery) and load into DuckDB `raw` schema."""
    logger = get_run_logger()
    counts = run_ingestion(mode=mode, config=config)
    logger.info("Ingested %d raw tables: %s", len(counts), counts)
    return counts


@task(name="validate-raw-tables")
def validate_raw_task(
    duckdb_path: Path,
    mode: str = "sample",
    target_uf: str = "RJ",
) -> list[TableCheckResult]:
    """Verify realistic row counts and non-null keys on raw tables."""
    logger = get_run_logger()
    expectations = build_raw_expectations(mode=mode, target_uf=target_uf)
    results = run_quality_checks(duckdb_path, expectations)
    for res in results:
        logger.info("RAW check passed: %s (%d rows)", res.full_name, res.row_count)
    return results


@task(name="run-dbt-build")
def dbt_build_task(dbt_dir: Path, duckdb_path: Path) -> str:
    """Execute `dbt build` (seeds, models, and all dbt data tests) against local DuckDB."""
    logger = get_run_logger()
    dbt_bin = _resolve_dbt_executable()

    env = os.environ.copy()
    env["DUCKDB_PATH"] = str(duckdb_path.resolve())

    cmd = [
        dbt_bin,
        "build",
        "--project-dir",
        str(dbt_dir.resolve()),
        "--profiles-dir",
        str(dbt_dir.resolve()),
    ]
    logger.info("Running command: %s", " ".join(cmd))
    completed = subprocess.run(
        cmd,
        env=env,
        capture_output=True,
        text=True,
        check=False,
        timeout=600,
    )
    if completed.returncode != 0:
        logger.error("dbt build stdout:\n%s", completed.stdout)
        logger.error("dbt build stderr:\n%s", completed.stderr)
        raise RuntimeError(f"dbt build failed with exit code {completed.returncode}")

    for raw_line in completed.stdout.splitlines():
        line = raw_line.strip()
        if not line:
            continue
        if "WARN" in line and not line.startswith("Done."):
            logger.warning("dbt warning: %s", line)
        elif line.startswith("Done."):
            logger.info("dbt build summary: %s", line)

    logger.info("dbt build completed successfully.")
    return completed.stdout


@task(name="validate-mart-tables")
def validate_marts_task(
    duckdb_path: Path,
    mode: str = "sample",
    target_uf: str = "RJ",
) -> list[TableCheckResult]:
    """Verify realistic row counts and non-null keys on published mart tables."""
    logger = get_run_logger()
    expectations = build_mart_expectations(mode=mode, target_uf=target_uf)
    results = run_quality_checks(duckdb_path, expectations)
    for res in results:
        logger.info("MART check passed: %s (%d rows)", res.full_name, res.row_count)
    return results


@flow(name="base-dos-dados-elections-gdp")
def election_gdp_pipeline(
    mode: str | None = None,
    config: PipelineConfig | None = None,
) -> dict[str, object]:
    """End-to-end Prefect pipeline: ingest -> raw checks -> dbt build -> mart checks."""
    cfg = config or PipelineConfig.from_env(mode_override=mode)

    raw_counts = ingest_task(mode=cfg.mode, config=cfg)
    raw_checks = validate_raw_task(cfg.duckdb_path, mode=cfg.mode, target_uf=cfg.target_uf)
    dbt_build_task(cfg.dbt_dir, cfg.duckdb_path)
    mart_checks = validate_marts_task(cfg.duckdb_path, mode=cfg.mode, target_uf=cfg.target_uf)

    return {
        "mode": cfg.mode,
        "duckdb_path": str(cfg.duckdb_path),
        "raw_counts": raw_counts,
        "raw_checks_passed": all(r.passed for r in raw_checks),
        "mart_checks_passed": all(r.passed for r in mart_checks),
        "mart_counts": {r.full_name: r.row_count for r in mart_checks},
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the Prefect Base dos Dados pipeline flow.")
    parser.add_argument(
        "--mode",
        choices=["sample", "bigquery"],
        default=None,
        help="Override PIPELINE_MODE (default: sample).",
    )
    args = parser.parse_args()
    summary = election_gdp_pipeline(mode=args.mode)
    print(f"Pipeline succeeded in mode={summary['mode']}: {summary['mart_counts']}")


if __name__ == "__main__":
    main()
