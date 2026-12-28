"""Tests for DuckDB row-count and non-null data quality checks."""

from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

from src.quality.checks import DataQualityError, TableExpectation, run_quality_checks


def test_quality_checks_pass_on_valid_table(tmp_path: Path) -> None:
    db_path = tmp_path / "quality_ok.duckdb"
    with duckdb.connect(str(db_path)) as con:
        con.execute("CREATE SCHEMA raw")
        con.execute("CREATE TABLE raw.sample_tbl (id VARCHAR, val INTEGER)")
        con.execute("INSERT INTO raw.sample_tbl VALUES ('3304557', 100), ('3303302', 200)")

    exp = (
        TableExpectation(
            schema="raw",
            table="sample_tbl",
            min_rows=2,
            non_null_columns=("id", "val"),
        ),
    )
    results = run_quality_checks(db_path, exp)
    assert len(results) == 1
    assert results[0].passed is True
    assert results[0].row_count == 2
    assert results[0].null_counts == {"id": 0, "val": 0}


def test_quality_checks_fail_on_null_or_too_few_rows(tmp_path: Path) -> None:
    db_path = tmp_path / "quality_bad.duckdb"
    with duckdb.connect(str(db_path)) as con:
        con.execute("CREATE SCHEMA raw")
        con.execute("CREATE TABLE raw.bad_tbl (id VARCHAR, val INTEGER)")
        con.execute("INSERT INTO raw.bad_tbl VALUES ('3304557', NULL)")

    exp = (
        TableExpectation(
            schema="raw",
            table="bad_tbl",
            min_rows=2,
            non_null_columns=("id", "val"),
        ),
    )
    with pytest.raises(DataQualityError) as exc_info:
        run_quality_checks(db_path, exp)

    msg = str(exc_info.value)
    assert "expected >= 2 rows" in msg
    assert "raw.bad_tbl.val: found 1 NULL values" in msg
