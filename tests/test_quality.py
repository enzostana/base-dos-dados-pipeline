"""Tests for DuckDB row-count, distinct-key, mode-aware thresholds, and non-null checks."""

from __future__ import annotations

from pathlib import Path

import duckdb
import pytest

from src.quality.checks import (
    UF_MIN_MUNICIPALITIES,
    DataQualityError,
    TableExpectation,
    build_mart_expectations,
    build_raw_expectations,
    get_expected_municipalities,
    run_quality_checks,
)


def test_expected_municipalities_by_mode_and_uf() -> None:
    assert get_expected_municipalities(mode="sample", target_uf="RJ") == 24
    assert get_expected_municipalities(mode="bigquery", target_uf="RJ") == 92
    assert get_expected_municipalities(mode="bigquery", target_uf="SP") == 645
    assert get_expected_municipalities(mode="bigquery", target_uf="MG") == 853
    assert get_expected_municipalities(mode="bigquery", target_uf="PE") == 184
    assert get_expected_municipalities(mode="bigquery", target_uf="RR") == 15
    with pytest.raises(ValueError, match="Unsupported TARGET_UF"):
        get_expected_municipalities(mode="bigquery", target_uf="DF")
    with pytest.raises(ValueError, match="Unsupported PIPELINE_MODE"):
        get_expected_municipalities(mode="invalid")


def test_expected_municipalities_covers_all_26_states() -> None:
    assert len(UF_MIN_MUNICIPALITIES) == 26
    assert "DF" not in UF_MIN_MUNICIPALITIES
    assert all(count >= 15 for count in UF_MIN_MUNICIPALITIES.values())


def test_expectations_use_realistic_min_rows_and_distinct_municipalities() -> None:
    raw_sample = {e.table: e for e in build_raw_expectations(mode="sample", target_uf="RJ")}
    mart_sample = {e.table: e for e in build_mart_expectations(mode="sample", target_uf="RJ")}
    assert raw_sample["br_bd_diretorios_brasil__municipio"].min_rows == 24
    assert raw_sample["br_ibge_pib__municipio"].min_rows == 24
    assert raw_sample["br_ibge_pib__municipio"].min_distinct_values == (("id_municipio", 24),)
    assert raw_sample["br_tse_eleicoes__candidatos"].min_distinct_values == (("id_municipio", 24),)
    assert mart_sample["mart_eleicao_pib_municipio"].min_rows == 24
    assert mart_sample["mart_eleicao_pib_municipio"].min_distinct_values == (("id_municipio", 24),)
    assert mart_sample["mart_partidos_desempenho"].min_rows == 5
    assert mart_sample["mart_representatividade_municipal"].min_rows == 48
    assert "partido_prefeito_eleito" not in mart_sample[
        "mart_eleicao_pib_municipio"
    ].non_null_columns
    assert "is_resultado_prefeito_pendente" in mart_sample[
        "mart_eleicao_pib_municipio"
    ].non_null_columns

    raw_bq_rj = {e.table: e for e in build_raw_expectations(mode="bigquery", target_uf="RJ")}
    mart_bq_rj = {e.table: e for e in build_mart_expectations(mode="bigquery", target_uf="RJ")}
    assert raw_bq_rj["br_bd_diretorios_brasil__municipio"].min_rows == 92
    assert raw_bq_rj["br_ibge_pib__municipio"].min_distinct_values == (("id_municipio", 92),)
    assert mart_bq_rj["mart_eleicao_pib_municipio"].min_rows == 92
    assert mart_bq_rj["mart_representatividade_municipal"].min_rows == 184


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
            min_distinct_values=(("id", 2),),
        ),
    )
    results = run_quality_checks(db_path, exp)
    assert len(results) == 1
    assert results[0].passed is True
    assert results[0].row_count == 2
    assert results[0].null_counts == {"id": 0, "val": 0}
    assert results[0].distinct_counts == {"id": 2}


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


def test_quality_checks_fail_when_distinct_municipalities_too_low(tmp_path: Path) -> None:
    """Catch partial extracts where many rows come from too few distinct municipalities."""
    db_path = tmp_path / "quality_partial.duckdb"
    with duckdb.connect(str(db_path)) as con:
        con.execute("CREATE SCHEMA raw")
        con.execute("CREATE TABLE raw.partial_pib (id_municipio VARCHAR, ano INTEGER)")
        for ano in range(2019, 2024):
            con.execute(
                "INSERT INTO raw.partial_pib VALUES ('3304557', ?), ('3303302', ?)",
                [ano, ano],
            )

    exp = (
        TableExpectation(
            schema="raw",
            table="partial_pib",
            min_rows=10,
            non_null_columns=("id_municipio", "ano"),
            min_distinct_values=(("id_municipio", 24),),
        ),
    )
    with pytest.raises(DataQualityError, match="expected >= 24 distinct values, got 2"):
        run_quality_checks(db_path, exp)
