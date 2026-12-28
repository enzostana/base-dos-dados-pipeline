"""Tests for Base dos Dados SQL queries, config, schema validation, and offline ingestion."""

from __future__ import annotations

from pathlib import Path

import duckdb
import pandas as pd
import pytest

from src.config import PROJECT_ROOT, PipelineConfig
from src.ingestion.extract import SchemaValidationError, load_raw_to_duckdb, run_ingestion
from src.ingestion.queries import TABLE_NAMES, build_queries


def test_build_queries_contains_all_expected_tables() -> None:
    queries = build_queries(uf="rj", election_year=2024, pib_start_year=2021, pib_end_year=2023)
    assert set(queries.keys()) == set(TABLE_NAMES)
    assert "basedosdados.br_bd_diretorios_brasil.municipio" in queries[
        "br_bd_diretorios_brasil__municipio"
    ]
    assert "sigla_uf = 'RJ'" in queries["br_bd_diretorios_brasil__municipio"]
    assert "ano = 2024" in queries["br_tse_eleicoes__candidatos"]
    assert "BETWEEN 2021 AND 2023" in queries["br_ibge_pib__municipio"]


def test_build_queries_rejects_invalid_uf() -> None:
    with pytest.raises(ValueError, match="Invalid UF code"):
        build_queries(uf="RIO")


def test_sample_ingestion_loads_all_raw_tables(tmp_path: Path) -> None:
    cfg = PipelineConfig(
        mode="sample",
        billing_project_id=None,
        target_uf="RJ",
        election_year=2024,
        pib_start_year=2021,
        pib_end_year=2023,
        sample_dir=PROJECT_ROOT / "data" / "sample",
        raw_dir=tmp_path / "raw",
        duckdb_path=tmp_path / "processed" / "test.duckdb",
        dbt_dir=PROJECT_ROOT / "dbt",
        reports_dir=tmp_path / "reports",
    )

    counts = run_ingestion(config=cfg)
    assert set(counts.keys()) == set(TABLE_NAMES)
    assert counts["br_bd_diretorios_brasil__municipio"] == 24
    assert counts["br_ibge_pib__municipio"] == 72
    assert counts["br_tse_eleicoes__candidatos"] > 1000
    assert counts["br_tse_eleicoes__resultados_candidato_municipio"] >= counts[
        "br_tse_eleicoes__candidatos"
    ]

    with duckdb.connect(str(cfg.duckdb_path), read_only=True) as con:
        rows = con.execute("SELECT schema_name FROM duckdb_schemas()").fetchall()
        schemas = {row[0] for row in rows}
        assert "raw" in schemas


def test_bigquery_mode_requires_billing_project_id(tmp_path: Path) -> None:
    cfg = PipelineConfig(
        mode="bigquery",
        billing_project_id=None,
        target_uf="RJ",
        election_year=2024,
        pib_start_year=2021,
        pib_end_year=2023,
        sample_dir=PROJECT_ROOT / "data" / "sample",
        raw_dir=tmp_path / "raw",
        duckdb_path=tmp_path / "processed" / "test.duckdb",
        dbt_dir=PROJECT_ROOT / "dbt",
        reports_dir=tmp_path / "reports",
    )
    with pytest.raises(ValueError, match="BD_BILLING_PROJECT_ID"):
        run_ingestion(config=cfg)


def test_load_raw_rejects_invalid_schema(tmp_path: Path) -> None:
    bad_parquet = tmp_path / "br_ibge_pib__municipio.parquet"
    pd.DataFrame({"id_municipio": ["3304557"], "ano": [2023]}).to_parquet(
        bad_parquet, index=False
    )
    with pytest.raises(SchemaValidationError, match="missing required columns"):
        load_raw_to_duckdb(
            {"br_ibge_pib__municipio": bad_parquet},
            tmp_path / "processed" / "schema_err.duckdb",
        )
