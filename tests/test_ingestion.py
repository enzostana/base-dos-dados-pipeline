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


def test_build_queries_filters_ordinary_elections_and_coalesces_votes() -> None:
    queries = build_queries(uf="RJ", election_year=2024, pib_start_year=2019, pib_end_year=2023)
    for table in (
        "br_tse_eleicoes__candidatos",
        "br_tse_eleicoes__resultados_candidato_municipio",
    ):
        assert "tipo_eleicao" in queries[table]
        assert "'eleicao ordinaria'" in queries[table]
    assert "COALESCE(CAST(votos AS INT64), 0) AS votos" in queries[
        "br_tse_eleicoes__resultados_candidato_municipio"
    ]


def test_build_queries_rejects_invalid_uf() -> None:
    with pytest.raises(ValueError, match="Invalid UF code"):
        build_queries(uf="RIO")
    with pytest.raises(ValueError, match="Distrito Federal"):
        build_queries(uf="DF")


def test_build_queries_rejects_inverted_pib_year_range() -> None:
    with pytest.raises(ValueError, match="Invalid GDP year range"):
        build_queries(uf="RJ", pib_start_year=2024, pib_end_year=2021)


def test_config_from_env_validates_uf_and_pib_range(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TARGET_UF", "DF")
    with pytest.raises(ValueError, match="Distrito Federal"):
        PipelineConfig.from_env()

    monkeypatch.setenv("TARGET_UF", "RJ")
    monkeypatch.setenv("PIB_START_YEAR", "2024")
    monkeypatch.setenv("PIB_END_YEAR", "2021")
    with pytest.raises(ValueError, match="Invalid GDP year range"):
        PipelineConfig.from_env()


def test_sample_ingestion_loads_all_raw_tables_and_metadata(tmp_path: Path) -> None:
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

        meta = con.execute(
            "SELECT mode, target_uf, election_year, pib_start_year, pib_end_year "
            "FROM raw._pipeline_metadata"
        ).fetchone()
        assert meta == ("sample", "RJ", 2024, 2021, 2023)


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


def test_load_raw_rejects_invalid_schema_without_corrupting_existing_table(tmp_path: Path) -> None:
    db_path = tmp_path / "processed" / "schema_err.duckdb"
    good_parquet = PROJECT_ROOT / "data" / "sample" / "br_ibge_pib__municipio.parquet"
    load_raw_to_duckdb({"br_ibge_pib__municipio": good_parquet}, db_path)

    bad_parquet = tmp_path / "br_ibge_pib__municipio.parquet"
    pd.DataFrame({"id_municipio": ["3304557"], "ano": [2023]}).to_parquet(
        bad_parquet, index=False
    )
    with pytest.raises(SchemaValidationError, match="missing required columns"):
        load_raw_to_duckdb({"br_ibge_pib__municipio": bad_parquet}, db_path)

    with duckdb.connect(str(db_path), read_only=True) as con:
        count = con.execute("SELECT COUNT(*) FROM raw.br_ibge_pib__municipio").fetchone()[0]
    assert count == 72


def test_load_raw_handles_apostrophe_in_path(tmp_path: Path) -> None:
    quoted_dir = tmp_path / "o'connor"
    quoted_dir.mkdir(parents=True, exist_ok=True)
    dst = quoted_dir / "br_ibge_pib__municipio.parquet"
    src = PROJECT_ROOT / "data" / "sample" / "br_ibge_pib__municipio.parquet"
    dst.write_bytes(src.read_bytes())

    db_path = tmp_path / "processed" / "quoted.duckdb"
    counts = load_raw_to_duckdb({"br_ibge_pib__municipio": dst}, db_path)
    assert counts["br_ibge_pib__municipio"] == 72
