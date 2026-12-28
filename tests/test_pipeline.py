"""End-to-end integration tests for Prefect flow, retries, BigQuery SQL portability, and report."""

from __future__ import annotations

import re
import shutil
from pathlib import Path

import duckdb
import pandas as pd
import pytest
from prefect.states import Failed
from prefect.testing.utilities import prefect_test_harness

from flows.election_gdp_pipeline import (
    election_gdp_pipeline,
    ingest_task,
    is_transient_ingestion_error,
    should_retry_ingestion,
)
from src.config import PROJECT_ROOT, PipelineConfig
from src.ingestion.extract import SchemaValidationError
from src.reporting.build_report import build_report


def test_dbt_sql_is_bigquery_compatible() -> None:
    """Verify dbt models and tests avoid DuckDB/Postgres-only casts like ::, varchar, or double."""
    dbt_dir = PROJECT_ROOT / "dbt"
    sql_files = list((dbt_dir / "models").rglob("*.sql")) + list((dbt_dir / "tests").rglob("*.sql"))
    assert len(sql_files) >= 12

    forbidden_patterns = (
        (r"::", "Postgres/DuckDB '::' cast operator"),
        (r"\bas\s+varchar\b", "raw 'as varchar' cast (use dbt.type_string())"),
        (r"\bas\s+double\b", "raw 'as double' cast (use dbt.type_float())"),
    )

    violations: list[str] = []
    for path in sql_files:
        text = path.read_text(encoding="utf-8")
        # Ignore SQL line comments
        code_only = "\n".join(
            line for line in text.splitlines() if not line.lstrip().startswith("--")
        )
        for pattern, label in forbidden_patterns:
            if re.search(pattern, code_only, flags=re.IGNORECASE):
                violations.append(f"{path.relative_to(PROJECT_ROOT)}: {label}")

    assert violations == []


def test_retry_condition_only_retries_transient_errors() -> None:
    class DefaultCredentialsError(Exception):
        pass

    class ServiceUnavailable(Exception):
        pass

    # Permanent errors must NOT retry
    assert is_transient_ingestion_error(ValueError("BD_BILLING_PROJECT_ID missing")) is False
    assert is_transient_ingestion_error(SchemaValidationError("missing columns")) is False
    assert is_transient_ingestion_error(DefaultCredentialsError("no ADC")) is False
    assert is_transient_ingestion_error(FileNotFoundError("sample missing")) is False
    assert is_transient_ingestion_error(ImportError("basedosdados not installed")) is False

    # Transient errors MUST retry
    assert is_transient_ingestion_error(TimeoutError("bq timeout")) is True
    assert is_transient_ingestion_error(ConnectionError("reset by peer")) is True
    assert is_transient_ingestion_error(ServiceUnavailable("503 backend")) is True

    # Verify Prefect state wrapper
    assert should_retry_ingestion(None, None, Failed(data=ValueError("bad cred"))) is False
    assert should_retry_ingestion(None, None, Failed(data=TimeoutError("transient"))) is True


def test_ingest_task_does_not_retry_on_missing_credentials(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    attempts = 0

    def fake_run_ingestion(*_args: object, **_kwargs: object) -> dict[str, int]:
        nonlocal attempts
        attempts += 1
        raise ValueError("BD_BILLING_PROJECT_ID is required")

    monkeypatch.setattr("flows.election_gdp_pipeline.run_ingestion", fake_run_ingestion)

    with prefect_test_harness():
        with pytest.raises(ValueError, match="BD_BILLING_PROJECT_ID"):
            ingest_task.with_options(retry_delay_seconds=0)(mode="bigquery")

    assert attempts == 1


def test_ingest_task_retries_on_transient_error(monkeypatch: pytest.MonkeyPatch) -> None:
    attempts = 0

    def flaky_run_ingestion(*_args: object, **_kwargs: object) -> dict[str, int]:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise ConnectionError("temporary network glitch")
        return {"br_bd_diretorios_brasil__municipio": 24}

    monkeypatch.setattr("flows.election_gdp_pipeline.run_ingestion", flaky_run_ingestion)

    with prefect_test_harness():
        result = ingest_task.with_options(retry_delay_seconds=0)(mode="sample")

    assert attempts == 2
    assert result == {"br_bd_diretorios_brasil__municipio": 24}


def test_end_to_end_prefect_flow_and_report(tmp_path: Path) -> None:
    cfg = PipelineConfig(
        mode="sample",
        billing_project_id=None,
        target_uf="RJ",
        election_year=2024,
        pib_start_year=2021,
        pib_end_year=2023,
        sample_dir=PROJECT_ROOT / "data" / "sample",
        raw_dir=tmp_path / "raw",
        duckdb_path=tmp_path / "processed" / "e2e.duckdb",
        dbt_dir=PROJECT_ROOT / "dbt",
        reports_dir=tmp_path / "reports",
    )

    with prefect_test_harness():
        summary = election_gdp_pipeline(config=cfg)
    assert summary["mode"] == "sample"
    assert summary["raw_checks_passed"] is True
    assert summary["mart_checks_passed"] is True
    assert summary["mart_counts"] == {
        "marts.mart_eleicao_pib_municipio": 24,
        "marts.mart_partidos_desempenho": 15,
        "marts.mart_representatividade_municipal": 48,
    }

    report_path = build_report(config=cfg)
    assert report_path.exists()
    assert report_path.name == "rj_2024_elections_gdp.md"
    content = report_path.read_text(encoding="utf-8")
    assert "Rio de Janeiro (RJ) 2024 Municipal Elections and Economic Profile" in content
    assert "marts.mart_partidos_desempenho" in content
    assert "2021 to 2023" in content
    assert "per party or federation slate" in content
    assert "nominal candidate votes" in content
    assert (tmp_path / "reports" / "figures" / "gdp_vs_competitiveness.png").exists()
    assert (tmp_path / "reports" / "figures" / "party_mayoralties_and_gdp.png").exists()
    assert (tmp_path / "reports" / "figures" / "female_representation_by_gdp_tier.png").exists()


def test_sub_judice_municipality_is_preserved_in_mart_without_breaking_build(
    tmp_path: Path,
) -> None:
    """A municipality with 0 elected mayors (sub judice) must stay in mart with pending flag."""
    sample_copy = tmp_path / "sample_sub_judice"
    shutil.copytree(PROJECT_ROOT / "data" / "sample", sample_copy)

    res_path = sample_copy / "br_tse_eleicoes__resultados_candidato_municipio.parquet"
    df = pd.read_parquet(res_path)
    # Mark Rio de Janeiro (3304557) mayoral candidates as non-elected (simulating sub judice)
    mask = (df["id_municipio"] == "3304557") & (df["cargo"] == "prefeito")
    df.loc[mask, "resultado"] = "nao eleito"
    df.to_parquet(res_path, index=False)

    cfg = PipelineConfig(
        mode="sample",
        billing_project_id=None,
        target_uf="RJ",
        election_year=2024,
        pib_start_year=2021,
        pib_end_year=2023,
        sample_dir=sample_copy,
        raw_dir=tmp_path / "raw",
        duckdb_path=tmp_path / "processed" / "sub_judice.duckdb",
        dbt_dir=PROJECT_ROOT / "dbt",
        reports_dir=tmp_path / "reports",
    )

    with prefect_test_harness():
        summary = election_gdp_pipeline(config=cfg)

    assert summary["raw_checks_passed"] is True
    assert summary["mart_checks_passed"] is True
    assert summary["mart_counts"]["marts.mart_eleicao_pib_municipio"] == 24

    with duckdb.connect(str(cfg.duckdb_path), read_only=True) as con:
        row = con.execute(
            """
            SELECT is_resultado_prefeito_pendente, partido_prefeito_eleito
            FROM marts.mart_eleicao_pib_municipio
            WHERE id_municipio = '3304557'
            """
        ).fetchone()
    assert row == (True, None)

    report_path = build_report(config=cfg)
    content = report_path.read_text(encoding="utf-8")
    assert "Rio de Janeiro" in content
    assert "is_resultado_prefeito_pendente=true" in content
