"""End-to-end integration tests for Prefect flow, retries, BigQuery SQL portability, and report."""

from __future__ import annotations

import logging
import re
import shutil
import subprocess
from pathlib import Path

import duckdb
import pandas as pd
import pytest
from prefect import flow
from prefect.states import Failed

from flows.election_gdp_pipeline import (
    dbt_build_task,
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
    assert len(sql_files) >= 13

    forbidden_patterns = (
        (r"::", "Postgres/DuckDB '::' cast operator"),
        (r"\bas\s+varchar\b", "raw 'as varchar' cast (use dbt.type_string())"),
        (r"\bas\s+double\b", "raw 'as double' cast (use dbt.type_float())"),
    )

    violations: list[str] = []
    for path in sql_files:
        text = path.read_text(encoding="utf-8")
        code_only = "\n".join(
            line for line in text.splitlines() if not line.lstrip().startswith("--")
        )
        for pattern, label in forbidden_patterns:
            if re.search(pattern, code_only, flags=re.IGNORECASE):
                violations.append(f"{path.relative_to(PROJECT_ROOT)}: {label}")

    assert violations == []


def test_rj_seed_covers_all_92_municipalities() -> None:
    seed_path = PROJECT_ROOT / "dbt" / "seeds" / "rj_regioes_governo.csv"
    df = pd.read_csv(seed_path, dtype={"id_municipio": str})
    assert len(df) == 92
    assert df["id_municipio"].nunique() == 92
    assert df["id_municipio"].str.match(r"^33\d{5}$").all()
    assert int(df["is_regiao_metropolitana"].sum()) == 22
    assert df["regiao_governo"].nunique() == 8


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
    prefect_harness: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    attempts = 0

    def fake_run_ingestion(*_args: object, **_kwargs: object) -> dict[str, int]:
        nonlocal attempts
        attempts += 1
        raise ValueError("BD_BILLING_PROJECT_ID is required")

    monkeypatch.setattr("flows.election_gdp_pipeline.run_ingestion", fake_run_ingestion)

    @flow(name="test-no-retry-flow")
    def _runner() -> dict[str, int]:
        return ingest_task.with_options(retry_delay_seconds=0)(mode="bigquery")

    with pytest.raises(ValueError, match="BD_BILLING_PROJECT_ID"):
        _runner()

    assert attempts == 1


def test_ingest_task_retries_on_transient_error(
    prefect_harness: None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    attempts = 0

    def flaky_run_ingestion(*_args: object, **_kwargs: object) -> dict[str, int]:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise ConnectionError("temporary network glitch")
        return {"br_bd_diretorios_brasil__municipio": 24}

    monkeypatch.setattr("flows.election_gdp_pipeline.run_ingestion", flaky_run_ingestion)

    @flow(name="test-retry-flow")
    def _runner() -> dict[str, int]:
        return ingest_task.with_options(retry_delay_seconds=0)(mode="sample")

    result = _runner()
    assert attempts == 2
    assert result == {"br_bd_diretorios_brasil__municipio": 24}


def test_dbt_build_task_logs_dbt_warnings(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    fake_stdout = (
        "06:00:01  1 of 2 WARN 1 assert_single_elected_mayor_per_municipality [WARN 1 in 0.1s]\n"
        "06:00:02  Done. PASS=1 WARN=1 ERROR=0 SKIP=0 NO-OP=0 REUSED=0 TOTAL=2\n"
    )

    def fake_run(*_args: object, **_kwargs: object) -> subprocess.CompletedProcess[str]:
        return subprocess.CompletedProcess(
            args=["dbt", "build"],
            returncode=0,
            stdout=fake_stdout,
            stderr="",
        )

    test_logger = logging.getLogger("test.dbt_build_warnings")
    monkeypatch.setattr("flows.election_gdp_pipeline._resolve_dbt_executable", lambda: "dbt")
    monkeypatch.setattr("flows.election_gdp_pipeline.subprocess.run", fake_run)
    monkeypatch.setattr("flows.election_gdp_pipeline.get_run_logger", lambda: test_logger)

    with caplog.at_level(logging.INFO, logger="test.dbt_build_warnings"):
        out = dbt_build_task.fn(PROJECT_ROOT / "dbt", tmp_path / "dummy.duckdb")

    assert "WARN 1 assert_single_elected_mayor_per_municipality" in out
    assert any(
        rec.levelno == logging.WARNING
        and "assert_single_elected_mayor_per_municipality" in rec.message
        for rec in caplog.records
    )


def test_end_to_end_prefect_flow_and_report(
    prefect_harness: None,
    tmp_path: Path,
) -> None:
    cfg = PipelineConfig(
        mode="sample",
        billing_project_id=None,
        target_uf="RJ",
        election_year=2024,
        pib_start_year=2019,
        pib_end_year=2023,
        sample_dir=PROJECT_ROOT / "data" / "sample",
        raw_dir=tmp_path / "raw",
        duckdb_path=tmp_path / "processed" / "e2e.duckdb",
        dbt_dir=PROJECT_ROOT / "dbt",
        reports_dir=tmp_path / "reports",
    )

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
    # Must reflect actual DuckDB GDP years (2021 to 2023), not config's 2019 default
    assert "loaded for 2021 to 2023" in content
    assert "2019 to 2023" not in content
    assert "per party or federation slate" in content
    assert "unweighted municipal average" in content
    assert "nominal candidate votes" in content
    assert (tmp_path / "reports" / "figures" / "gdp_vs_competitiveness.png").exists()
    assert (tmp_path / "reports" / "figures" / "party_mayoralties_and_gdp.png").exists()
    assert (tmp_path / "reports" / "figures" / "female_representation_by_gdp_tier.png").exists()

    # Verify build_report respects mode recorded in raw._pipeline_metadata even if cfg.mode='sample'
    with duckdb.connect(str(cfg.duckdb_path)) as con:
        con.execute("UPDATE raw._pipeline_metadata SET mode = 'bigquery'")
    bq_report_path = build_report(config=cfg)
    bq_content = bq_report_path.read_text(encoding="utf-8")
    assert "PIPELINE_MODE=bigquery" in bq_content
    assert "Share of RJ GDP" in bq_content

    # Verify narrative adapts when one party leads both mayoral count and governed GDP
    with duckdb.connect(str(cfg.duckdb_path)) as con:
        con.execute(
            """
            UPDATE marts.mart_partidos_desempenho
            SET qtd_prefeituras_conquistadas = CASE WHEN sigla_partido = 'PSD' THEN 24 ELSE 0 END,
                pib_governado_brl = CASE WHEN sigla_partido = 'PSD' THEN 894700000000 ELSE 0 END,
                pib_governado_bilhoes_brl = CASE WHEN sigla_partido = 'PSD' THEN 894.7 ELSE 0.0 END,
                pct_pib_governado = CASE WHEN sigla_partido = 'PSD' THEN 100.0 ELSE 0.0 END
            """
        )
    unified_content = build_report(config=cfg).read_text(encoding="utf-8")
    assert "One party leads both mayoral count and governed economic weight" in unified_content


def test_sub_judice_and_live_tse_null_quirks_handled_cleanly(
    prefect_harness: None,
    tmp_path: Path,
) -> None:
    """Real TSE quirks (sub judice, NULL/undisclosed genero, NULL resultado) must not break dbt."""
    sample_copy = tmp_path / "sample_quirks"
    shutil.copytree(PROJECT_ROOT / "data" / "sample", sample_copy)

    # 1. Simulate sub judice + NULL resultado on Rio de Janeiro (3304557) mayoral candidates
    res_path = sample_copy / "br_tse_eleicoes__resultados_candidato_municipio.parquet"
    res_df = pd.read_parquet(res_path)
    mask = (res_df["id_municipio"] == "3304557") & (res_df["cargo"] == "prefeito")
    res_df.loc[mask, "resultado"] = None
    res_df.to_parquet(res_path, index=False)

    # 2. Simulate NULL and 'não divulgável' genero in candidatos
    cand_path = sample_copy / "br_tse_eleicoes__candidatos.parquet"
    cand_df = pd.read_parquet(cand_path)
    cand_df.loc[cand_df.index[0], "genero"] = None
    cand_df.loc[cand_df.index[1], "genero"] = "não divulgável"
    cand_df.to_parquet(cand_path, index=False)

    cfg = PipelineConfig(
        mode="sample",
        billing_project_id=None,
        target_uf="RJ",
        election_year=2024,
        pib_start_year=2021,
        pib_end_year=2023,
        sample_dir=sample_copy,
        raw_dir=tmp_path / "raw",
        duckdb_path=tmp_path / "processed" / "quirks.duckdb",
        dbt_dir=PROJECT_ROOT / "dbt",
        reports_dir=tmp_path / "reports",
    )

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
        null_is_eleito = con.execute(
            "SELECT COUNT(*) FROM staging.stg_tse_resultados_municipio WHERE is_eleito IS NULL"
        ).fetchone()[0]
        undisclosed_count = con.execute(
            "SELECT COUNT(*) FROM staging.stg_tse_candidatos WHERE genero = 'nao_informado'"
        ).fetchone()[0]

    assert row == (True, None)
    assert null_is_eleito == 0
    assert undisclosed_count == 2

    report_path = build_report(config=cfg)
    content = report_path.read_text(encoding="utf-8")
    assert "Rio de Janeiro" in content
    assert "is_resultado_prefeito_pendente=true" in content
    assert "sum to less than 100%" in content
