"""End-to-end integration test for the Prefect flow and analytical report generator."""

from __future__ import annotations

from pathlib import Path

from prefect.testing.utilities import prefect_test_harness

from flows.election_gdp_pipeline import election_gdp_pipeline
from src.config import PROJECT_ROOT, PipelineConfig
from src.reporting.build_report import build_report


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
        "marts.mart_partidos_desempenho_rj": 15,
        "marts.mart_representatividade_municipal": 48,
    }

    report_path = build_report(config=cfg)
    assert report_path.exists()
    content = report_path.read_text(encoding="utf-8")
    assert "Rio de Janeiro 2024 Municipal Elections and Economic Profile" in content
    assert (tmp_path / "reports" / "figures" / "gdp_vs_competitiveness.png").exists()
    assert (tmp_path / "reports" / "figures" / "party_mayoralties_and_gdp.png").exists()
    assert (tmp_path / "reports" / "figures" / "female_representation_by_gdp_tier.png").exists()
