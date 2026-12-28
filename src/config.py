"""Central configuration loaded from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent


@dataclass(frozen=True)
class PipelineConfig:
    """Runtime settings for ingestion, dbt build, and reporting."""

    mode: str
    billing_project_id: str | None
    target_uf: str
    election_year: int
    pib_start_year: int
    pib_end_year: int
    sample_dir: Path
    raw_dir: Path
    duckdb_path: Path
    dbt_dir: Path
    reports_dir: Path

    @classmethod
    def from_env(cls, mode_override: str | None = None) -> PipelineConfig:
        """Build configuration from .env and process environment."""
        load_dotenv(PROJECT_ROOT / ".env", override=False)

        mode = (mode_override or os.getenv("PIPELINE_MODE", "sample")).strip().lower()
        if mode not in {"sample", "bigquery"}:
            raise ValueError(f"Unsupported PIPELINE_MODE={mode!r}. Use 'sample' or 'bigquery'.")

        billing_project_id = os.getenv("BD_BILLING_PROJECT_ID", "").strip() or None
        target_uf = os.getenv("TARGET_UF", "RJ").strip().upper()
        election_year = int(os.getenv("ELECTION_YEAR", "2024"))
        pib_start_year = int(os.getenv("PIB_START_YEAR", "2019"))
        pib_end_year = int(os.getenv("PIB_END_YEAR", "2023"))

        def _resolve_path(env_var: str, default_rel: str) -> Path:
            raw = os.getenv(env_var, default_rel).strip() or default_rel
            path = Path(raw)
            return path if path.is_absolute() else PROJECT_ROOT / path

        return cls(
            mode=mode,
            billing_project_id=billing_project_id,
            target_uf=target_uf,
            election_year=election_year,
            pib_start_year=pib_start_year,
            pib_end_year=pib_end_year,
            sample_dir=_resolve_path("DATA_SAMPLE_DIR", "data/sample"),
            raw_dir=_resolve_path("DATA_RAW_DIR", "data/raw"),
            duckdb_path=_resolve_path("DUCKDB_PATH", "data/processed/elections_gdp.duckdb"),
            dbt_dir=PROJECT_ROOT / "dbt",
            reports_dir=PROJECT_ROOT / "reports",
        )
