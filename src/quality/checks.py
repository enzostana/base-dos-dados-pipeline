"""Lightweight row-count and null checks executed inside the Prefect pipeline."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import duckdb

SAMPLE_MIN_MUNICIPALITIES = 24
UF_MIN_MUNICIPALITIES: dict[str, int] = {
    "RJ": 92,
}


class DataQualityError(RuntimeError):
    """Raised when a table fails row-count or non-null quality checks."""


@dataclass(frozen=True)
class TableExpectation:
    schema: str
    table: str
    min_rows: int
    non_null_columns: tuple[str, ...]


@dataclass(frozen=True)
class TableCheckResult:
    full_name: str
    row_count: int
    null_counts: dict[str, int]
    passed: bool


def get_expected_municipalities(mode: str = "sample", target_uf: str = "RJ") -> int:
    """Return realistic minimum municipality count for the execution mode and target UF."""
    mode_clean = mode.strip().lower()
    uf_clean = target_uf.strip().upper()
    if mode_clean == "sample":
        return SAMPLE_MIN_MUNICIPALITIES
    if mode_clean == "bigquery":
        return UF_MIN_MUNICIPALITIES.get(uf_clean, 1)
    raise ValueError(f"Unsupported PIPELINE_MODE={mode!r}. Use 'sample' or 'bigquery'.")


def build_raw_expectations(
    mode: str = "sample",
    target_uf: str = "RJ",
) -> tuple[TableExpectation, ...]:
    """Build raw-layer quality expectations with realistic min_rows for the active mode."""
    min_munis = get_expected_municipalities(mode=mode, target_uf=target_uf)
    return (
        TableExpectation(
            schema="raw",
            table="br_bd_diretorios_brasil__municipio",
            min_rows=min_munis,
            non_null_columns=("id_municipio", "nome", "sigla_uf"),
        ),
        TableExpectation(
            schema="raw",
            table="br_ibge_pib__municipio",
            min_rows=min_munis,
            non_null_columns=("id_municipio", "ano", "pib", "va", "impostos_liquidos"),
        ),
        TableExpectation(
            schema="raw",
            table="br_tse_eleicoes__candidatos",
            min_rows=min_munis * 2,
            non_null_columns=(
                "ano",
                "id_municipio",
                "sequencial_candidato",
                "cargo",
                "sigla_partido",
            ),
        ),
        TableExpectation(
            schema="raw",
            table="br_tse_eleicoes__resultados_candidato_municipio",
            min_rows=min_munis * 2,
            non_null_columns=("ano", "turno", "id_municipio", "sequencial_candidato", "votos"),
        ),
    )


def build_mart_expectations(
    mode: str = "sample",
    target_uf: str = "RJ",
) -> tuple[TableExpectation, ...]:
    """Build mart-layer quality expectations with realistic min_rows for the active mode."""
    min_munis = get_expected_municipalities(mode=mode, target_uf=target_uf)
    min_parties = 5 if min_munis >= SAMPLE_MIN_MUNICIPALITIES else 1
    return (
        TableExpectation(
            schema="marts",
            table="mart_eleicao_pib_municipio",
            min_rows=min_munis,
            non_null_columns=(
                "id_municipio",
                "nome_municipio",
                "nome_uf",
                "pib_brl",
                "is_resultado_prefeito_pendente",
            ),
        ),
        TableExpectation(
            schema="marts",
            table="mart_partidos_desempenho",
            min_rows=min_parties,
            non_null_columns=(
                "sigla_partido",
                "qtd_prefeituras_conquistadas",
                "pib_governado_brl",
            ),
        ),
        TableExpectation(
            schema="marts",
            table="mart_representatividade_municipal",
            min_rows=min_munis * 2,
            non_null_columns=(
                "representatividade_key",
                "id_municipio",
                "cargo",
                "pct_mulheres_candidatas",
            ),
        ),
    )


RAW_EXPECTATIONS: tuple[TableExpectation, ...] = build_raw_expectations(
    mode="sample", target_uf="RJ"
)
MART_EXPECTATIONS: tuple[TableExpectation, ...] = build_mart_expectations(
    mode="sample", target_uf="RJ"
)


def run_quality_checks(
    duckdb_path: Path,
    expectations: tuple[TableExpectation, ...],
) -> list[TableCheckResult]:
    """Validate row counts and non-null columns for each expected table in DuckDB."""
    results: list[TableCheckResult] = []
    failures: list[str] = []

    with duckdb.connect(str(duckdb_path), read_only=True) as con:
        for exp in expectations:
            full_name = f"{exp.schema}.{exp.table}"
            row_count = int(con.execute(f"SELECT COUNT(*) FROM {full_name}").fetchone()[0])

            null_counts: dict[str, int] = {}
            for col in exp.non_null_columns:
                nulls = int(
                    con.execute(
                        f"SELECT COUNT(*) FROM {full_name} WHERE {col} IS NULL"
                    ).fetchone()[0]
                )
                null_counts[col] = nulls

            table_failed = row_count < exp.min_rows or any(n > 0 for n in null_counts.values())
            if row_count < exp.min_rows:
                failures.append(f"{full_name}: expected >= {exp.min_rows} rows, got {row_count}")
            for col, nulls in null_counts.items():
                if nulls > 0:
                    failures.append(f"{full_name}.{col}: found {nulls} NULL values")

            results.append(
                TableCheckResult(
                    full_name=full_name,
                    row_count=row_count,
                    null_counts=null_counts,
                    passed=not table_failed,
                )
            )

    if failures:
        raise DataQualityError("Data quality checks failed:\n- " + "\n- ".join(failures))

    return results
