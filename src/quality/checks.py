"""Lightweight row-count and null checks executed inside the Prefect pipeline."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import duckdb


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


RAW_EXPECTATIONS: tuple[TableExpectation, ...] = (
    TableExpectation(
        schema="raw",
        table="br_bd_diretorios_brasil__municipio",
        min_rows=1,
        non_null_columns=("id_municipio", "nome", "sigla_uf"),
    ),
    TableExpectation(
        schema="raw",
        table="br_ibge_pib__municipio",
        min_rows=1,
        non_null_columns=("id_municipio", "ano", "pib", "va", "impostos_liquidos"),
    ),
    TableExpectation(
        schema="raw",
        table="br_tse_eleicoes__candidatos",
        min_rows=1,
        non_null_columns=("ano", "id_municipio", "sequencial_candidato", "cargo", "sigla_partido"),
    ),
    TableExpectation(
        schema="raw",
        table="br_tse_eleicoes__resultados_candidato_municipio",
        min_rows=1,
        non_null_columns=("ano", "turno", "id_municipio", "sequencial_candidato", "votos"),
    ),
)

MART_EXPECTATIONS: tuple[TableExpectation, ...] = (
    TableExpectation(
        schema="marts",
        table="mart_eleicao_pib_municipio",
        min_rows=1,
        non_null_columns=(
            "id_municipio",
            "nome_municipio",
            "pib_brl",
            "partido_prefeito_eleito",
            "nep_prefeito_t1",
        ),
    ),
    TableExpectation(
        schema="marts",
        table="mart_partidos_desempenho_rj",
        min_rows=1,
        non_null_columns=("sigla_partido", "qtd_prefeituras_conquistadas", "pib_governado_brl"),
    ),
    TableExpectation(
        schema="marts",
        table="mart_representatividade_municipal",
        min_rows=1,
        non_null_columns=(
            "representatividade_key",
            "id_municipio",
            "cargo",
            "pct_mulheres_candidatas",
        ),
    ),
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
