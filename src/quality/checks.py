"""Lightweight row-count and null checks executed inside the Prefect pipeline."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

import duckdb

SAMPLE_MIN_MUNICIPALITIES = 24
# Minimum expected municipalities with municipal elections per Brazilian state.
# Notes:
# - DF has no municipal elections (prefeito/vereador).
# - PE uses 184 (Fernando de Noronha is an estadual district without municipal elections).
# - MT uses 141 as a safe lower bound (Boa Esperança do Norte was installed in 2024 and may
#   not yet appear in historical IBGE GDP series).
UF_MIN_MUNICIPALITIES: dict[str, int] = {
    "AC": 22,
    "AL": 102,
    "AM": 62,
    "AP": 16,
    "BA": 417,
    "CE": 184,
    "ES": 78,
    "GO": 246,
    "MA": 217,
    "MG": 853,
    "MS": 79,
    "MT": 141,
    "PA": 144,
    "PB": 223,
    "PE": 184,
    "PI": 224,
    "PR": 399,
    "RJ": 92,
    "RN": 167,
    "RO": 52,
    "RR": 15,
    "RS": 497,
    "SC": 295,
    "SE": 75,
    "SP": 645,
    "TO": 139,
}


class DataQualityError(RuntimeError):
    """Raised when a table fails row-count, distinct-key, or non-null quality checks."""


@dataclass(frozen=True)
class TableExpectation:
    schema: str
    table: str
    min_rows: int
    non_null_columns: tuple[str, ...]
    min_distinct_values: tuple[tuple[str, int], ...] = ()


@dataclass(frozen=True)
class TableCheckResult:
    full_name: str
    row_count: int
    null_counts: dict[str, int]
    passed: bool
    distinct_counts: dict[str, int] = field(default_factory=dict)


def get_expected_municipalities(mode: str = "sample", target_uf: str = "RJ") -> int:
    """Return realistic minimum municipality count for the execution mode and target UF."""
    mode_clean = mode.strip().lower()
    uf_clean = target_uf.strip().upper()
    if mode_clean == "sample":
        return SAMPLE_MIN_MUNICIPALITIES
    if mode_clean == "bigquery":
        if uf_clean not in UF_MIN_MUNICIPALITIES:
            raise ValueError(
                f"Unsupported TARGET_UF={target_uf!r} for municipal election quality checks."
            )
        return UF_MIN_MUNICIPALITIES[uf_clean]
    raise ValueError(f"Unsupported PIPELINE_MODE={mode!r}. Use 'sample' or 'bigquery'.")


def build_raw_expectations(
    mode: str = "sample",
    target_uf: str = "RJ",
) -> tuple[TableExpectation, ...]:
    """Build raw-layer quality expectations with realistic thresholds for the active mode."""
    min_munis = get_expected_municipalities(mode=mode, target_uf=target_uf)
    return (
        TableExpectation(
            schema="raw",
            table="br_bd_diretorios_brasil__municipio",
            min_rows=min_munis,
            non_null_columns=("id_municipio", "nome", "sigla_uf"),
            min_distinct_values=(("id_municipio", min_munis),),
        ),
        TableExpectation(
            schema="raw",
            table="br_ibge_pib__municipio",
            min_rows=min_munis,
            non_null_columns=("id_municipio", "ano", "pib", "va", "impostos_liquidos"),
            min_distinct_values=(("id_municipio", min_munis),),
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
            min_distinct_values=(("id_municipio", min_munis),),
        ),
        TableExpectation(
            schema="raw",
            table="br_tse_eleicoes__resultados_candidato_municipio",
            min_rows=min_munis * 2,
            non_null_columns=("ano", "turno", "id_municipio", "sequencial_candidato", "votos"),
            min_distinct_values=(("id_municipio", min_munis),),
        ),
    )


def build_mart_expectations(
    mode: str = "sample",
    target_uf: str = "RJ",
) -> tuple[TableExpectation, ...]:
    """Build mart-layer quality expectations with realistic thresholds for the active mode."""
    min_munis = get_expected_municipalities(mode=mode, target_uf=target_uf)
    min_parties = 5 if min_munis >= 15 else 1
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
            min_distinct_values=(("id_municipio", min_munis),),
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
            min_distinct_values=(("id_municipio", min_munis),),
        ),
    )


RAW_EXPECTATIONS: tuple[TableExpectation, ...] = build_raw_expectations(
    mode="sample", target_uf="RJ"
)
MART_EXPECTATIONS: tuple[TableExpectation, ...] = build_mart_expectations(
    mode="sample", target_uf="RJ"
)


def _quote_ident(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def run_quality_checks(
    duckdb_path: Path,
    expectations: tuple[TableExpectation, ...],
) -> list[TableCheckResult]:
    """Validate row counts, distinct key coverage, and non-null columns in DuckDB."""
    results: list[TableCheckResult] = []
    failures: list[str] = []

    with duckdb.connect(str(duckdb_path), read_only=True) as con:
        for exp in expectations:
            full_name = f"{exp.schema}.{exp.table}"
            quoted_table = f"{_quote_ident(exp.schema)}.{_quote_ident(exp.table)}"
            row_count = int(con.execute(f"SELECT COUNT(*) FROM {quoted_table}").fetchone()[0])

            null_counts: dict[str, int] = {}
            for col in exp.non_null_columns:
                quoted_col = _quote_ident(col)
                nulls = int(
                    con.execute(
                        f"SELECT COUNT(*) FROM {quoted_table} WHERE {quoted_col} IS NULL"
                    ).fetchone()[0]
                )
                null_counts[col] = nulls

            distinct_counts: dict[str, int] = {}
            distinct_failed = False
            for col, min_distinct in exp.min_distinct_values:
                quoted_col = _quote_ident(col)
                distinct_n = int(
                    con.execute(
                        f"SELECT COUNT(DISTINCT {quoted_col}) FROM {quoted_table}"
                    ).fetchone()[0]
                )
                distinct_counts[col] = distinct_n
                if distinct_n < min_distinct:
                    distinct_failed = True
                    failures.append(
                        f"{full_name}.{col}: expected >= {min_distinct} distinct values, "
                        f"got {distinct_n}"
                    )

            table_failed = (
                row_count < exp.min_rows
                or any(n > 0 for n in null_counts.values())
                or distinct_failed
            )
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
                    distinct_counts=distinct_counts,
                )
            )

    if failures:
        raise DataQualityError("Data quality checks failed:\n- " + "\n- ".join(failures))

    return results
