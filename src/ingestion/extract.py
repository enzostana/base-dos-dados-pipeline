"""Ingest Base dos Dados tables from either the offline Parquet sample or BigQuery."""

from __future__ import annotations

import argparse
import logging
import shutil
from pathlib import Path

import duckdb

from src.config import PipelineConfig
from src.ingestion.queries import TABLE_NAMES, build_queries

logger = logging.getLogger(__name__)


class SchemaValidationError(ValueError):
    """Raised when an ingested raw table does not match required source columns."""


REQUIRED_COLUMNS: dict[str, tuple[str, ...]] = {
    "br_bd_diretorios_brasil__municipio": (
        "id_municipio",
        "id_municipio_tse",
        "nome",
        "sigla_uf",
        "nome_uf",
        "nome_regiao",
        "nome_regiao_imediata",
        "nome_regiao_intermediaria",
        "capital_uf",
    ),
    "br_ibge_pib__municipio": (
        "id_municipio",
        "ano",
        "pib",
        "impostos_liquidos",
        "va",
        "va_agropecuaria",
        "va_industria",
        "va_servicos",
        "va_adespss",
    ),
    "br_tse_eleicoes__candidatos": (
        "ano",
        "sigla_uf",
        "id_municipio",
        "sequencial_candidato",
        "numero_candidato",
        "nome_urna",
        "cargo",
        "sigla_partido",
        "genero",
        "raca",
        "instrucao",
        "idade",
        "situacao",
    ),
    "br_tse_eleicoes__resultados_candidato_municipio": (
        "ano",
        "turno",
        "sigla_uf",
        "id_municipio",
        "id_municipio_tse",
        "cargo",
        "sigla_partido",
        "sequencial_candidato",
        "votos",
        "resultado",
    ),
}


def _extract_from_sample(config: PipelineConfig) -> dict[str, Path]:
    """Copy versioned sample Parquet files into data/raw."""
    config.raw_dir.mkdir(parents=True, exist_ok=True)
    outputs: dict[str, Path] = {}

    for table_name in TABLE_NAMES:
        src_path = config.sample_dir / f"{table_name}.parquet"
        if not src_path.exists():
            raise FileNotFoundError(
                f"Sample Parquet not found: {src_path}. "
                "Run `python -m src.ingestion.generate_sample` first."
            )
        dst_path = config.raw_dir / f"{table_name}.parquet"
        shutil.copy2(src_path, dst_path)
        outputs[table_name] = dst_path
        logger.info("Copied sample table %s -> %s", table_name, dst_path)

    return outputs


def _extract_from_bigquery(config: PipelineConfig) -> dict[str, Path]:
    """Query public Base dos Dados tables on BigQuery via `basedosdados`."""
    if not config.billing_project_id:
        raise ValueError(
            "BD_BILLING_PROJECT_ID is required when PIPELINE_MODE=bigquery. "
            "Set it in .env or use --mode sample for offline execution."
        )

    try:
        import basedosdados as bd
    except ImportError as exc:
        raise ImportError(
            "The `basedosdados` package is not installed. "
            "Install BigQuery support with `uv sync --extra bigquery`."
        ) from exc

    config.raw_dir.mkdir(parents=True, exist_ok=True)
    queries = build_queries(
        uf=config.target_uf,
        election_year=config.election_year,
        pib_start_year=config.pib_start_year,
        pib_end_year=config.pib_end_year,
    )

    outputs: dict[str, Path] = {}
    for table_name, sql in queries.items():
        logger.info("Querying BigQuery for %s (UF=%s)", table_name, config.target_uf)
        df = bd.read_sql(sql, billing_project_id=config.billing_project_id)
        dst_path = config.raw_dir / f"{table_name}.parquet"
        df.to_parquet(dst_path, index=False)
        outputs[table_name] = dst_path
        logger.info("Saved %d rows to %s", len(df), dst_path)

    return outputs


def _validate_parquet_schema(
    con: duckdb.DuckDBPyConnection,
    table_name: str,
    parquet_path: Path,
) -> None:
    """Verify required columns exist in a Parquet file before replacing raw tables."""
    expected_cols = REQUIRED_COLUMNS.get(table_name)
    if not expected_cols:
        return
    resolved = parquet_path.resolve().as_posix()
    actual_cols = {
        row[0]
        for row in con.execute(
            "DESCRIBE SELECT * FROM read_parquet(?)",
            [resolved],
        ).fetchall()
    }
    missing = [col for col in expected_cols if col not in actual_cols]
    if missing:
        raise SchemaValidationError(
            f"raw.{table_name} is missing required columns: {missing}"
        )


def _write_ingestion_metadata(
    con: duckdb.DuckDBPyConnection,
    config: PipelineConfig,
) -> None:
    """Persist ingestion provenance in DuckDB so reporting reflects actual loaded data."""
    con.execute(
        """
        CREATE OR REPLACE TABLE raw._pipeline_metadata (
            mode VARCHAR,
            target_uf VARCHAR,
            election_year INTEGER,
            pib_start_year INTEGER,
            pib_end_year INTEGER,
            ingested_at_utc TIMESTAMP
        )
        """
    )
    con.execute(
        """
        INSERT INTO raw._pipeline_metadata
        VALUES (?, ?, ?, ?, ?, CURRENT_TIMESTAMP)
        """,
        [
            config.mode,
            config.target_uf,
            config.election_year,
            config.pib_start_year,
            config.pib_end_year,
        ],
    )


def load_raw_to_duckdb(
    raw_files: dict[str, Path],
    duckdb_path: Path,
    config: PipelineConfig | None = None,
) -> dict[str, int]:
    """Validate and load extracted Parquet files into the `raw` schema in DuckDB."""
    unknown_tables = [t for t in raw_files if t not in REQUIRED_COLUMNS]
    if unknown_tables:
        raise ValueError(f"Unsupported raw table names: {unknown_tables}")

    duckdb_path.parent.mkdir(parents=True, exist_ok=True)
    row_counts: dict[str, int] = {}

    with duckdb.connect(str(duckdb_path)) as con:
        # Validate every Parquet schema before mutating any raw table in DuckDB.
        for table_name, parquet_path in raw_files.items():
            _validate_parquet_schema(con, table_name, parquet_path)

        con.execute("CREATE SCHEMA IF NOT EXISTS raw")
        for table_name, parquet_path in raw_files.items():
            resolved = parquet_path.resolve().as_posix()
            con.execute(
                f'CREATE OR REPLACE TABLE raw."{table_name}" AS SELECT * FROM read_parquet(?)',
                [resolved],
            )
            count = con.execute(f'SELECT COUNT(*) FROM raw."{table_name}"').fetchone()[0]
            row_counts[table_name] = int(count)
            logger.info("Loaded raw.%s (%d rows) into %s", table_name, count, duckdb_path)

        if config is not None:
            _write_ingestion_metadata(con, config)

    return row_counts


def run_ingestion(
    mode: str | None = None,
    config: PipelineConfig | None = None,
) -> dict[str, int]:
    """Execute extraction (sample or BigQuery) and load raw tables into DuckDB."""
    cfg = config or PipelineConfig.from_env(mode_override=mode)
    logger.info("Starting ingestion in mode=%s (UF=%s)", cfg.mode, cfg.target_uf)

    if cfg.mode == "sample":
        if cfg.target_uf != "RJ":
            logger.warning(
                "Offline sample only covers RJ municipalities; "
                "ignoring TARGET_UF=%s in sample mode.",
                cfg.target_uf,
            )
        raw_files = _extract_from_sample(cfg)
    else:
        raw_files = _extract_from_bigquery(cfg)

    return load_raw_to_duckdb(raw_files, cfg.duckdb_path, config=cfg)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    parser = argparse.ArgumentParser(description="Ingest Base dos Dados datasets into DuckDB.")
    parser.add_argument(
        "--mode",
        choices=["sample", "bigquery"],
        default=None,
        help="Override PIPELINE_MODE from environment.",
    )
    args = parser.parse_args()
    counts = run_ingestion(mode=args.mode)
    for table, count in counts.items():
        print(f"raw.{table}: {count} rows")


if __name__ == "__main__":
    main()
