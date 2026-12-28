# Base dos Dados Pipeline: Rio de Janeiro 2024 Elections and Municipal GDP

An end-to-end local-first data engineering project built on public Brazilian datasets from [Base dos Dados](https://basedosdados.org/). It joins 2024 municipal election results from TSE with municipal GDP accounts from IBGE and standardized Brazilian municipality directories, defaulting to the state of Rio de Janeiro (`RJ`) and configurable via `TARGET_UF`.

The pipeline runs completely offline out of the box using a versioned Parquet sample in `data/sample/` and DuckDB, with no GCP account or credentials required. If you have a Google Cloud billing project, switching `PIPELINE_MODE=bigquery` extracts the full tables directly from Base dos Dados public BigQuery datasets.

## Problem Statement

Municipal election coverage usually looks at vote counts and party seat totals in isolation, without economic context. Joining TSE electoral tables with IBGE municipal GDP accounts makes it possible to answer concrete questions at the municipality level:

1. How does the number of mayoralties won by each party compare with the actual share of loaded municipal GDP those mayors govern?
2. Are first-round mayoral races more fragmented in larger economies than in smaller, public-sector-dependent municipalities?
3. How does female and demographic representation differ between municipal candidate pools and elected city councilors across GDP tiers?

## Data Sources

All schemas match the official Base dos Dados public BigQuery tables:

| Dataset | Table | Purpose |
| --- | --- | --- |
| `br_bd_diretorios_brasil` | `municipio` | 7-digit IBGE municipality keys, TSE codes, and regional hierarchy |
| `br_ibge_pib` | `municipio` | Municipal GDP, net product taxes, and sectoral gross value added (agriculture, industry, services, public administration) |
| `br_tse_eleicoes` | `candidatos` | Candidate registry for `prefeito` and `vereador` (party, gender, race, education, age, status) |
| `br_tse_eleicoes` | `resultados_candidato_municipio` | Nominal vote counts and outcomes by municipality and election round |

### Methodological Notes & Limitations

- **Nominal votes vs. *votos de legenda* (`vereador`)**: Because only `br_tse_eleicoes.resultados_candidato_municipio` is ingested (without `resultados_partido_municipio`), all vote totals, vote shares (`pct_votos_nominais`), and Laakso-Taagepera ENP indicators are computed over **nominal candidate votes**. For proportional city council races (`vereador`), party-list votes (*votos de legenda*) are excluded from the denominator, so `pct_votos_nominais` represents nominal vote share rather than official TSE total valid votes.
- **Ordinary elections filter (`tipo_eleicao`)**: BigQuery extraction filters both TSE tables to ordinary elections (`LOWER(TRIM(tipo_eleicao)) IN ('eleicao ordinaria', 'eleição ordinária')`) so supplementary elections held in the same calendar year do not mix into ordinary vote totals or duplicate elected mayors.
- **Pending mayoral outcomes (*sub judice* / supplementary elections)**: In real TSE elections, a municipality may have `0` defined elected mayors due to *sub judice* candidacies, annulled results, or pending supplementary elections. `mart_eleicao_pib_municipio` uses `LEFT JOIN`s and exposes `is_resultado_prefeito_pendente` so those municipalities are never silently dropped; `assert_single_elected_mayor_per_municipality.sql` runs with `severity='warn'` to surface them (and Prefect surfaces dbt warnings in flow logs) without breaking the build, while `assert_at_most_one_elected_mayor_per_municipality.sql` fails as an error if duplicate elected mayors (`> 1`) appear. Pending municipalities remain in the total loaded GDP denominator of `mart_partidos_desempenho.pct_pib_governado`.
- **State-specific seed (`rj_regioes_governo`)**: The seed `dbt/seeds/rj_regioes_governo.csv` maps all **92 Rio de Janeiro (`RJ`) municipalities** to the 8 CEPERJ planning regions and the 22-municipality Metropolitan Region updated per Lei Complementar Estadual nº 184/2018. When running with another state (`TARGET_UF != RJ`), `int_municipio_economia` gracefully falls back to IBGE's `nome_regiao_intermediaria` for `regiao_governo` and sets `is_regiao_metropolitana = false`.
- **Single GDP reference year**: `int_municipio_economia` locks cross-municipality comparisons (totals, quartiles, party GDP footprint) to the global maximum available IBGE GDP year (`assert_single_pib_reference_year.sql`), preventing mixed reference years across municipalities. `assert_all_municipios_have_latest_pib.sql` (`severity='warn'`) surfaces any directory municipality missing GDP in that reference year.
- **Statutory 30% gender quota vs. municipal aggregate**: Brazil's 30% gender quota (Lei nº 9.504/1997, art. 10, § 3º) is legally enforced **per party or federation slate (*chapa*)** in each municipality. `mart_representatividade_municipal` and the generated report present **municipal aggregates** across all parties (with unweighted municipal averages in the report summary), which serve as descriptive benchmarks rather than per-slate legal compliance checks. Missing/undisclosed TSE gender values are normalized to `nao_informado` and excluded from demographic percentage denominators.

## Architecture

```text
Base dos Dados (BigQuery)         data/sample/*.parquet (offline)
           \                               /
            +------ src/ingestion/ -------+
                          |
                          v
              data/raw/*.parquet -> DuckDB (schema: raw + raw._pipeline_metadata)
                          |
                          v
         Prefect Flow (flows/election_gdp_pipeline.py)
           1. Ingest raw Parquet tables into DuckDB (pre-load schema check + transient-only retries)
           2. Run mode-aware row-count, distinct-municipality & non-null checks on raw tables
           3. Run dbt build (seeds -> staging -> intermediate -> marts + dbt data tests, logging warnings)
           4. Run mode-aware row-count, distinct-municipality & non-null checks on mart tables
                          |
                          v
         src/reporting/build_report.py -> reports/<uf>_<year>_elections_gdp.md + PNG charts
```

### Transformation Layers (`dbt/`)

The dbt project runs locally against DuckDB (`dbt/profiles.yml`) and includes a reference BigQuery profile template (`dbt/profiles.bigquery.example.yml`) for users who materialize `raw.br_*` tables directly in BigQuery (`generate_schema_name` prefixes custom schemas with `target.schema` on BigQuery so environments stay isolated). All SQL models and tests use dbt's adapter-portable type macros (`dbt.type_string()`, `dbt.type_float()`, `dbt.type_int()`, `dbt.type_bigint()`) with `flags.duckdb_float_as_double: true` (`dbt-duckdb>=1.12.0`) for DuckDB/BigQuery compatibility without Postgres/DuckDB-specific `::` casts.

- **Seeds (`seeds`)**: `rj_regioes_governo` maps all 92 RJ municipalities to CEPERJ planning regions and RMRJ membership (with automatic IBGE fallback for other states).
- **Staging (`staging`, views)**: 1:1 cleaning, adapter-safe casting, null-safe booleans/vote counts, undisclosed-gender normalization (`nao_informado`), key construction, and standardization across all four sources (`stg_bd_municipios`, `stg_ibge_pib`, `stg_tse_candidatos`, `stg_tse_resultados_municipio`).
- **Intermediate (`intermediate`, views)**:
  - `int_municipio_economia`: single global max-year GDP per municipality, YoY growth, sectoral GVA shares, deterministic GDP quartiles, and economic profile classification.
  - `int_eleicao_candidato_votos`: candidate votes enriched with demographics, post-join nominal vote shares (`pct_votos_nominais`), within-race rank, and decisive-round flags.
  - `int_eleicao_municipio_competitividade`: Effective Number of Candidates (Laakso-Taagepera index on nominal votes), leader nominal vote share, and victory margin by municipality, office, and round.
- **Marts (`marts`, tables)**:
  - `mart_eleicao_pib_municipio`: one row per municipality combining mayoral outcome (with `LEFT JOIN`s and `is_resultado_prefeito_pendente`), round-1 competitiveness, council summary, and single-year GDP profile.
  - `mart_partidos_desempenho`: state-agnostic party-level mayoralties won, council seats won, nominal vote totals, and total municipal GDP governed.
  - `mart_representatividade_municipal`: candidate pool vs. elected official demographics by municipality, office, and GDP quartile.

### Data Quality and Testing

- **dbt generic tests**: uniqueness, non-null (conditional on `not is_resultado_prefeito_pendente` / `qtd_eleitos > 0` where appropriate), referential integrity (`relationships`), and `accepted_values` across sources, seeds, staging, intermediate, and mart models.
- **dbt singular tests** (`dbt/tests/`):
  - `assert_pib_components_reconcile.sql`: verifies non-null GDP/GVA components and reconciles `va + impostos_liquidos = pib` and sectoral GVA sums within a 0.05% relative tolerance (1.0 BRL floor).
  - `assert_single_pib_reference_year.sql`: ensures `int_municipio_economia` compares all municipalities on a single global GDP reference year.
  - `assert_all_municipios_have_latest_pib.sql` (`severity='warn'`): alerts on directory municipalities missing GDP in the global max reference year.
  - `assert_vote_shares_sum_to_one.sql`: verifies nominal vote shares (`pct_votos_nominais`) are non-null and sum to `1.0` per municipality, office, and round.
  - `assert_single_elected_mayor_per_municipality.sql` (`severity='warn'`): alerts on municipalities without exactly one elected mayor (e.g., *sub judice* or supplementary elections) without breaking the build.
  - `assert_at_most_one_elected_mayor_per_municipality.sql` (`severity='error'`): fails the build if duplicate elected mayors (`> 1`) appear for any municipality in the decisive round.
- **Prefect flow checks & selective retries** (`src/quality/checks.py`, `flows/election_gdp_pipeline.py`):
  - Mode-aware `min_rows`, `COUNT(DISTINCT id_municipio)` coverage thresholds across all **26 Brazilian states** (`24` municipalities in `sample` mode, state-exact lower bounds in `bigquery` mode such as `92` for `RJ`, `645` for `SP`, `853` for `MG`), and non-null checks after ingestion and after `dbt build`.
  - Ingestion validates Parquet schemas before mutating DuckDB tables, records provenance in `raw._pipeline_metadata` (consumed by `build_report.py`), and gates retries via `retry_condition_fn=should_retry_ingestion` so only transient network/API errors are retried.
- **Python unit and integration tests** (`tests/`): covers query generation, config validation, atomic schema validation, offline ingestion, distinct-key quality checks across all 26 states, selective retry logic, dbt warning logging, 92-municipality RJ seed integrity, *sub judice* / real TSE NULL quirks, BigQuery SQL portability, and data-driven report generation.

## How to Run Locally (Offline Sample)

Requirements: Python 3.11+ and [uv](https://docs.astral.sh/uv/).

```bash
# 1. Install dependencies (including dev tools)
make setup

# 2. Ingest the versioned offline Parquet sample into DuckDB
make ingest

# 3. Run dbt build (seeds, all 10 models, and all dbt data tests)
make build

# 4. Run the full Prefect flow (ingest + quality checks + dbt build)
make flow

# 5. Generate the Markdown report and matplotlib figures
make report

# 6. Run ruff lint, pytest, and dbt parse/build
make test
```

You can also generate dbt documentation locally:

```bash
make docs
```

## Running Against Live Base dos Dados (BigQuery)

No credentials are stored in this repository. To query the full public datasets for all 92 Rio de Janeiro municipalities (or another Brazilian state via `TARGET_UF`):

1. Install BigQuery dependencies:
   ```bash
   uv sync --extra bigquery
   ```
2. Copy `.env.example` to `.env` and set your GCP billing project ID:
   ```bash
   cp .env.example .env
   ```
   Set `PIPELINE_MODE=bigquery` and `BD_BILLING_PROJECT_ID=your-gcp-project-id` in `.env`.
3. Authenticate with Google Cloud (`gcloud auth application-default login`) and run:
   ```bash
   make flow
   make report
   ```

## Repository Structure

```text
.
├── .env.example
├── .github/workflows/ci.yml
├── Makefile
├── README.md
├── pyproject.toml
├── data/
│   └── sample/                 # Small versioned Parquet sample (24 RJ municipalities)
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml            # Local DuckDB profile
│   ├── profiles.bigquery.example.yml
│   ├── macros/
│   ├── models/
│   │   ├── staging/
│   │   ├── intermediate/
│   │   └── marts/
│   ├── seeds/
│   └── tests/
├── flows/
│   └── election_gdp_pipeline.py
├── reports/
│   ├── figures/
│   └── rj_2024_elections_gdp.md
├── src/
│   ├── config.py
│   ├── ingestion/
│   ├── quality/
│   └── reporting/
└── tests/
```

## Output Report

See [reports/rj_2024_elections_gdp.md](reports/rj_2024_elections_gdp.md) for the generated findings and charts from the offline sample.
