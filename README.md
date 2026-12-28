# Base dos Dados Pipeline: Rio de Janeiro 2024 Elections and Municipal GDP

An end-to-end local-first data engineering project built on public Brazilian datasets from [Base dos Dados](https://basedosdados.org/). It joins 2024 municipal election results from TSE with municipal GDP accounts from IBGE and standardized Brazilian municipality directories, focusing on the state of Rio de Janeiro (`RJ`).

The pipeline runs completely offline out of the box using a versioned Parquet sample in `data/sample/` and DuckDB, with no GCP account or credentials required. If you have a Google Cloud billing project, switching `PIPELINE_MODE=bigquery` extracts the full tables directly from Base dos Dados public BigQuery datasets.

## Problem Statement

Municipal election coverage usually looks at vote counts and party seat totals in isolation, without economic context. Joining TSE electoral tables with IBGE municipal GDP accounts makes it possible to answer concrete questions at the municipality level:

1. How does the number of mayoralties won by each party compare with the actual share of state GDP those mayors govern?
2. Are first-round mayoral races more fragmented in larger economies than in smaller, public-sector-dependent municipalities?
3. How does female and demographic representation differ between candidate ballots (subject to Brazil's 30% gender quota) and elected city councilors across GDP tiers?

## Data Sources

All schemas match the official Base dos Dados public BigQuery tables:

| Dataset | Table | Purpose |
| --- | --- | --- |
| `br_bd_diretorios_brasil` | `municipio` | 7-digit IBGE municipality keys, TSE codes, and regional hierarchy |
| `br_ibge_pib` | `municipio` | Municipal GDP, net product taxes, and sectoral gross value added (agriculture, industry, services, public administration) |
| `br_tse_eleicoes` | `candidatos` | Candidate registry for `prefeito` and `vereador` (party, gender, race, education, age, status) |
| `br_tse_eleicoes` | `resultados_candidato_municipio` | Nominal vote counts and outcomes by municipality and election round |

## Architecture

```text
Base dos Dados (BigQuery)         data/sample/*.parquet (offline)
           \                               /
            +------ src/ingestion/ -------+
                          |
                          v
              data/raw/*.parquet -> DuckDB (schema: raw)
                          |
                          v
         Prefect Flow (flows/election_gdp_pipeline.py)
           1. Ingest raw Parquet tables into DuckDB
           2. Run row-count and non-null checks on raw tables
           3. Run dbt build (seeds -> staging -> intermediate -> marts + 84 tests)
           4. Run row-count and non-null checks on mart tables
                          |
                          v
         src/reporting/build_report.py -> reports/rj_2024_elections_gdp.md + PNG charts
```

### Transformation Layers (`dbt/`)

The dbt project runs locally against DuckDB (`dbt/profiles.yml`) and includes a reference BigQuery profile (`dbt/profiles.bigquery.example.yml`).

- **Seeds (`seeds`)**: `rj_regioes_governo` maps RJ municipalities to state planning regions and Metropolitan Region flags.
- **Staging (`staging`, views)**: 1:1 cleaning, casting, key construction, and standardization across all four sources (`stg_bd_municipios`, `stg_ibge_pib`, `stg_tse_candidatos`, `stg_tse_resultados_municipio`).
- **Intermediate (`intermediate`, views)**:
  - `int_municipio_economia`: latest available GDP per municipality, YoY growth, sectoral GVA shares, GDP quartiles, and economic profile classification.
  - `int_eleicao_candidato_votos`: candidate votes enriched with demographics, valid vote shares, within-race rank, and decisive-round flags.
  - `int_eleicao_municipio_competitividade`: Effective Number of Candidates (Laakso-Taagepera index), leader vote share, and victory margin by municipality, office, and round.
- **Marts (`marts`, tables)**:
  - `mart_eleicao_pib_municipio`: one row per municipality combining 2024 mayoral outcome, round-1 competitiveness, council summary, and latest GDP profile.
  - `mart_partidos_desempenho_rj`: party-level mayoralties won, council seats won, vote totals, and total municipal GDP governed.
  - `mart_representatividade_municipal`: candidate pool vs. elected official demographics by municipality, office, and GDP quartile.

### Data Quality and Testing

- **dbt generic tests**: uniqueness, non-null, referential integrity (`relationships`), and `accepted_values` across sources, seeds, staging, intermediate, and mart models.
- **dbt singular tests** (`dbt/tests/`):
  - `assert_pib_components_reconcile.sql`: verifies `va + impostos_liquidos = pib` and that sectoral value added sums to `va`.
  - `assert_vote_shares_sum_to_one.sql`: verifies valid vote shares sum to `1.0` per municipality, office, and round.
  - `assert_single_elected_mayor_per_municipality.sql`: verifies exactly one elected mayor per municipality in the decisive round.
- **Prefect flow checks** (`src/quality/checks.py`): verifies minimum row counts and critical non-null columns after ingestion and after `dbt build`.
- **Python unit and integration tests** (`tests/`): covers query generation, offline ingestion, quality check failure modes, and end-to-end report generation.

## How to Run Locally (Offline Sample)

Requirements: Python 3.11+ and [uv](https://docs.astral.sh/uv/).

```bash
# 1. Install dependencies (including dev tools)
make setup

# 2. Ingest the versioned offline Parquet sample into DuckDB
make ingest

# 3. Run dbt build (seeds, all 10 models, and all 84 dbt data tests)
make build

# 4. Run the full Prefect flow (ingest + quality checks + dbt build)
make flow

# 5. Generate the Markdown report and matplotlib figures
make report

# 6. Run ruff lint, pytest, and dbt parse/test
make test
```

You can also generate dbt documentation locally:

```bash
make docs
```

## Running Against Live Base dos Dados (BigQuery)

No credentials are stored in this repository. To query the full public datasets for all 92 Rio de Janeiro municipalities (or another Brazilian state):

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
