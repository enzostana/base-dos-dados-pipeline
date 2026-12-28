# Rio de Janeiro 2024 Municipal Elections and Economic Profile

This report is generated directly from the dbt mart tables in DuckDB (`marts.mart_eleicao_pib_municipio`, `marts.mart_partidos_desempenho_rj`, and `marts.mart_representatividade_municipal`).

Scope of this build: **24 Rio de Janeiro municipalities**, combining **2024 TSE municipal election results** (`prefeito` and `vereador`) with the latest available **IBGE municipal GDP series (2021 to 2023)** and **Base dos Dados municipality directories**. When executed with `PIPELINE_MODE=sample`, metrics reflect the versioned 24-municipality offline sample; running with `PIPELINE_MODE=bigquery` updates every figure and table below against all 92 municipalities in the state.

## Key Findings

### 1. Extreme economic concentration shapes the electoral map
Total municipal GDP across the 24 municipalities reaches **R$ 894.7 billion**. The top three economies alone (Rio de Janeiro, Marica, Niteroi) account for **63.2%** of that total. Industrial and extractive hubs (especially offshore oil municipalities such as Marica, Macae, Campos dos Goytacazes, and Saquarema) posted an average YoY GDP expansion of **9.5%**, compared with **4.1%** across non-industrial municipalities.

### 2. Party seat count diverges sharply from governed economic weight
Winning the largest number of city halls does not automatically mean governing the largest share of state GDP:

- **PL** won the most mayoralties (**6** municipalities), covering **R$ 97.8 billion** (10.9% of total GDP).
- **PSD** governs the largest economic footprint at **R$ 377.8 billion** (42.2% of total GDP) across **2** mayoralties.

| Party | Mayoralties Won | Governed GDP (BRL B) | Share of Sample GDP | Council Seats Won |
| --- | ---: | ---: | ---: | ---: |
| PL | 6 | 97.80 | 10.93% | 50 |
| PP | 5 | 91.90 | 10.27% | 46 |
| MDB | 3 | 61.82 | 6.91% | 38 |
| PSD | 2 | 377.80 | 42.23% | 54 |
| UNIAO | 2 | 7.56 | 0.84% | 21 |
| PT | 1 | 132.00 | 14.75% | 50 |
| PDT | 1 | 68.50 | 7.66% | 31 |
| CIDADANIA | 1 | 38.40 | 4.29% | 17 |

![Party Mayoralties and Governed GDP](figures/party_mayoralties_and_gdp.png)

### 3. Larger economies attract more fragmented first-round mayoral fields
Measuring competition with the Laakso-Taagepera Effective Number of Candidates (ENP), first-round mayoral races in the top GDP quartile (Q4) averaged an ENP of **2.49** (average leader margin of **40.0 percentage points**), compared with **2.37** (average margin of **23.5 pp**) in the smallest GDP quartile (Q1). Second-round runoffs occurred in: **Niteroi, Petropolis**.

![Mayoral Competitiveness vs Municipal GDP](figures/gdp_vs_competitiveness.png)

### 4. The 30% gender quota holds on ballots, but elected council seats still lag
Across city council races (`vereador`), female candidates averaged **33.3%** of the ballot, meeting Brazil's statutory 30% party quota. However, women won an average of **17.8%** of council seats. The gap narrows slightly in higher-GDP municipalities: Q4 economies averaged **22.9%** female elected councilors versus **13.1%** in Q1 municipalities.

![Female Representation Across GDP Quartiles](figures/female_representation_by_gdp_tier.png)

## Reproducing This Report

```bash
make ingest
make build
make report
```
