# Rio de Janeiro (RJ) 2024 Municipal Elections and Economic Profile

This report is generated directly from the dbt mart tables in DuckDB (`marts.mart_eleicao_pib_municipio`, `marts.mart_partidos_desempenho`, and `marts.mart_representatividade_municipal`).

Scope of this build: **24 municipalities in Rio de Janeiro (`RJ`)**, combining **2024 TSE municipal election results** (`prefeito` and `vereador`) with the **IBGE municipal GDP series loaded for 2021 to 2023** (single cross-municipality reference year: **2023**) and **Base dos Dados municipality directories**. This build was executed with `PIPELINE_MODE=sample` using the versioned offline sample (24 municipalities in `RJ`); running with `PIPELINE_MODE=bigquery` updates every figure and table below against all live Base dos Dados municipalities for the configured `TARGET_UF`.

> **Methodological note on vote shares:** Vote percentages and competitiveness indices (ENP) are calculated over **nominal candidate votes** from `br_tse_eleicoes.resultados_candidato_municipio`. For proportional city council races (`vereador`), party-list votes (*votos de legenda*, stored in `resultados_partido_municipio`) are not included in the denominator, so shares represent nominal vote shares rather than official TSE total valid votes.

## Key Findings

### 1. Economic concentration shapes the electoral map
Total municipal GDP across the 24 municipalities in Rio de Janeiro (2023 reference year) reaches **R$ 894.7 billion**. The top 3 economies alone (Rio de Janeiro, Marica, Niteroi) account for **63.2%** of that total. Industrial and extractive hubs (such as Marica, Campos dos Goytacazes, Macae, Saquarema) posted an average YoY GDP expansion of **9.5%**, compared with **4.1%** across non-industrial municipalities.

### 2. Party seat count diverges from governed economic weight
Winning the largest number of city halls does not automatically mean governing the largest share of loaded municipal GDP:

- **PL** won the most mayoralties (**6** municipalities), covering **R$ 97.8 billion** (10.9% of loaded GDP).
- **PSD** governs the largest economic footprint at **R$ 377.8 billion** (42.2% of loaded GDP) across **2** mayoralties.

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

### 3. First-round mayoral fragmentation is higher in larger economies
Measuring competition with the Laakso-Taagepera Effective Number of Candidates (ENP) on nominal votes, first-round mayoral races in the top GDP quartile (Q4) averaged an ENP of **2.49**, compared with **2.37** in the smallest GDP quartile (Q1). At the same time, first-round leader victory margins were wider in Q4 (**40.0 percentage points**) than in Q1 (**23.5 pp**). Second-round runoffs occurred in: **Niteroi, Petropolis**.

![Mayoral Competitiveness vs Municipal GDP](figures/gdp_vs_competitiveness.png)

### 4. Female candidate share at the municipal aggregate vs. elected council seats
Across city council races (`vereador`), the **unweighted municipal average** of female candidate share reached **33.3%**. Note that Brazil's statutory 30% gender quota (Lei nº 9.504/1997, art. 10, § 3º) is enforced **individually per party or federation slate (*chapa*)** within each municipality, not at the municipal aggregate level shown here; an aggregate above 30% therefore serves only as a descriptive benchmark and does not by itself verify per-slate legal compliance. At the seat-allocation stage, the unweighted municipal average of female elected councilors was **17.8%**. Elected representation is higher in top-GDP municipalities: Q4 economies averaged **22.9%** female elected councilors versus **13.1%** in Q1 municipalities (unweighted municipal averages).

![Female Representation Across GDP Quartiles](figures/female_representation_by_gdp_tier.png)

## Reproducing This Report

```bash
make ingest
make build
make report
```
