"""Generate charts and the Markdown analytical report from DuckDB mart tables."""

from __future__ import annotations

import argparse
from pathlib import Path

import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

from src.config import PipelineConfig


def _load_marts(duckdb_path: Path) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    with duckdb.connect(str(duckdb_path), read_only=True) as con:
        muni = con.execute("SELECT * FROM marts.mart_eleicao_pib_municipio").df()
        parties = con.execute("SELECT * FROM marts.mart_partidos_desempenho_rj").df()
        rep = con.execute("SELECT * FROM marts.mart_representatividade_municipal").df()
    return muni, parties, rep


def _plot_gdp_vs_competitiveness(muni: pd.DataFrame, out_path: Path) -> None:
    fig, ax = plt.subplots(figsize=(8.5, 5.2), dpi=150)

    profile_colors = {
        "industrial_extractive": "#1f77b4",
        "services_driven": "#2ca02c",
        "public_sector_dependent": "#d62728",
        "mixed_economy": "#ff7f0e",
    }
    profile_labels = {
        "industrial_extractive": "Industrial / Extractive",
        "services_driven": "Services-driven",
        "public_sector_dependent": "Public-sector dependent",
        "mixed_economy": "Mixed economy",
    }

    for profile, grp in muni.groupby("perfil_economico"):
        ax.scatter(
            grp["pib_milhoes_brl"] / 1000.0,
            grp["nep_prefeito_t1"],
            s=85,
            alpha=0.85,
            color=profile_colors.get(profile, "#555555"),
            label=profile_labels.get(profile, profile),
            edgecolors="#ffffff",
            linewidths=0.7,
        )

    # Label notable municipalities without cluttering
    label_offsets = {
        "Rio de Janeiro": (-74, 8),
        "Marica": (6, 5),
        "Niteroi": (6, 5),
        "Campos dos Goytacazes": (6, 5),
        "Petropolis": (-56, -12),
        "Varre-Sai": (6, 5),
    }
    for _, row in muni[muni["nome_municipio"].isin(label_offsets)].iterrows():
        ax.annotate(
            row["nome_municipio"],
            (row["pib_milhoes_brl"] / 1000.0, row["nep_prefeito_t1"]),
            textcoords="offset points",
            xytext=label_offsets[row["nome_municipio"]],
            fontsize=8,
            color="#222222",
        )

    ax.set_xscale("log")
    ax.set_xlim(right=muni["pib_milhoes_brl"].max() / 1000.0 * 1.65)
    ax.set_xlabel("Municipal GDP (BRL billions, log scale)")
    ax.set_ylabel("Effective Number of Mayoral Candidates (Round 1)")
    ax.set_title("RJ 2024 Mayoral Competitiveness vs. Municipal GDP")
    ax.grid(True, linestyle="--", alpha=0.35)
    ax.legend(frameon=True, fontsize=8.5, loc="best")
    fig.tight_layout()
    fig.savefig(out_path)
    plt.close(fig)


def _plot_party_footprint(parties: pd.DataFrame, out_path: Path) -> None:
    top = parties[parties["qtd_prefeituras_conquistadas"] > 0].sort_values(
        ["pib_governado_bilhoes_brl", "qtd_prefeituras_conquistadas"], ascending=[True, True]
    )

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10.5, 4.8), dpi=150, sharey=True)

    ax1.barh(top["sigla_partido"], top["qtd_prefeituras_conquistadas"], color="#2b5c8f")
    ax1.set_xlim(0, top["qtd_prefeituras_conquistadas"].max() * 1.18)
    ax1.set_xlabel("Mayoralties won (count)")
    ax1.set_title("Mayoralties Won by Party")
    ax1.grid(axis="x", linestyle="--", alpha=0.35)
    for idx, val in enumerate(top["qtd_prefeituras_conquistadas"]):
        ax1.text(val + 0.12, idx, str(int(val)), va="center", fontsize=8.5)

    ax2.barh(top["sigla_partido"], top["pib_governado_bilhoes_brl"], color="#2e8b57")
    ax2.set_xlim(0, top["pib_governado_bilhoes_brl"].max() * 1.24)
    ax2.set_xlabel("Governed municipal GDP (BRL billions)")
    ax2.set_title("Total Municipal GDP Governed by Party")
    ax2.grid(axis="x", linestyle="--", alpha=0.35)
    for idx, val in enumerate(top["pib_governado_bilhoes_brl"]):
        ax2.text(val + 5.0, idx, f"R$ {val:.1f}B", va="center", fontsize=8.5)

    fig.suptitle("RJ 2024 Elections: Party Seat Count vs. Economic Weight", fontsize=11.5)
    fig.tight_layout()
    fig.savefig(out_path)
    plt.close(fig)


def _plot_female_representation(rep: pd.DataFrame, out_path: Path) -> None:
    council = rep[rep["cargo"] == "vereador"].copy()
    summary = (
        council.groupby(["quartil_pib", "faixa_pib"], as_index=False)
        .agg(
            pct_candidatas=("pct_mulheres_candidatas", "mean"),
            pct_eleitas=("pct_mulheres_eleitas", "mean"),
        )
        .sort_values("quartil_pib")
    )

    x = range(len(summary))
    width = 0.36

    fig, ax = plt.subplots(figsize=(8.5, 4.8), dpi=150)
    b1 = ax.bar(
        [i - width / 2 for i in x],
        summary["pct_candidatas"],
        width=width,
        label="Female candidates (%)",
        color="#4c78a8",
    )
    b2 = ax.bar(
        [i + width / 2 for i in x],
        summary["pct_eleitas"],
        width=width,
        label="Female elected councilors (%)",
        color="#e45756",
    )

    ax.axhline(30.0, color="#666666", linestyle=":", linewidth=1.2, label="30% statutory quota")
    ax.set_xticks(list(x))
    ax.set_xticklabels(summary["faixa_pib"], rotation=12, ha="right", fontsize=8.5)
    ax.set_ylabel("Share (%)")
    ax.set_ylim(0, 45)
    ax.set_title("City Council Female Representation Across Municipal GDP Quartiles")
    ax.grid(axis="y", linestyle="--", alpha=0.35)
    ax.legend(frameon=True, fontsize=8.5)

    for bars in (b1, b2):
        for bar in bars:
            h = bar.get_height()
            ax.text(
                bar.get_x() + bar.get_width() / 2,
                h + 0.8,
                f"{h:.1f}%",
                ha="center",
                va="bottom",
                fontsize=8,
            )

    fig.tight_layout()
    fig.savefig(out_path)
    plt.close(fig)


def build_report(config: PipelineConfig | None = None) -> Path:
    """Query DuckDB marts, render PNG figures, and write the Markdown report."""
    cfg = config or PipelineConfig.from_env()
    muni, parties, rep = _load_marts(cfg.duckdb_path)

    figures_dir = cfg.reports_dir / "figures"
    figures_dir.mkdir(parents=True, exist_ok=True)

    fig_gdp_comp = figures_dir / "gdp_vs_competitiveness.png"
    fig_party = figures_dir / "party_mayoralties_and_gdp.png"
    fig_rep = figures_dir / "female_representation_by_gdp_tier.png"

    _plot_gdp_vs_competitiveness(muni, fig_gdp_comp)
    _plot_party_footprint(parties, fig_party)
    _plot_female_representation(rep, fig_rep)

    # Compute exact summary metrics from published marts
    n_munis = len(muni)
    total_pib_b = muni["pib_brl"].sum() / 1e9
    top3_pib_share = muni.nlargest(3, "pib_brl")["pib_brl"].sum() / muni["pib_brl"].sum() * 100.0
    top3_names = ", ".join(muni.nlargest(3, "pib_brl")["nome_municipio"].tolist())

    runoff_munis = muni[muni["teve_segundo_turno"]]["nome_municipio"].tolist()
    avg_nep_q4 = muni[muni["quartil_pib"] == 4]["nep_prefeito_t1"].mean()
    avg_nep_q1 = muni[muni["quartil_pib"] == 1]["nep_prefeito_t1"].mean()
    avg_margin_q4 = muni[muni["quartil_pib"] == 4]["margem_prefeito_t1_pp"].mean()
    avg_margin_q1 = muni[muni["quartil_pib"] == 1]["margem_prefeito_t1_pp"].mean()

    top_seats_party = parties.sort_values(
        ["qtd_prefeituras_conquistadas", "pib_governado_brl"], ascending=False
    ).iloc[0]
    top_gdp_party = parties.sort_values("pib_governado_brl", ascending=False).iloc[0]

    industrial = muni[muni["perfil_economico"] == "industrial_extractive"]
    avg_growth_ind = industrial["crescimento_pib_yoy_pct"].mean()
    avg_growth_other = muni[muni["perfil_economico"] != "industrial_extractive"][
        "crescimento_pib_yoy_pct"
    ].mean()

    council_rep = rep[rep["cargo"] == "vereador"]
    avg_f_cand = council_rep["pct_mulheres_candidatas"].mean()
    avg_f_elec = council_rep["pct_mulheres_eleitas"].mean()
    q4_f_elec = council_rep[council_rep["quartil_pib"] == 4]["pct_mulheres_eleitas"].mean()
    q1_f_elec = council_rep[council_rep["quartil_pib"] == 1]["pct_mulheres_eleitas"].mean()

    party_table_rows = parties[parties["qtd_prefeituras_conquistadas"] > 0][
        [
            "sigla_partido",
            "qtd_prefeituras_conquistadas",
            "pib_governado_bilhoes_brl",
            "pct_pib_governado",
            "qtd_vereadores_eleitos",
        ]
    ].head(8)

    md_table_lines = [
        (
            "| Party | Mayoralties Won | Governed GDP (BRL B) | "
            "Share of Sample GDP | Council Seats Won |"
        ),
        "| --- | ---: | ---: | ---: | ---: |",
    ]
    for _, r in party_table_rows.iterrows():
        md_table_lines.append(
            f"| {r['sigla_partido']} | {int(r['qtd_prefeituras_conquistadas'])} | "
            f"{r['pib_governado_bilhoes_brl']:.2f} | {r['pct_pib_governado']:.2f}% | "
            f"{int(r['qtd_vereadores_eleitos'])} |"
        )
    party_table_md = "\n".join(md_table_lines)

    runoff_text = ", ".join(runoff_munis) if runoff_munis else "None"
    top_seats_name = top_seats_party["sigla_partido"]
    top_seats_n = int(top_seats_party["qtd_prefeituras_conquistadas"])
    top_seats_gdp = top_seats_party["pib_governado_bilhoes_brl"]
    top_seats_pct = top_seats_party["pct_pib_governado"]
    top_gdp_name = top_gdp_party["sigla_partido"]
    top_gdp_n = int(top_gdp_party["qtd_prefeituras_conquistadas"])
    top_gdp_val = top_gdp_party["pib_governado_bilhoes_brl"]
    top_gdp_pct = top_gdp_party["pct_pib_governado"]

    report_content = "\n".join(
        [
            "# Rio de Janeiro 2024 Municipal Elections and Economic Profile",
            "",
            (
                "This report is generated directly from the dbt mart tables in DuckDB "
                "(`marts.mart_eleicao_pib_municipio`, `marts.mart_partidos_desempenho_rj`, "
                "and `marts.mart_representatividade_municipal`)."
            ),
            "",
            (
                f"Scope of this build: **{n_munis} Rio de Janeiro municipalities**, "
                "combining **2024 TSE municipal election results** (`prefeito` and "
                "`vereador`) with the latest available **IBGE municipal GDP series "
                "(2021 to 2023)** and **Base dos Dados municipality directories**. When "
                "executed with `PIPELINE_MODE=sample`, metrics reflect the versioned "
                "24-municipality offline sample; running with `PIPELINE_MODE=bigquery` "
                "updates every figure and table below against all 92 municipalities "
                "in the state."
            ),
            "",
            "## Key Findings",
            "",
            "### 1. Extreme economic concentration shapes the electoral map",
            (
                f"Total municipal GDP across the {n_munis} municipalities reaches "
                f"**R$ {total_pib_b:.1f} billion**. The top three economies alone "
                f"({top3_names}) account for **{top3_pib_share:.1f}%** of that total. "
                "Industrial and extractive hubs (especially offshore oil municipalities "
                "such as Marica, Macae, Campos dos Goytacazes, and Saquarema) posted an "
                f"average YoY GDP expansion of **{avg_growth_ind:.1f}%**, compared with "
                f"**{avg_growth_other:.1f}%** across non-industrial municipalities."
            ),
            "",
            "### 2. Party seat count diverges sharply from governed economic weight",
            (
                "Winning the largest number of city halls does not automatically mean "
                "governing the largest share of state GDP:"
            ),
            "",
            (
                f"- **{top_seats_name}** won the most mayoralties (**{top_seats_n}** "
                f"municipalities), covering **R$ {top_seats_gdp:.1f} billion** "
                f"({top_seats_pct:.1f}% of total GDP)."
            ),
            (
                f"- **{top_gdp_name}** governs the largest economic footprint at "
                f"**R$ {top_gdp_val:.1f} billion** ({top_gdp_pct:.1f}% of total GDP) "
                f"across **{top_gdp_n}** mayoralties."
            ),
            "",
            party_table_md,
            "",
            "![Party Mayoralties and Governed GDP](figures/party_mayoralties_and_gdp.png)",
            "",
            "### 3. Larger economies attract more fragmented first-round mayoral fields",
            (
                "Measuring competition with the Laakso-Taagepera Effective Number of "
                "Candidates (ENP), first-round mayoral races in the top GDP quartile "
                f"(Q4) averaged an ENP of **{avg_nep_q4:.2f}** (average leader margin "
                f"of **{avg_margin_q4:.1f} percentage points**), compared with "
                f"**{avg_nep_q1:.2f}** (average margin of **{avg_margin_q1:.1f} pp**) "
                "in the smallest GDP quartile (Q1). Second-round runoffs occurred in: "
                f"**{runoff_text}**."
            ),
            "",
            "![Mayoral Competitiveness vs Municipal GDP](figures/gdp_vs_competitiveness.png)",
            "",
            "### 4. The 30% gender quota holds on ballots, but elected council seats still lag",
            (
                "Across city council races (`vereador`), female candidates averaged "
                f"**{avg_f_cand:.1f}%** of the ballot, meeting Brazil's statutory 30% "
                f"party quota. However, women won an average of **{avg_f_elec:.1f}%** "
                "of council seats. The gap narrows slightly in higher-GDP municipalities: "
                f"Q4 economies averaged **{q4_f_elec:.1f}%** female elected councilors "
                f"versus **{q1_f_elec:.1f}%** in Q1 municipalities."
            ),
            "",
            (
                "![Female Representation Across GDP Quartiles]"
                "(figures/female_representation_by_gdp_tier.png)"
            ),
            "",
            "## Reproducing This Report",
            "",
            "```bash",
            "make ingest",
            "make build",
            "make report",
            "```",
            "",
        ]
    )

    report_path = cfg.reports_dir / "rj_2024_elections_gdp.md"
    report_path.write_text(report_content, encoding="utf-8")
    return report_path


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Build Markdown report and charts from DuckDB marts."
    )
    parser.parse_args()
    path = build_report()
    print(f"Report written to {path}")


if __name__ == "__main__":
    main()
