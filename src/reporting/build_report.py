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
        parties = con.execute("SELECT * FROM marts.mart_partidos_desempenho").df()
        rep = con.execute("SELECT * FROM marts.mart_representatividade_municipal").df()
    return muni, parties, rep


def _plot_gdp_vs_competitiveness(
    muni: pd.DataFrame,
    out_path: Path,
    uf: str,
    election_year: int,
) -> None:
    plot_df = muni.dropna(subset=["pib_milhoes_brl", "nep_prefeito_t1"]).copy()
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

    for profile, grp in plot_df.groupby("perfil_economico"):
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

    # Label notable municipalities without cluttering (RJ offsets + dynamic fallback)
    known_offsets = {
        "Rio de Janeiro": (-74, 8),
        "Marica": (6, 5),
        "Niteroi": (6, 5),
        "Campos dos Goytacazes": (6, 5),
        "Petropolis": (-56, -12),
        "Varre-Sai": (6, 5),
    }
    labeled = plot_df[plot_df["nome_municipio"].isin(known_offsets)]
    if labeled.empty and not plot_df.empty:
        top_names = set(plot_df.nlargest(3, "pib_brl")["nome_municipio"].tolist())
        bottom_names = set(plot_df.nsmallest(1, "pib_brl")["nome_municipio"].tolist())
        labeled = plot_df[plot_df["nome_municipio"].isin(top_names | bottom_names)]

    for _, row in labeled.iterrows():
        offset = known_offsets.get(row["nome_municipio"], (6, 5))
        ax.annotate(
            row["nome_municipio"],
            (row["pib_milhoes_brl"] / 1000.0, row["nep_prefeito_t1"]),
            textcoords="offset points",
            xytext=offset,
            fontsize=8,
            color="#222222",
        )

    ax.set_xscale("log")
    if not plot_df.empty:
        ax.set_xlim(right=plot_df["pib_milhoes_brl"].max() / 1000.0 * 1.65)
    ax.set_xlabel("Municipal GDP (BRL billions, log scale)")
    ax.set_ylabel("Effective Number of Mayoral Candidates (Round 1, nominal votes)")
    ax.set_title(f"{uf} {election_year} Mayoral Competitiveness vs. Municipal GDP")
    ax.grid(True, linestyle="--", alpha=0.35)
    ax.legend(frameon=True, fontsize=8.5, loc="best")
    fig.tight_layout()
    fig.savefig(out_path)
    plt.close(fig)


def _plot_party_footprint(
    parties: pd.DataFrame,
    out_path: Path,
    uf: str,
    election_year: int,
) -> None:
    top = parties[parties["qtd_prefeituras_conquistadas"] > 0].sort_values(
        ["pib_governado_bilhoes_brl", "qtd_prefeituras_conquistadas"], ascending=[True, True]
    )

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(10.5, 4.8), dpi=150, sharey=True)

    if not top.empty:
        ax1.barh(top["sigla_partido"], top["qtd_prefeituras_conquistadas"], color="#2b5c8f")
        ax1.set_xlim(0, top["qtd_prefeituras_conquistadas"].max() * 1.18)
        for idx, val in enumerate(top["qtd_prefeituras_conquistadas"]):
            ax1.text(val + 0.12, idx, str(int(val)), va="center", fontsize=8.5)

        ax2.barh(top["sigla_partido"], top["pib_governado_bilhoes_brl"], color="#2e8b57")
        max_gdp = max(float(top["pib_governado_bilhoes_brl"].max()), 1.0)
        ax2.set_xlim(0, max_gdp * 1.24)
        for idx, val in enumerate(top["pib_governado_bilhoes_brl"]):
            ax2.text(val + max_gdp * 0.015, idx, f"R$ {val:.1f}B", va="center", fontsize=8.5)

    ax1.set_xlabel("Mayoralties won (count)")
    ax1.set_title("Mayoralties Won by Party")
    ax1.grid(axis="x", linestyle="--", alpha=0.35)

    ax2.set_xlabel("Governed municipal GDP (BRL billions)")
    ax2.set_title("Total Municipal GDP Governed by Party")
    ax2.grid(axis="x", linestyle="--", alpha=0.35)

    fig.suptitle(
        f"{uf} {election_year} Elections: Party Seat Count vs. Economic Weight",
        fontsize=11.5,
    )
    fig.tight_layout()
    fig.savefig(out_path)
    plt.close(fig)


def _plot_female_representation(
    rep: pd.DataFrame,
    out_path: Path,
    uf: str,
    election_year: int,
) -> None:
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
        label="Female candidates (municipal aggregate, %)",
        color="#4c78a8",
    )
    b2 = ax.bar(
        [i + width / 2 for i in x],
        summary["pct_eleitas"],
        width=width,
        label="Female elected councilors (%)",
        color="#e45756",
    )

    ax.axhline(
        30.0,
        color="#666666",
        linestyle=":",
        linewidth=1.2,
        label="30% legal minimum per party/federation slate (reference)",
    )
    ax.set_xticks(list(x))
    ax.set_xticklabels(summary["faixa_pib"], rotation=12, ha="right", fontsize=8.5)
    ax.set_ylabel("Share (%)")
    ax.set_ylim(0, 48)
    ax.set_title(
        f"{uf} {election_year} City Council Female Representation Across Municipal GDP Quartiles"
    )
    ax.grid(axis="y", linestyle="--", alpha=0.35)
    ax.legend(frameon=True, fontsize=8.0)

    for bars in (b1, b2):
        for bar in bars:
            h = bar.get_height()
            if pd.notna(h):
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

    uf = (
        str(muni["sigla_uf"].dropna().iloc[0]).strip().upper()
        if "sigla_uf" in muni.columns and not muni["sigla_uf"].dropna().empty
        else cfg.target_uf
    )
    state_name = (
        str(muni["nome_uf"].dropna().iloc[0]).strip()
        if "nome_uf" in muni.columns and not muni["nome_uf"].dropna().empty
        else uf
    )
    election_year = (
        int(muni["ano_eleicao"].dropna().iloc[0])
        if "ano_eleicao" in muni.columns and not muni["ano_eleicao"].dropna().empty
        else cfg.election_year
    )
    pib_ref_year = (
        int(muni["ano_pib_referencia"].dropna().iloc[0])
        if "ano_pib_referencia" in muni.columns and not muni["ano_pib_referencia"].dropna().empty
        else cfg.pib_end_year
    )

    figures_dir = cfg.reports_dir / "figures"
    figures_dir.mkdir(parents=True, exist_ok=True)

    fig_gdp_comp = figures_dir / "gdp_vs_competitiveness.png"
    fig_party = figures_dir / "party_mayoralties_and_gdp.png"
    fig_rep = figures_dir / "female_representation_by_gdp_tier.png"

    _plot_gdp_vs_competitiveness(muni, fig_gdp_comp, uf=uf, election_year=election_year)
    _plot_party_footprint(parties, fig_party, uf=uf, election_year=election_year)
    _plot_female_representation(rep, fig_rep, uf=uf, election_year=election_year)

    # Compute exact summary metrics from published marts
    n_munis = len(muni)
    total_pib_b = muni["pib_brl"].sum() / 1e9
    top3_pib_share = muni.nlargest(3, "pib_brl")["pib_brl"].sum() / muni["pib_brl"].sum() * 100.0
    top3_names = ", ".join(muni.nlargest(3, "pib_brl")["nome_municipio"].tolist())

    pending_mask = (
        muni["is_resultado_prefeito_pendente"].fillna(False)
        if "is_resultado_prefeito_pendente" in muni.columns
        else pd.Series(False, index=muni.index)
    )
    pending_munis = muni[pending_mask]["nome_municipio"].tolist()

    runoff_munis = muni[muni["teve_segundo_turno"].fillna(False)]["nome_municipio"].tolist()
    avg_nep_q4 = muni[muni["quartil_pib"] == 4]["nep_prefeito_t1"].mean()
    avg_nep_q1 = muni[muni["quartil_pib"] == 1]["nep_prefeito_t1"].mean()
    avg_margin_q4 = muni[muni["quartil_pib"] == 4]["margem_prefeito_t1_pp"].mean()
    avg_margin_q1 = muni[muni["quartil_pib"] == 1]["margem_prefeito_t1_pp"].mean()

    top_seats_party = parties.sort_values(
        ["qtd_prefeituras_conquistadas", "pib_governado_brl"], ascending=False
    ).iloc[0]
    top_gdp_party = parties.sort_values("pib_governado_brl", ascending=False).iloc[0]

    industrial = muni[muni["perfil_economico"] == "industrial_extractive"]
    non_industrial = muni[muni["perfil_economico"] != "industrial_extractive"]
    if not industrial.empty:
        avg_growth_ind = industrial["crescimento_pib_yoy_pct"].mean()
        avg_growth_other = non_industrial["crescimento_pib_yoy_pct"].mean()
        ind_examples = ", ".join(industrial.nlargest(4, "pib_brl")["nome_municipio"].tolist())
        industrial_sentence = (
            f"Industrial and extractive hubs (such as {ind_examples}) posted an "
            f"average YoY GDP expansion of **{avg_growth_ind:.1f}%**, compared with "
            f"**{avg_growth_other:.1f}%** across non-industrial municipalities."
        )
    else:
        avg_growth_all = muni["crescimento_pib_yoy_pct"].mean()
        industrial_sentence = (
            f"Average YoY municipal GDP growth across the {n_munis} municipalities "
            f"reached **{avg_growth_all:.1f}%**."
        )

    council_rep = rep[rep["cargo"] == "vereador"]
    avg_f_cand = council_rep["pct_mulheres_candidatas"].mean()
    avg_f_elec = council_rep["pct_mulheres_eleitas"].mean()
    q4_f_elec = council_rep[council_rep["quartil_pib"] == 4]["pct_mulheres_eleitas"].mean()
    q1_f_elec = council_rep[council_rep["quartil_pib"] == 1]["pct_mulheres_eleitas"].mean()

    share_col_header = (
        "Share of Sample GDP" if cfg.mode == "sample" else f"Share of {uf} GDP"
    )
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
            f"| Party | Mayoralties Won | Governed GDP (BRL B) | "
            f"{share_col_header} | Council Seats Won |"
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

    mode_description = (
        f"executed with `PIPELINE_MODE=sample` using the versioned offline sample "
        f"({n_munis} municipalities in `{uf}`); running with `PIPELINE_MODE=bigquery` "
        f"updates every figure and table below against all live Base dos Dados "
        f"municipalities for the configured `TARGET_UF`."
        if cfg.mode == "sample"
        else f"executed with `PIPELINE_MODE=bigquery` against live Base dos Dados tables "
        f"covering **{n_munis} municipalities** in **{state_name} (`{uf}`)**."
    )

    pending_note = (
        f" Municipalities with pending mayoral outcomes (`is_resultado_prefeito_pendente=true`, "
        f"e.g., *sub judice* or supplementary elections): **{', '.join(pending_munis)}**."
        if pending_munis
        else ""
    )

    report_content = "\n".join(
        [
            f"# {state_name} ({uf}) {election_year} Municipal Elections and Economic Profile",
            "",
            (
                "This report is generated directly from the dbt mart tables in DuckDB "
                "(`marts.mart_eleicao_pib_municipio`, `marts.mart_partidos_desempenho`, "
                "and `marts.mart_representatividade_municipal`)."
            ),
            "",
            (
                f"Scope of this build: **{n_munis} municipalities in {state_name} (`{uf}`)**, "
                f"combining **{election_year} TSE municipal election results** (`prefeito` and "
                "`vereador`) with the **IBGE municipal GDP series configured for "
                f"{cfg.pib_start_year} to {cfg.pib_end_year}** (single cross-municipality "
                f"reference year: **{pib_ref_year}**) and **Base dos Dados municipality "
                f"directories**. This build was {mode_description}{pending_note}"
            ),
            "",
            (
                "> **Methodological note on vote shares:** Vote percentages and "
                "competitiveness indices (ENP) are calculated over **nominal candidate "
                "votes** from `br_tse_eleicoes.resultados_candidato_municipio`. For "
                "proportional city council races (`vereador`), party-list votes "
                "(*votos de legenda*, stored in `resultados_partido_municipio`) are not "
                "included in the denominator, so shares represent nominal vote shares "
                "rather than official TSE total valid votes."
            ),
            "",
            "## Key Findings",
            "",
            "### 1. Economic concentration shapes the electoral map",
            (
                f"Total municipal GDP across the {n_munis} municipalities in {state_name} "
                f"({pib_ref_year} reference year) reaches **R$ {total_pib_b:.1f} billion**. "
                f"The top three economies alone ({top3_names}) account for "
                f"**{top3_pib_share:.1f}%** of that total. {industrial_sentence}"
            ),
            "",
            "### 2. Party seat count diverges sharply from governed economic weight",
            (
                "Winning the largest number of city halls does not automatically mean "
                "governing the largest share of loaded municipal GDP:"
            ),
            "",
            (
                f"- **{top_seats_name}** won the most mayoralties (**{top_seats_n}** "
                f"municipalities), covering **R$ {top_seats_gdp:.1f} billion** "
                f"({top_seats_pct:.1f}% of loaded GDP)."
            ),
            (
                f"- **{top_gdp_name}** governs the largest economic footprint at "
                f"**R$ {top_gdp_val:.1f} billion** ({top_gdp_pct:.1f}% of loaded GDP) "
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
                "Candidates (ENP) on nominal votes, first-round mayoral races in the top "
                f"GDP quartile (Q4) averaged an ENP of **{avg_nep_q4:.2f}** (average "
                f"leader margin of **{avg_margin_q4:.1f} percentage points**), compared "
                f"with **{avg_nep_q1:.2f}** (average margin of **{avg_margin_q1:.1f} pp**) "
                "in the smallest GDP quartile (Q1). Second-round runoffs occurred in: "
                f"**{runoff_text}**."
            ),
            "",
            "![Mayoral Competitiveness vs Municipal GDP](figures/gdp_vs_competitiveness.png)",
            "",
            (
                "### 4. Female candidate share at the municipal aggregate vs. "
                "elected council seats"
            ),
            (
                "Across city council races (`vereador`), the **municipal aggregate** "
                f"share of female candidates averaged **{avg_f_cand:.1f}%**. Note that "
                "Brazil's statutory 30% gender quota (Lei nº 9.504/1997, art. 10, § 3º) "
                "is enforced **individually per party or federation slate (*chapa*)** "
                "within each municipality, not at the municipal aggregate level shown "
                "here; an aggregate above 30% therefore serves only as a descriptive "
                "benchmark and does not by itself verify per-slate legal compliance. "
                f"At the seat-allocation stage, women won an average of **{avg_f_elec:.1f}%** "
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

    report_path = cfg.reports_dir / f"{uf.lower()}_{election_year}_elections_gdp.md"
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
