"""Generate charts and the Markdown analytical report from DuckDB mart tables."""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from pathlib import Path

import duckdb
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd

from src.config import PipelineConfig


@dataclass(frozen=True)
class ReportContext:
    """Loaded mart tables plus actual warehouse provenance from DuckDB."""

    muni: pd.DataFrame
    parties: pd.DataFrame
    rep: pd.DataFrame
    ingested_mode: str | None
    pib_min_year: int | None
    pib_max_year: int | None


def _load_report_context(duckdb_path: Path) -> ReportContext:
    with duckdb.connect(str(duckdb_path), read_only=True) as con:
        muni = con.execute("SELECT * FROM marts.mart_eleicao_pib_municipio").df()
        parties = con.execute("SELECT * FROM marts.mart_partidos_desempenho").df()
        rep = con.execute("SELECT * FROM marts.mart_representatividade_municipal").df()

        ingested_mode: str | None = None
        try:
            meta_row = con.execute(
                "SELECT mode FROM raw._pipeline_metadata LIMIT 1"
            ).fetchone()
            if meta_row and meta_row[0]:
                ingested_mode = str(meta_row[0]).strip().lower()
        except duckdb.CatalogException:
            ingested_mode = None

        pib_min_year: int | None = None
        pib_max_year: int | None = None
        try:
            year_row = con.execute(
                "SELECT MIN(ano_pib), MAX(ano_pib) FROM staging.stg_ibge_pib"
            ).fetchone()
            if year_row and year_row[0] is not None and year_row[1] is not None:
                pib_min_year = int(year_row[0])
                pib_max_year = int(year_row[1])
        except duckdb.CatalogException:
            pib_min_year = None
            pib_max_year = None

    return ReportContext(
        muni=muni,
        parties=parties,
        rep=rep,
        ingested_mode=ingested_mode,
        pib_min_year=pib_min_year,
        pib_max_year=pib_max_year,
    )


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

    # Label notable municipalities without overlapping neighboring points (RJ + dynamic fallback)
    known_offsets: dict[str, tuple[tuple[int, int], str]] = {
        "Rio de Janeiro": ((0, 9), "center"),
        "Marica": ((7, -4), "left"),
        "Niteroi": ((6, 5), "left"),
        "Campos dos Goytacazes": ((6, 5), "left"),
        "Petropolis": ((-8, -11), "right"),
        "Varre-Sai": ((6, 5), "left"),
    }
    labeled = plot_df[plot_df["nome_municipio"].isin(known_offsets)]
    if labeled.empty and not plot_df.empty:
        top_names = set(plot_df.nlargest(3, "pib_brl")["nome_municipio"].tolist())
        bottom_names = set(plot_df.nsmallest(1, "pib_brl")["nome_municipio"].tolist())
        labeled = plot_df[plot_df["nome_municipio"].isin(top_names | bottom_names)]

    for _, row in labeled.iterrows():
        offset, ha = known_offsets.get(row["nome_municipio"], ((6, 5), "left"))
        ax.annotate(
            row["nome_municipio"],
            (row["pib_milhoes_brl"] / 1000.0, row["nep_prefeito_t1"]),
            textcoords="offset points",
            xytext=offset,
            ha=ha,
            fontsize=8,
            color="#222222",
        )

    ax.set_xscale("log")
    if not plot_df.empty:
        ax.set_xlim(right=plot_df["pib_milhoes_brl"].max() / 1000.0 * 1.75)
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
        label="Female candidates (unweighted municipal average, %)",
        color="#4c78a8",
    )
    b2 = ax.bar(
        [i + width / 2 for i in x],
        summary["pct_eleitas"],
        width=width,
        label="Female elected councilors (unweighted municipal average, %)",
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


def _format_party_section(
    parties: pd.DataFrame,
    share_col_header: str,
    has_pending_mayors: bool,
) -> list[str]:
    winning_parties = parties[parties["qtd_prefeituras_conquistadas"] > 0].sort_values(
        ["qtd_prefeituras_conquistadas", "pib_governado_brl", "qtd_vereadores_eleitos"],
        ascending=False,
    )
    if winning_parties.empty:
        return [
            "### 2. Party seat count and governed economic weight",
            (
                "No municipalities in this build currently have a finalized elected mayor "
                "(all mayoral outcomes are pending)."
            ),
            "",
        ]

    top_seats_party = winning_parties.iloc[0]
    top_gdp_party = winning_parties.sort_values(
        ["pib_governado_brl", "qtd_prefeituras_conquistadas"],
        ascending=False,
    ).iloc[0]

    top_seats_name = str(top_seats_party["sigla_partido"])
    top_seats_n = int(top_seats_party["qtd_prefeituras_conquistadas"])
    top_seats_gdp = float(top_seats_party["pib_governado_bilhoes_brl"])
    top_seats_pct = float(top_seats_party["pct_pib_governado"])

    top_gdp_name = str(top_gdp_party["sigla_partido"])
    top_gdp_n = int(top_gdp_party["qtd_prefeituras_conquistadas"])
    top_gdp_val = float(top_gdp_party["pib_governado_bilhoes_brl"])
    top_gdp_pct = float(top_gdp_party["pct_pib_governado"])

    if top_seats_name != top_gdp_name:
        heading = "### 2. Party seat count diverges from governed economic weight"
        intro = (
            "Winning the largest number of city halls does not automatically mean "
            "governing the largest share of loaded municipal GDP:"
        )
        bullets = [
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
        ]
    else:
        heading = "### 2. One party leads both mayoral count and governed economic weight"
        intro = (
            "In this build, the party with the most city halls also governs the "
            "largest share of loaded municipal GDP:"
        )
        bullets = [
            (
                f"- **{top_seats_name}** led both metrics with **{top_seats_n}** "
                f"mayoralties covering **R$ {top_seats_gdp:.1f} billion** "
                f"({top_seats_pct:.1f}% of loaded GDP)."
            ),
        ]

    pending_denom_note = (
        " Note: municipalities with pending mayoral outcomes remain in the total "
        "loaded GDP denominator, so party GDP shares sum to less than 100%."
        if has_pending_mayors
        else ""
    )

    party_table_rows = winning_parties[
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

    return [
        heading,
        f"{intro}{pending_denom_note}",
        "",
        *bullets,
        "",
        "\n".join(md_table_lines),
        "",
        "![Party Mayoralties and Governed GDP](figures/party_mayoralties_and_gdp.png)",
        "",
    ]


def _format_competitiveness_section(muni: pd.DataFrame) -> list[str]:
    runoff_munis = sorted(
        muni[muni["teve_segundo_turno"].fillna(False)]["nome_municipio"].tolist()
    )
    runoff_text = ", ".join(runoff_munis) if runoff_munis else "None"

    avg_nep_q4 = muni[muni["quartil_pib"] == 4]["nep_prefeito_t1"].mean()
    avg_nep_q1 = muni[muni["quartil_pib"] == 1]["nep_prefeito_t1"].mean()
    avg_margin_q4 = muni[muni["quartil_pib"] == 4]["margem_prefeito_t1_pp"].mean()
    avg_margin_q1 = muni[muni["quartil_pib"] == 1]["margem_prefeito_t1_pp"].mean()

    if pd.notna(avg_nep_q4) and pd.notna(avg_nep_q1):
        diff_nep = float(avg_nep_q4 - avg_nep_q1)
        if diff_nep > 0.05:
            heading = "### 3. First-round mayoral fragmentation is higher in larger economies"
        elif diff_nep < -0.05:
            heading = "### 3. First-round mayoral fragmentation is higher in smaller economies"
        else:
            heading = "### 3. First-round mayoral fragmentation is similar across GDP extremes"

        margin_clause = ""
        if pd.notna(avg_margin_q4) and pd.notna(avg_margin_q1):
            margin_relation = (
                "wider"
                if avg_margin_q4 > avg_margin_q1
                else ("narrower" if avg_margin_q4 < avg_margin_q1 else "similar")
            )
            margin_clause = (
                f" At the same time, first-round leader victory margins were {margin_relation} "
                f"in Q4 (**{avg_margin_q4:.1f} percentage points**) than in Q1 "
                f"(**{avg_margin_q1:.1f} pp**)."
            )

        body = (
            "Measuring competition with the Laakso-Taagepera Effective Number of "
            "Candidates (ENP) on nominal votes, first-round mayoral races in the top "
            f"GDP quartile (Q4) averaged an ENP of **{avg_nep_q4:.2f}**, compared "
            f"with **{avg_nep_q1:.2f}** in the smallest GDP quartile (Q1)."
            f"{margin_clause} Second-round runoffs occurred in: **{runoff_text}**."
        )
    else:
        overall_nep = muni["nep_prefeito_t1"].mean()
        heading = "### 3. First-round mayoral competitiveness overview"
        body = (
            "Average first-round mayoral Effective Number of Candidates (ENP) across "
            f"loaded municipalities was **{overall_nep:.2f}**. Second-round runoffs "
            f"occurred in: **{runoff_text}**."
        )

    return [
        heading,
        body,
        "",
        "![Mayoral Competitiveness vs Municipal GDP](figures/gdp_vs_competitiveness.png)",
        "",
    ]


def _format_representation_section(rep: pd.DataFrame) -> list[str]:
    council_rep = rep[rep["cargo"] == "vereador"]
    avg_f_cand = council_rep["pct_mulheres_candidatas"].mean()
    avg_f_elec = council_rep["pct_mulheres_eleitas"].mean()
    q4_f_elec = council_rep[council_rep["quartil_pib"] == 4]["pct_mulheres_eleitas"].mean()
    q1_f_elec = council_rep[council_rep["quartil_pib"] == 1]["pct_mulheres_eleitas"].mean()

    tier_sentence = ""
    if pd.notna(q4_f_elec) and pd.notna(q1_f_elec):
        diff_pp = float(q4_f_elec - q1_f_elec)
        if diff_pp > 1.0:
            tier_sentence = (
                " Elected representation is higher in top-GDP municipalities: Q4 economies "
                f"averaged **{q4_f_elec:.1f}%** female elected councilors versus "
                f"**{q1_f_elec:.1f}%** in Q1 municipalities (unweighted municipal averages)."
            )
        elif diff_pp < -1.0:
            tier_sentence = (
                " Elected representation is lower in top-GDP municipalities: Q4 economies "
                f"averaged **{q4_f_elec:.1f}%** female elected councilors versus "
                f"**{q1_f_elec:.1f}%** in Q1 municipalities (unweighted municipal averages)."
            )
        else:
            tier_sentence = (
                " Elected representation is similar across GDP extremes: Q4 economies "
                f"averaged **{q4_f_elec:.1f}%** female elected councilors versus "
                f"**{q1_f_elec:.1f}%** in Q1 municipalities (unweighted municipal averages)."
            )

    return [
        "### 4. Female candidate share at the municipal aggregate vs. elected council seats",
        (
            "Across city council races (`vereador`), the **unweighted municipal average** "
            f"of female candidate share reached **{avg_f_cand:.1f}%**. Note that "
            "Brazil's statutory 30% gender quota (Lei nº 9.504/1997, art. 10, § 3º) "
            "is enforced **individually per party or federation slate (*chapa*)** "
            "within each municipality, not at the municipal aggregate level shown "
            "here; an aggregate above 30% therefore serves only as a descriptive "
            "benchmark and does not by itself verify per-slate legal compliance. "
            "At the seat-allocation stage, the unweighted municipal average of female "
            f"elected councilors was **{avg_f_elec:.1f}%**.{tier_sentence}"
        ),
        "",
        (
            "![Female Representation Across GDP Quartiles]"
            "(figures/female_representation_by_gdp_tier.png)"
        ),
        "",
    ]


def build_report(
    config: PipelineConfig | None = None,
    mode_override: str | None = None,
) -> Path:
    """Query DuckDB marts, render PNG figures, and write the Markdown report."""
    cfg = config or PipelineConfig.from_env(mode_override=mode_override)
    ctx = _load_report_context(cfg.duckdb_path)
    muni, parties, rep = ctx.muni, ctx.parties, ctx.rep

    effective_mode = mode_override or ctx.ingested_mode or cfg.mode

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
        else (ctx.pib_max_year or cfg.pib_end_year)
    )
    pib_series_start = ctx.pib_min_year if ctx.pib_min_year is not None else cfg.pib_start_year
    pib_series_end = ctx.pib_max_year if ctx.pib_max_year is not None else pib_ref_year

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
    total_pib_brl = float(muni["pib_brl"].sum()) if not muni.empty else 0.0
    total_pib_b = total_pib_brl / 1e9
    top_k = min(3, n_munis)
    if top_k > 0 and total_pib_brl > 0:
        top_df = muni.nlargest(top_k, "pib_brl")
        top_pib_share = float(top_df["pib_brl"].sum()) / total_pib_brl * 100.0
        top_names = ", ".join(top_df["nome_municipio"].tolist())
        top_sentence = (
            f"The top {top_k} economies alone ({top_names}) account for "
            f"**{top_pib_share:.1f}%** of that total."
            if top_k > 1
            else f"The single loaded economy ({top_names}) accounts for **100.0%** of that total."
        )
    else:
        top_sentence = ""

    pending_mask = (
        muni["is_resultado_prefeito_pendente"].fillna(False)
        if "is_resultado_prefeito_pendente" in muni.columns
        else pd.Series(False, index=muni.index)
    )
    pending_munis = muni[pending_mask]["nome_municipio"].tolist()

    industrial = muni[muni["perfil_economico"] == "industrial_extractive"]
    non_industrial = muni[muni["perfil_economico"] != "industrial_extractive"]
    if not industrial.empty and not non_industrial.empty:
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
            if pd.notna(avg_growth_all)
            else ""
        )

    share_col_header = (
        "Share of Sample GDP" if effective_mode == "sample" else f"Share of {uf} GDP"
    )
    mode_description = (
        f"executed with `PIPELINE_MODE=sample` using the versioned offline sample "
        f"({n_munis} municipalities in `{uf}`); running with `PIPELINE_MODE=bigquery` "
        f"updates every figure and table below against all live Base dos Dados "
        f"municipalities for the configured `TARGET_UF`."
        if effective_mode == "sample"
        else f"executed with `PIPELINE_MODE=bigquery` against live Base dos Dados tables "
        f"covering **{n_munis} municipalities** in **{state_name} (`{uf}`)**."
    )

    pending_note = (
        f" Municipalities with pending mayoral outcomes (`is_resultado_prefeito_pendente=true`, "
        f"e.g., *sub judice* or supplementary elections): **{', '.join(pending_munis)}**."
        if pending_munis
        else ""
    )

    pib_series_phrase = (
        f"IBGE municipal GDP series loaded for {pib_series_start} to {pib_series_end}"
        if pib_series_start != pib_series_end
        else f"IBGE municipal GDP data loaded for {pib_series_end}"
    )

    report_lines = [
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
            f"`vereador`) with the **{pib_series_phrase}** (single cross-municipality "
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
        " ".join(
            part
            for part in (
                (
                    f"Total municipal GDP across the {n_munis} municipalities in {state_name} "
                    f"({pib_ref_year} reference year) reaches **R$ {total_pib_b:.1f} billion**."
                ),
                top_sentence,
                industrial_sentence,
            )
            if part
        ),
        "",
        *_format_party_section(
            parties=parties,
            share_col_header=share_col_header,
            has_pending_mayors=bool(pending_munis),
        ),
        *_format_competitiveness_section(muni),
        *_format_representation_section(rep),
        "## Reproducing This Report",
        "",
        "```bash",
        "make ingest",
        "make build",
        "make report",
        "```",
        "",
    ]

    report_path = cfg.reports_dir / f"{uf.lower()}_{election_year}_elections_gdp.md"
    report_path.write_text("\n".join(report_lines), encoding="utf-8")
    return report_path


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Build Markdown report and charts from DuckDB marts."
    )
    parser.add_argument(
        "--mode",
        choices=["sample", "bigquery"],
        default=None,
        help="Optional mode label override (defaults to mode recorded in DuckDB metadata).",
    )
    args = parser.parse_args()
    path = build_report(mode_override=args.mode)
    print(f"Report written to {path}")


if __name__ == "__main__":
    main()
