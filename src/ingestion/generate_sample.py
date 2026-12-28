"""Generate a deterministic offline Parquet sample mirroring Base dos Dados schemas.

The sample covers 24 real municipalities from the state of Rio de Janeiro (RJ)
with authentic IBGE codes, regional groupings, representative municipal GDP
structures (2021-2023), and 2024 municipal election records (mayoral and city
council races). It exists so the entire pipeline, dbt tests, Prefect flow, and
CI workflow run reproducibly without GCP credentials.
"""

from __future__ import annotations

import random
from dataclasses import dataclass
from pathlib import Path

import pandas as pd

from src.config import PROJECT_ROOT


@dataclass(frozen=True)
class MunicipalitySeed:
    id_municipio: str
    id_municipio_tse: str
    nome: str
    regiao_imediata: str
    regiao_intermediaria: str
    capital_uf: int
    pib_2023_brl: int
    sector_weights: tuple[float, float, float, float]  # agro, ind, serv, adespss
    tax_share: float
    yoy_growth_2023: float
    valid_votes_mayor: int
    has_runoff: bool
    mayor_winner_party: str
    mayor_candidates: int
    council_seats: int


RJ_MUNICIPALITIES: tuple[MunicipalitySeed, ...] = (
    MunicipalitySeed(
        "3304557", "60011", "Rio de Janeiro", "Rio de Janeiro", "Rio de Janeiro", 1,
        365_000_000_000, (0.001, 0.149, 0.670, 0.180), 0.18, 0.048, 3_120_000, False, "PSD", 6, 51,
    ),
    MunicipalitySeed(
        "3302700", "58530", "Marica", "Rio de Janeiro", "Rio de Janeiro", 0,
        132_000_000_000, (0.002, 0.788, 0.145, 0.065), 0.07, 0.142, 118_500, False, "PT", 4, 21,
    ),
    MunicipalitySeed(
        "3303302", "58653", "Niteroi", "Rio de Janeiro", "Rio de Janeiro", 0,
        68_500_000_000, (0.002, 0.368, 0.490, 0.140), 0.13, 0.061, 274_000, True, "PDT", 6, 21,
    ),
    MunicipalitySeed(
        "3301702", "58335", "Duque de Caxias", "Rio de Janeiro", "Rio de Janeiro", 0,
        54_800_000_000, (0.002, 0.318, 0.510, 0.170), 0.16, 0.052, 445_000, False, "MDB", 5, 29,
    ),
    MunicipalitySeed(
        "3301009", "58190", "Campos dos Goytacazes", "Campos dos Goytacazes",
        "Campos dos Goytacazes", 0,
        46_200_000_000, (0.018, 0.612, 0.250, 0.120), 0.09, 0.074, 268_000, False, "PP", 5, 25,
    ),
    MunicipalitySeed(
        "3302403", "58475", "Macae", "Macae - Rio das Ostras", "Macae - Rio das Ostras - Cabo Frio",
        0, 38_400_000_000, (0.005, 0.545, 0.340, 0.110), 0.11, 0.088, 128_000, False, "CIDADANIA",
        4, 17,
    ),
    MunicipalitySeed(
        "3304904", "58971", "Sao Goncalo", "Rio de Janeiro", "Rio de Janeiro", 0,
        24_900_000_000, (0.003, 0.147, 0.590, 0.260), 0.14, 0.039, 468_000, False, "PL", 5, 27,
    ),
    MunicipalitySeed(
        "3303500", "58696", "Nova Iguacu", "Rio de Janeiro", "Rio de Janeiro", 0,
        21_600_000_000, (0.004, 0.176, 0.580, 0.240), 0.15, 0.044, 412_000, False, "PP", 5, 23,
    ),
    MunicipalitySeed(
        "3306305", "59250", "Volta Redonda", "Volta Redonda - Barra Mansa",
        "Volta Redonda - Barra Mansa", 0,
        19_800_000_000, (0.003, 0.377, 0.460, 0.160), 0.14, 0.055, 152_000, False, "PP", 4, 21,
    ),
    MunicipalitySeed(
        "3303906", "58777", "Petropolis", "Petropolis", "Petropolis", 0,
        17_400_000_000, (0.012, 0.238, 0.560, 0.190), 0.14, 0.041, 162_000, True, "PL", 5, 15,
    ),
    MunicipalitySeed(
        "3300100", "58017", "Angra dos Reis", "Angra dos Reis", "Rio de Janeiro", 0,
        14_900_000_000, (0.006, 0.424, 0.390, 0.180), 0.12, 0.062, 95_000, False, "PL", 4, 14,
    ),
    MunicipalitySeed(
        "3300704", "58130", "Cabo Frio", "Cabo Frio", "Macae - Rio das Ostras - Cabo Frio", 0,
        14_100_000_000, (0.005, 0.365, 0.430, 0.200), 0.11, 0.058, 121_000, False, "PL", 5, 17,
    ),
    MunicipalitySeed(
        "3304201", "58831", "Resende", "Resende", "Volta Redonda - Barra Mansa", 0,
        12_800_000_000, (0.010, 0.450, 0.400, 0.140), 0.15, 0.067, 74_000, False, "PSD", 4, 17,
    ),
    MunicipalitySeed(
        "3302007", "58394", "Itaguai", "Rio de Janeiro", "Rio de Janeiro", 0,
        11_500_000_000, (0.008, 0.332, 0.480, 0.180), 0.16, 0.051, 69_000, False, "PODE", 4, 11,
    ),
    MunicipalitySeed(
        "3303401", "58670", "Nova Friburgo", "Nova Friburgo", "Petropolis", 0,
        7_900_000_000, (0.025, 0.225, 0.550, 0.200), 0.12, 0.036, 108_000, False, "PL", 4, 21,
    ),
    MunicipalitySeed(
        "3305802", "59153", "Teresopolis", "Petropolis", "Petropolis", 0,
        7_200_000_000, (0.038, 0.162, 0.560, 0.240), 0.11, 0.033, 94_000, False, "UNIAO", 4, 21,
    ),
    MunicipalitySeed(
        "3300407", "58076", "Barra Mansa", "Volta Redonda - Barra Mansa",
        "Volta Redonda - Barra Mansa", 0,
        6_600_000_000, (0.014, 0.276, 0.500, 0.210), 0.12, 0.042, 98_000, False, "MDB", 4, 19,
    ),
    MunicipalitySeed(
        "3305505", "59099", "Saquarema", "Cabo Frio", "Macae - Rio das Ostras - Cabo Frio", 0,
        18_600_000_000, (0.006, 0.724, 0.180, 0.090), 0.06, 0.135, 62_000, False, "PL", 3, 13,
    ),
    MunicipalitySeed(
        "3302205", "58432", "Itaperuna", "Itaperuna", "Campos dos Goytacazes", 0,
        3_850_000_000, (0.035, 0.145, 0.560, 0.260), 0.10, 0.029, 57_000, False, "SD", 3, 13,
    ),
    MunicipalitySeed(
        "3306008", "59196", "Tres Rios", "Tres Rios - Paraiba do Sul", "Petropolis", 0,
        3_600_000_000, (0.015, 0.265, 0.520, 0.200), 0.13, 0.046, 46_000, False, "REPUBLICANOS",
        3, 15,
    ),
    MunicipalitySeed(
        "3306107", "59218", "Valenca", "Valenca", "Volta Redonda - Barra Mansa", 0,
        2_450_000_000, (0.042, 0.168, 0.490, 0.300), 0.09, 0.024, 41_500, False, "PP", 3, 12,
    ),
    MunicipalitySeed(
        "3303807", "58750", "Paraty", "Angra dos Reis", "Rio de Janeiro", 0,
        1_850_000_000, (0.032, 0.128, 0.540, 0.300), 0.09, 0.038, 26_000, False, "PP", 3, 9,
    ),
    MunicipalitySeed(
        "3301603", "58319", "Duas Barras", "Nova Friburgo", "Petropolis", 0,
        420_000_000, (0.145, 0.125, 0.310, 0.420), 0.06, 0.019, 7_800, False, "MDB", 2, 9,
    ),
    MunicipalitySeed(
        "3306156", "59285", "Varre-Sai", "Itaperuna", "Campos dos Goytacazes", 0,
        360_000_000, (0.210, 0.090, 0.280, 0.420), 0.05, 0.022, 7_100, False, "UNIAO", 2, 9,
    ),
)

PARTY_POOL = (
    "PL",
    "PP",
    "PSD",
    "MDB",
    "UNIAO",
    "PT",
    "PDT",
    "REPUBLICANOS",
    "PSOL",
    "PODE",
    "CIDADANIA",
    "SD",
    "PSB",
    "AVANTE",
    "PRD",
)

PARTY_NUMBERS = {
    "PL": "22",
    "PP": "11",
    "PSD": "55",
    "MDB": "15",
    "UNIAO": "44",
    "PT": "13",
    "PDT": "12",
    "REPUBLICANOS": "10",
    "PSOL": "50",
    "PODE": "20",
    "CIDADANIA": "23",
    "SD": "77",
    "PSB": "40",
    "AVANTE": "70",
    "PRD": "25",
}

FIRST_NAMES_F = (
    "ANA", "MARIA", "CARLA", "FERNANDA", "JULIANA", "PATRICIA",
    "LUCIANA", "RENATA", "CLAUDIA", "BEATRIZ", "CAMILA", "SIMONE",
)
FIRST_NAMES_M = (
    "CARLOS", "EDUARDO", "RODRIGO", "MARCELO", "PAULO", "RAFAEL",
    "FELIPE", "BRUNO", "ANDRE", "GUSTAVO", "THIAGO", "ROBERTO",
)
LAST_NAMES = (
    "SILVA", "SANTOS", "OLIVEIRA", "SOUZA", "PEREIRA", "COSTA",
    "RODRIGUES", "ALMEIDA", "NASCIMENTO", "LIMA", "ARAUJO", "FERREIRA",
    "CARVALHO", "GOMES", "MARTINS", "RIBEIRO", "MENDES", "BARBOSA",
)

EDUCATION_LEVELS = (
    "ensino superior completo",
    "ensino medio completo",
    "ensino superior incompleto",
    "ensino fundamental completo",
)

RACES = ("branca", "parda", "preta", "amarela", "indigena")


def _build_municipios_df() -> pd.DataFrame:
    rows = []
    for m in RJ_MUNICIPALITIES:
        rows.append(
            {
                "id_municipio": m.id_municipio,
                "id_municipio_tse": m.id_municipio_tse,
                "nome": m.nome,
                "sigla_uf": "RJ",
                "nome_uf": "Rio de Janeiro",
                "nome_regiao": "Sudeste",
                "nome_regiao_imediata": m.regiao_imediata,
                "nome_regiao_intermediaria": m.regiao_intermediaria,
                "capital_uf": m.capital_uf,
            }
        )
    return pd.DataFrame(rows)


def _build_pib_df() -> pd.DataFrame:
    rows = []
    for m in RJ_MUNICIPALITIES:
        g23 = m.yoy_growth_2023
        g22 = round(g23 * 0.82 + 0.01, 4)
        pib_2023 = m.pib_2023_brl
        pib_2022 = int(round(pib_2023 / (1.0 + g23)))
        pib_2021 = int(round(pib_2022 / (1.0 + g22)))

        for year, pib in ((2021, pib_2021), (2022, pib_2022), (2023, pib_2023)):
            impostos = int(round(pib * m.tax_share))
            va = pib - impostos
            w_agro, w_ind, w_serv, _w_pub = m.sector_weights
            va_agro = int(round(va * w_agro))
            va_ind = int(round(va * w_ind))
            va_serv = int(round(va * w_serv))
            va_adespss = va - (va_agro + va_ind + va_serv)

            rows.append(
                {
                    "id_municipio": m.id_municipio,
                    "ano": year,
                    "pib": pib,
                    "impostos_liquidos": impostos,
                    "va": va,
                    "va_agropecuaria": va_agro,
                    "va_industria": va_ind,
                    "va_servicos": va_serv,
                    "va_adespss": va_adespss,
                }
            )
    return pd.DataFrame(rows)


def _pick_candidate_name(rng: random.Random, gender: str) -> str:
    first = rng.choice(FIRST_NAMES_F if gender == "feminino" else FIRST_NAMES_M)
    last = rng.choice(LAST_NAMES)
    return f"{first} {last}"


def _build_elections_dfs(seed: int = 202401) -> tuple[pd.DataFrame, pd.DataFrame]:
    rng = random.Random(seed)
    candidate_rows: list[dict[str, object]] = []
    result_rows: list[dict[str, object]] = []

    seq_counter = 190001000001

    for m in RJ_MUNICIPALITIES:
        # Larger GDP municipalities have slightly higher female mayoral participation
        is_large_economy = m.pib_2023_brl >= 15_000_000_000

        # --- MAYORAL RACE (prefeito) ---
        other_parties = [p for p in PARTY_POOL if p != m.mayor_winner_party]
        rng.shuffle(other_parties)
        mayor_parties = [m.mayor_winner_party, *other_parties[: m.mayor_candidates - 1]]

        # Construct realistic vote shares for round 1
        if m.has_runoff:
            # Top 2 below 50%, triggering round 2
            top1_share = rng.uniform(0.39, 0.45)
            top2_share = rng.uniform(0.28, 0.34)
            rem = 1.0 - top1_share - top2_share
            rest_raw = [rng.uniform(0.2, 1.0) for _ in range(m.mayor_candidates - 2)]
            rest_shares = [rem * (x / sum(rest_raw)) for x in rest_raw]
            r1_shares = [top1_share, top2_share, *rest_shares]
        else:
            # Winner above 50% (or small municipality decided in round 1)
            if m.mayor_candidates == 2:
                top1_share = rng.uniform(0.54, 0.66)
                r1_shares = [top1_share, 1.0 - top1_share]
            elif m.pib_2023_brl >= 40_000_000_000:
                # High-GDP hubs show stronger incumbency / coalition concentration in sample
                top1_share = rng.uniform(0.56, 0.69)
                rem = 1.0 - top1_share
                rest_raw = [rng.uniform(0.15, 1.0) for _ in range(m.mayor_candidates - 1)]
                rest_shares = [rem * (x / sum(rest_raw)) for x in rest_raw]
                r1_shares = [top1_share, *sorted(rest_shares, reverse=True)]
            else:
                top1_share = rng.uniform(0.46, 0.58)
                rem = 1.0 - top1_share
                rest_raw = [rng.uniform(0.2, 1.0) for _ in range(m.mayor_candidates - 1)]
                rest_shares = [rem * (x / sum(rest_raw)) for x in rest_raw]
                r1_shares = [top1_share, *sorted(rest_shares, reverse=True)]

        mayor_seqs: list[tuple[str, str]] = []
        allocated_votes = 0
        for idx, (party, share) in enumerate(zip(mayor_parties, r1_shares, strict=True)):
            seq = str(seq_counter)
            seq_counter += 1
            mayor_seqs.append((seq, party))

            female_prob = 0.28 if is_large_economy else 0.18
            gender = "feminino" if rng.random() < female_prob else "masculino"
            race = rng.choices(RACES, weights=[0.56, 0.30, 0.12, 0.01, 0.01], k=1)[0]
            edu = rng.choices(EDUCATION_LEVELS, weights=[0.74, 0.16, 0.07, 0.03], k=1)[0]
            age = rng.randint(34, 68)

            candidate_rows.append(
                {
                    "ano": 2024,
                    "sigla_uf": "RJ",
                    "id_municipio": m.id_municipio,
                    "sequencial_candidato": seq,
                    "numero_candidato": PARTY_NUMBERS[party],
                    "nome_urna": _pick_candidate_name(rng, gender),
                    "cargo": "prefeito",
                    "sigla_partido": party,
                    "genero": gender,
                    "raca": race,
                    "instrucao": edu,
                    "idade": age,
                    "situacao": "deferido",
                }
            )

            if idx < len(mayor_parties) - 1:
                votes = int(round(m.valid_votes_mayor * share))
                allocated_votes += votes
            else:
                votes = max(1, m.valid_votes_mayor - allocated_votes)

            if m.has_runoff:
                r1_result = "2 turno" if idx in (0, 1) else "nao eleito"
            else:
                r1_result = "eleito" if idx == 0 else "nao eleito"

            result_rows.append(
                {
                    "ano": 2024,
                    "turno": 1,
                    "sigla_uf": "RJ",
                    "id_municipio": m.id_municipio,
                    "id_municipio_tse": m.id_municipio_tse,
                    "cargo": "prefeito",
                    "sigla_partido": party,
                    "sequencial_candidato": seq,
                    "votos": votes,
                    "resultado": r1_result,
                }
            )

        if m.has_runoff:
            runoff_total = int(round(m.valid_votes_mayor * 0.96))
            r2_winner_share = rng.uniform(0.53, 0.59)
            r2_votes_0 = int(round(runoff_total * r2_winner_share))
            r2_votes_1 = runoff_total - r2_votes_0
            for idx, r2_votes in ((0, r2_votes_0), (1, r2_votes_1)):
                seq, party = mayor_seqs[idx]
                result_rows.append(
                    {
                        "ano": 2024,
                        "turno": 2,
                        "sigla_uf": "RJ",
                        "id_municipio": m.id_municipio,
                        "id_municipio_tse": m.id_municipio_tse,
                        "cargo": "prefeito",
                        "sigla_partido": party,
                        "sequencial_candidato": seq,
                        "votos": r2_votes,
                        "resultado": "eleito" if idx == 0 else "nao eleito",
                    }
                )

        # --- CITY COUNCIL RACE (vereador) ---
        # Keep sample compact: ~3 candidates per available seat (min 24, max 60)
        n_council_cands = min(60, max(24, m.council_seats * 3))
        total_council_votes = int(round(m.valid_votes_mayor * 0.94))

        # Power-law vote distribution across council candidates
        raw_weights = [
            1.0 / ((i + 1.5) ** 1.15) * rng.uniform(0.85, 1.15)
            for i in range(n_council_cands)
        ]
        raw_weights.sort(reverse=True)
        weight_sum = sum(raw_weights)

        # Enforce >=30% female candidates (Brazilian gender quota law)
        n_female = max(int(round(n_council_cands * 0.34)), int(n_council_cands * 0.31) + 1)
        genders = ["feminino"] * n_female + ["masculino"] * (n_council_cands - n_female)
        rng.shuffle(genders)

        # Elected councilors reflect realistic under-representation compared to the 30% quota
        # Slightly higher female election rate in top-GDP municipalities
        female_elected_target = max(
            1,
            int(round(m.council_seats * (0.22 if is_large_economy else 0.14))),
        )
        # Reorder top `council_seats` slots so female elected share matches realistic range
        top_genders = ["feminino"] * female_elected_target + [
            "masculino"
        ] * (m.council_seats - female_elected_target)
        rng.shuffle(top_genders)
        rem_female = max(0, n_female - female_elected_target)
        rem_total = n_council_cands - m.council_seats
        rem_genders = ["feminino"] * min(rem_female, rem_total) + [
            "masculino"
        ] * max(0, rem_total - rem_female)
        rng.shuffle(rem_genders)
        genders = top_genders + rem_genders

        # Parties weighted slightly toward mayor's party and major state parties
        major_parties = {"PL", "PP", "PSD", "MDB", "PT"}
        council_party_weights = [
            3.0 if p == m.mayor_winner_party else (2.0 if p in major_parties else 1.0)
            for p in PARTY_POOL
        ]

        allocated_c_votes = 0
        for idx in range(n_council_cands):
            seq = str(seq_counter)
            seq_counter += 1
            party = rng.choices(PARTY_POOL, weights=council_party_weights, k=1)[0]
            gender = genders[idx]
            race = rng.choices(RACES, weights=[0.44, 0.37, 0.17, 0.01, 0.01], k=1)[0]
            edu = rng.choices(EDUCATION_LEVELS, weights=[0.42, 0.36, 0.12, 0.10], k=1)[0]
            age = rng.randint(23, 72)

            candidate_rows.append(
                {
                    "ano": 2024,
                    "sigla_uf": "RJ",
                    "id_municipio": m.id_municipio,
                    "sequencial_candidato": seq,
                    "numero_candidato": f"{PARTY_NUMBERS[party]}{100 + idx:03d}",
                    "nome_urna": _pick_candidate_name(rng, gender),
                    "cargo": "vereador",
                    "sigla_partido": party,
                    "genero": gender,
                    "raca": race,
                    "instrucao": edu,
                    "idade": age,
                    "situacao": "deferido",
                }
            )

            if idx < n_council_cands - 1:
                votes = max(10, int(round(total_council_votes * (raw_weights[idx] / weight_sum))))
                allocated_c_votes += votes
            else:
                votes = max(10, total_council_votes - allocated_c_votes)

            if idx < int(m.council_seats * 0.7):
                outcome = "eleito por qp"
            elif idx < m.council_seats:
                outcome = "eleito por media"
            elif idx < int(n_council_cands * 0.75):
                outcome = "suplente"
            else:
                outcome = "nao eleito"

            result_rows.append(
                {
                    "ano": 2024,
                    "turno": 1,
                    "sigla_uf": "RJ",
                    "id_municipio": m.id_municipio,
                    "id_municipio_tse": m.id_municipio_tse,
                    "cargo": "vereador",
                    "sigla_partido": party,
                    "sequencial_candidato": seq,
                    "votos": votes,
                    "resultado": outcome,
                }
            )

    return pd.DataFrame(candidate_rows), pd.DataFrame(result_rows)


def generate_sample_parquets(output_dir: Path | None = None) -> dict[str, Path]:
    """Write all four sample Parquet files into `output_dir` (default: data/sample)."""
    target_dir = output_dir or (PROJECT_ROOT / "data" / "sample")
    target_dir.mkdir(parents=True, exist_ok=True)

    municipios_df = _build_municipios_df()
    pib_df = _build_pib_df()
    candidatos_df, resultados_df = _build_elections_dfs()

    tables = {
        "br_bd_diretorios_brasil__municipio": municipios_df,
        "br_ibge_pib__municipio": pib_df,
        "br_tse_eleicoes__candidatos": candidatos_df,
        "br_tse_eleicoes__resultados_candidato_municipio": resultados_df,
    }

    written: dict[str, Path] = {}
    for name, df in tables.items():
        path = target_dir / f"{name}.parquet"
        df.to_parquet(path, index=False)
        written[name] = path

    return written


if __name__ == "__main__":
    paths = generate_sample_parquets()
    for table_name, file_path in paths.items():
        df = pd.read_parquet(file_path)
        print(f"Wrote {table_name}: {len(df)} rows -> {file_path}")
