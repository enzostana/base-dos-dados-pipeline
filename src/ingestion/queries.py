"""Parameterized BigQuery SQL queries against public Base dos Dados datasets."""

from __future__ import annotations

from src.config import validate_target_uf

TABLE_NAMES = (
    "br_bd_diretorios_brasil__municipio",
    "br_ibge_pib__municipio",
    "br_tse_eleicoes__candidatos",
    "br_tse_eleicoes__resultados_candidato_municipio",
)


def build_queries(
    uf: str = "RJ",
    election_year: int = 2024,
    pib_start_year: int = 2019,
    pib_end_year: int = 2023,
) -> dict[str, str]:
    """Return BigQuery SQL statements keyed by local table name."""
    uf_clean = validate_target_uf(uf)
    if int(pib_start_year) > int(pib_end_year):
        raise ValueError(
            f"Invalid GDP year range: pib_start_year ({pib_start_year}) "
            f"must be <= pib_end_year ({pib_end_year})."
        )

    return {
        "br_bd_diretorios_brasil__municipio": f"""
            SELECT
                CAST(id_municipio AS STRING) AS id_municipio,
                CAST(id_municipio_tse AS STRING) AS id_municipio_tse,
                CAST(nome AS STRING) AS nome,
                CAST(sigla_uf AS STRING) AS sigla_uf,
                CAST(nome_uf AS STRING) AS nome_uf,
                CAST(nome_regiao AS STRING) AS nome_regiao,
                CAST(nome_regiao_imediata AS STRING) AS nome_regiao_imediata,
                CAST(nome_regiao_intermediaria AS STRING) AS nome_regiao_intermediaria,
                CAST(capital_uf AS INT64) AS capital_uf
            FROM `basedosdados.br_bd_diretorios_brasil.municipio`
            WHERE sigla_uf = '{uf_clean}'
        """.strip(),
        "br_ibge_pib__municipio": f"""
            SELECT
                CAST(p.id_municipio AS STRING) AS id_municipio,
                CAST(p.ano AS INT64) AS ano,
                CAST(p.pib AS INT64) AS pib,
                CAST(p.impostos_liquidos AS INT64) AS impostos_liquidos,
                CAST(p.va AS INT64) AS va,
                CAST(p.va_agropecuaria AS INT64) AS va_agropecuaria,
                CAST(p.va_industria AS INT64) AS va_industria,
                CAST(p.va_servicos AS INT64) AS va_servicos,
                CAST(p.va_adespss AS INT64) AS va_adespss
            FROM `basedosdados.br_ibge_pib.municipio` AS p
            INNER JOIN `basedosdados.br_bd_diretorios_brasil.municipio` AS m
                ON p.id_municipio = m.id_municipio
            WHERE m.sigla_uf = '{uf_clean}'
              AND p.ano BETWEEN {int(pib_start_year)} AND {int(pib_end_year)}
        """.strip(),
        "br_tse_eleicoes__candidatos": f"""
            SELECT
                CAST(ano AS INT64) AS ano,
                CAST(sigla_uf AS STRING) AS sigla_uf,
                CAST(id_municipio AS STRING) AS id_municipio,
                CAST(sequencial AS STRING) AS sequencial_candidato,
                CAST(numero AS STRING) AS numero_candidato,
                CAST(nome_urna AS STRING) AS nome_urna,
                CAST(cargo AS STRING) AS cargo,
                CAST(sigla_partido AS STRING) AS sigla_partido,
                CAST(genero AS STRING) AS genero,
                CAST(raca AS STRING) AS raca,
                CAST(instrucao AS STRING) AS instrucao,
                CAST(idade AS INT64) AS idade,
                CAST(situacao AS STRING) AS situacao
            FROM `basedosdados.br_tse_eleicoes.candidatos`
            WHERE ano = {int(election_year)}
              AND sigla_uf = '{uf_clean}'
              AND cargo IN ('prefeito', 'vereador')
              AND LOWER(TRIM(CAST(tipo_eleicao AS STRING))) IN (
                  'eleicao ordinaria',
                  'eleição ordinária'
              )
        """.strip(),
        "br_tse_eleicoes__resultados_candidato_municipio": f"""
            SELECT
                CAST(ano AS INT64) AS ano,
                CAST(turno AS INT64) AS turno,
                CAST(sigla_uf AS STRING) AS sigla_uf,
                CAST(id_municipio AS STRING) AS id_municipio,
                CAST(id_municipio_tse AS STRING) AS id_municipio_tse,
                CAST(cargo AS STRING) AS cargo,
                CAST(sigla_partido AS STRING) AS sigla_partido,
                CAST(sequencial_candidato AS STRING) AS sequencial_candidato,
                COALESCE(CAST(votos AS INT64), 0) AS votos,
                CAST(resultado AS STRING) AS resultado
            FROM `basedosdados.br_tse_eleicoes.resultados_candidato_municipio`
            WHERE ano = {int(election_year)}
              AND sigla_uf = '{uf_clean}'
              AND cargo IN ('prefeito', 'vereador')
              AND LOWER(TRIM(CAST(tipo_eleicao AS STRING))) IN (
                  'eleicao ordinaria',
                  'eleição ordinária'
              )
        """.strip(),
    }
