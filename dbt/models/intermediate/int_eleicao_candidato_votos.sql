-- Nominal vote shares per candidate, municipality, office, and round.
-- Important: denominator uses nominal candidate votes from br_tse_eleicoes.resultados_candidato_municipio.
-- For proportional races (vereador), party-list votes (votos de legenda, stored in
-- br_tse_eleicoes.resultados_partido_municipio) are not included, so pct_votos_nominais
-- represents share of nominal votes rather than official TSE total valid votes.

with resultados as (
    select * from {{ ref('stg_tse_resultados_municipio') }}
),

candidatos as (
    select * from {{ ref('stg_tse_candidatos') }}
),

municipios as (
    select
        id_municipio,
        nome_municipio
    from {{ ref('stg_bd_municipios') }}
),

max_turno as (
    select
        ano_eleicao,
        id_municipio,
        cargo,
        max(turno) as ultimo_turno
    from resultados
    group by 1, 2, 3
),

totais_pleito as (
    select
        ano_eleicao,
        turno,
        id_municipio,
        cargo,
        sum(votos) as total_votos_nominais
    from resultados
    group by 1, 2, 3, 4
),

enriched as (
    select
        r.resultado_key,
        r.ano_eleicao,
        r.turno,
        r.turno = mt.ultimo_turno as is_turno_decisivo,
        mt.ultimo_turno = 2 as teve_segundo_turno,
        r.sigla_uf,
        r.id_municipio,
        m.nome_municipio,
        r.cargo,
        r.sequencial_candidato,
        c.numero_candidato,
        c.nome_urna,
        r.sigla_partido,
        c.genero,
        c.raca,
        c.instrucao,
        c.idade,
        c.situacao,
        r.votos,
        tp.total_votos_nominais,
        cast(r.votos as {{ dbt.type_float() }})
            / nullif(cast(tp.total_votos_nominais as {{ dbt.type_float() }}), 0) as pct_votos_nominais,
        row_number() over (
            partition by r.ano_eleicao, r.turno, r.id_municipio, r.cargo
            order by r.votos desc, r.sequencial_candidato asc
        ) as ranking_votos,
        r.resultado,
        r.is_eleito
    from resultados as r
    inner join candidatos as c
        on r.ano_eleicao = c.ano_eleicao
       and r.sequencial_candidato = c.sequencial_candidato
    inner join municipios as m
        on r.id_municipio = m.id_municipio
    inner join max_turno as mt
        on r.ano_eleicao = mt.ano_eleicao
       and r.id_municipio = mt.id_municipio
       and r.cargo = mt.cargo
    inner join totais_pleito as tp
        on r.ano_eleicao = tp.ano_eleicao
       and r.turno = tp.turno
       and r.id_municipio = tp.id_municipio
       and r.cargo = tp.cargo
)

select * from enriched
