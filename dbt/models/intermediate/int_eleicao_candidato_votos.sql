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

joined_base as (
    select
        r.resultado_key,
        r.ano_eleicao,
        r.turno,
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
        r.resultado,
        r.is_eleito
    from resultados as r
    inner join candidatos as c
        on r.ano_eleicao = c.ano_eleicao
       and r.sequencial_candidato = c.sequencial_candidato
    inner join municipios as m
        on r.id_municipio = m.id_municipio
),

max_turno as (
    select
        ano_eleicao,
        id_municipio,
        cargo,
        max(turno) as ultimo_turno
    from joined_base
    group by 1, 2, 3
),

totais_pleito as (
    select
        ano_eleicao,
        turno,
        id_municipio,
        cargo,
        sum(votos) as total_votos_nominais
    from joined_base
    group by 1, 2, 3, 4
),

enriched as (
    select
        b.resultado_key,
        b.ano_eleicao,
        b.turno,
        b.turno = mt.ultimo_turno as is_turno_decisivo,
        mt.ultimo_turno = 2 as teve_segundo_turno,
        b.sigla_uf,
        b.id_municipio,
        b.nome_municipio,
        b.cargo,
        b.sequencial_candidato,
        b.numero_candidato,
        b.nome_urna,
        b.sigla_partido,
        b.genero,
        b.raca,
        b.instrucao,
        b.idade,
        b.situacao,
        b.votos,
        tp.total_votos_nominais,
        cast(b.votos as {{ dbt.type_float() }})
            / nullif(cast(tp.total_votos_nominais as {{ dbt.type_float() }}), 0) as pct_votos_nominais,
        row_number() over (
            partition by b.ano_eleicao, b.turno, b.id_municipio, b.cargo
            order by b.votos desc, b.sequencial_candidato asc
        ) as ranking_votos,
        b.resultado,
        b.is_eleito
    from joined_base as b
    inner join max_turno as mt
        on b.ano_eleicao = mt.ano_eleicao
       and b.id_municipio = mt.id_municipio
       and b.cargo = mt.cargo
    inner join totais_pleito as tp
        on b.ano_eleicao = tp.ano_eleicao
       and b.turno = tp.turno
       and b.id_municipio = tp.id_municipio
       and b.cargo = tp.cargo
)

select * from enriched
