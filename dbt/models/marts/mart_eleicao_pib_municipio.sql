with economia as (
    select * from {{ ref('int_municipio_economia') }}
),

prefeito_eleito as (
    select
        ano_eleicao,
        id_municipio,
        turno as turno_decisivo_prefeito,
        teve_segundo_turno,
        sequencial_candidato as sequencial_prefeito_eleito,
        nome_urna as nome_prefeito_eleito,
        sigla_partido as partido_prefeito_eleito,
        genero as genero_prefeito_eleito,
        raca as raca_prefeito_eleito,
        instrucao as instrucao_prefeito_eleito,
        idade as idade_prefeito_eleito,
        votos as votos_prefeito_eleito,
        round(pct_votos_nominais * 100.0, 2) as pct_votos_nominais_prefeito_eleito
    from {{ ref('int_eleicao_candidato_votos') }}
    where cargo = 'prefeito'
      and is_turno_decisivo
      and is_eleito
),

comp_prefeito_t1 as (
    select
        ano_eleicao,
        id_municipio,
        teve_segundo_turno,
        total_votos_nominais as votos_nominais_prefeito_t1,
        qtd_candidatos as qtd_candidatos_prefeito,
        qtd_partidos as qtd_partidos_prefeito,
        pct_candidatas_mulheres as pct_candidatas_prefeito,
        pct_votos_lider_pct as pct_lider_prefeito_t1,
        margem_vitoria_pp as margem_prefeito_t1_pp,
        nep_laakso_taagepera as nep_prefeito_t1
    from {{ ref('int_eleicao_municipio_competitividade') }}
    where cargo = 'prefeito'
      and turno = 1
),

comp_vereador as (
    select
        ano_eleicao,
        id_municipio,
        total_votos_nominais as votos_nominais_vereador,
        qtd_candidatos as qtd_candidatos_vereador,
        qtd_partidos as qtd_partidos_vereador,
        qtd_eleitos as qtd_vereadores_eleitos,
        pct_candidatas_mulheres as pct_candidatas_vereador,
        nep_laakso_taagepera as nep_vereador
    from {{ ref('int_eleicao_municipio_competitividade') }}
    where cargo = 'vereador'
      and turno = 1
),

-- Use LEFT JOINs so municipalities without a defined elected mayor (e.g., sub judice,
-- annulled votes, or pending supplementary elections) remain visible in the mart with
-- is_resultado_prefeito_pendente = true.
final as (
    select
        e.id_municipio,
        e.nome_municipio,
        e.sigla_uf,
        e.nome_uf,
        e.regiao_governo,
        e.is_regiao_metropolitana,
        e.is_capital_uf,
        e.ano_pib_referencia,
        e.pib_brl,
        e.pib_milhoes_brl,
        e.crescimento_pib_yoy_pct,
        e.pct_va_agropecuaria,
        e.pct_va_industria,
        e.pct_va_servicos,
        e.pct_va_adespss,
        e.quartil_pib,
        e.faixa_pib,
        e.perfil_economico,
        coalesce(p.ano_eleicao, cp.ano_eleicao, cv.ano_eleicao) as ano_eleicao,
        p.sequencial_prefeito_eleito is null as is_resultado_prefeito_pendente,
        p.turno_decisivo_prefeito,
        coalesce(p.teve_segundo_turno, cp.teve_segundo_turno, false) as teve_segundo_turno,
        p.nome_prefeito_eleito,
        p.partido_prefeito_eleito,
        p.genero_prefeito_eleito,
        p.raca_prefeito_eleito,
        p.instrucao_prefeito_eleito,
        p.idade_prefeito_eleito,
        p.votos_prefeito_eleito,
        p.pct_votos_nominais_prefeito_eleito,
        cp.votos_nominais_prefeito_t1,
        cp.qtd_candidatos_prefeito,
        cp.qtd_partidos_prefeito,
        cp.pct_candidatas_prefeito,
        cp.pct_lider_prefeito_t1,
        cp.margem_prefeito_t1_pp,
        cp.nep_prefeito_t1,
        cv.votos_nominais_vereador,
        cv.qtd_candidatos_vereador,
        cv.qtd_partidos_vereador,
        cv.qtd_vereadores_eleitos,
        cv.pct_candidatas_vereador,
        cv.nep_vereador
    from economia as e
    left join prefeito_eleito as p
        on e.id_municipio = p.id_municipio
    left join comp_prefeito_t1 as cp
        on e.id_municipio = cp.id_municipio
    left join comp_vereador as cv
        on e.id_municipio = cv.id_municipio
)

select * from final
order by pib_brl desc
