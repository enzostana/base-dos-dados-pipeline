with votos as (
    select * from {{ ref('int_eleicao_candidato_votos') }}
),

muni_pib as (
    select
        id_municipio,
        pib_brl,
        pib_milhoes_brl
    from {{ ref('int_municipio_economia') }}
),

total_pib_carregado as (
    select sum(pib_brl) as pib_total_carregado_brl
    from muni_pib
),

partido_prefeito as (
    select
        v.sigla_partido,
        count(distinct case when v.turno = 1 then v.sequencial_candidato end) as qtd_candidatos_prefeito,
        sum(case when v.turno = 1 then v.votos else 0 end) as votos_prefeito_t1,
        sum(case when v.is_turno_decisivo and v.is_eleito then 1 else 0 end) as qtd_prefeituras_conquistadas,
        sum(case when v.is_turno_decisivo and v.is_eleito then m.pib_brl else 0 end) as pib_governado_brl
    from votos as v
    inner join muni_pib as m
        on v.id_municipio = m.id_municipio
    where v.cargo = 'prefeito'
    group by 1
),

partido_vereador as (
    select
        sigla_partido,
        count(distinct sequencial_candidato) as qtd_candidatos_vereador,
        sum(votos) as votos_nominais_vereador,
        sum(case when is_eleito then 1 else 0 end) as qtd_vereadores_eleitos
    from votos
    where cargo = 'vereador'
      and turno = 1
    group by 1
),

todos_partidos as (
    select sigla_partido from partido_prefeito
    union
    select sigla_partido from partido_vereador
),

final as (
    select
        tp.sigla_partido,
        coalesce(pp.qtd_candidatos_prefeito, 0) as qtd_candidatos_prefeito,
        coalesce(pp.votos_prefeito_t1, 0) as votos_prefeito_t1,
        coalesce(pp.qtd_prefeituras_conquistadas, 0) as qtd_prefeituras_conquistadas,
        coalesce(pp.pib_governado_brl, 0) as pib_governado_brl,
        round(
            cast(coalesce(pp.pib_governado_brl, 0) as {{ dbt.type_float() }}) / 1000000000.0,
            2
        ) as pib_governado_bilhoes_brl,
        round(
            (
                cast(coalesce(pp.pib_governado_brl, 0) as {{ dbt.type_float() }})
                / nullif(cast(tpc.pib_total_carregado_brl as {{ dbt.type_float() }}), 0)
            ) * 100.0,
            2
        ) as pct_pib_governado,
        case
            when coalesce(pp.qtd_prefeituras_conquistadas, 0) > 0
                then round(
                    (
                        cast(pp.pib_governado_brl as {{ dbt.type_float() }})
                        / cast(pp.qtd_prefeituras_conquistadas as {{ dbt.type_float() }})
                    ) / 1000000000.0,
                    2
                )
            else 0.0
        end as pib_medio_prefeitura_bilhoes_brl,
        coalesce(pv.qtd_candidatos_vereador, 0) as qtd_candidatos_vereador,
        coalesce(pv.votos_nominais_vereador, 0) as votos_nominais_vereador,
        coalesce(pv.qtd_vereadores_eleitos, 0) as qtd_vereadores_eleitos
    from todos_partidos as tp
    left join partido_prefeito as pp
        on tp.sigla_partido = pp.sigla_partido
    left join partido_vereador as pv
        on tp.sigla_partido = pv.sigla_partido
    cross join total_pib_carregado as tpc
)

select * from final
order by qtd_prefeituras_conquistadas desc, pib_governado_brl desc, qtd_vereadores_eleitos desc
