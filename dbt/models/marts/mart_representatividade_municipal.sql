with base_candidatos as (
    select
        v.ano_eleicao,
        v.id_municipio,
        v.nome_municipio,
        v.cargo,
        v.sequencial_candidato,
        v.genero,
        v.raca,
        v.instrucao,
        v.idade,
        max(case when v.is_eleito then 1 else 0 end) = 1 as foi_eleito
    from {{ ref('int_eleicao_candidato_votos') }} as v
    group by 1, 2, 3, 4, 5, 6, 7, 8, 9
),

economia as (
    select
        id_municipio,
        regiao_governo,
        is_regiao_metropolitana,
        pib_brl,
        quartil_pib,
        faixa_pib,
        perfil_economico
    from {{ ref('int_municipio_economia') }}
),

agg as (
    select
        cast(c.ano_eleicao as {{ dbt.type_string() }})
            || '-' || c.id_municipio
            || '-' || c.cargo as representatividade_key,
        c.ano_eleicao,
        c.id_municipio,
        c.nome_municipio,
        e.regiao_governo,
        e.is_regiao_metropolitana,
        e.pib_brl,
        e.quartil_pib,
        e.faixa_pib,
        e.perfil_economico,
        c.cargo,
        count(*) as qtd_candidatos,
        sum(case when c.foi_eleito then 1 else 0 end) as qtd_eleitos,
        round(
            (
                cast(sum(case when c.genero = 'feminino' then 1 else 0 end) as {{ dbt.type_float() }})
                / nullif(
                    cast(
                        sum(case when c.genero in ('feminino', 'masculino') then 1 else 0 end)
                        as {{ dbt.type_float() }}
                    ),
                    0
                )
            ) * 100.0,
            2
        ) as pct_mulheres_candidatas,
        round(
            (
                cast(
                    sum(case when c.foi_eleito and c.genero = 'feminino' then 1 else 0 end)
                    as {{ dbt.type_float() }}
                )
                / nullif(
                    cast(
                        sum(
                            case
                                when c.foi_eleito and c.genero in ('feminino', 'masculino') then 1
                                else 0
                            end
                        ) as {{ dbt.type_float() }}
                    ),
                    0
                )
            ) * 100.0,
            2
        ) as pct_mulheres_eleitas,
        round(
            (
                cast(
                    sum(case when c.raca in ('preta', 'parda') then 1 else 0 end)
                    as {{ dbt.type_float() }}
                )
                / nullif(
                    cast(
                        sum(
                            case
                                when c.raca is not null
                                 and c.raca not in (
                                    'nao informado',
                                    'não informado',
                                    'nao divulgavel',
                                    'não divulgável',
                                    'sem informacao',
                                    'sem informação'
                                 ) then 1
                                else 0
                            end
                        ) as {{ dbt.type_float() }}
                    ),
                    0
                )
            ) * 100.0,
            2
        ) as pct_negros_candidatos,
        round(
            (
                cast(
                    sum(case when c.foi_eleito and c.raca in ('preta', 'parda') then 1 else 0 end)
                    as {{ dbt.type_float() }}
                )
                / nullif(
                    cast(
                        sum(
                            case
                                when c.foi_eleito
                                 and c.raca is not null
                                 and c.raca not in (
                                    'nao informado',
                                    'não informado',
                                    'nao divulgavel',
                                    'não divulgável',
                                    'sem informacao',
                                    'sem informação'
                                 ) then 1
                                else 0
                            end
                        ) as {{ dbt.type_float() }}
                    ),
                    0
                )
            ) * 100.0,
            2
        ) as pct_negros_eleitos,
        round(
            (
                cast(
                    sum(case when c.instrucao = 'ensino superior completo' then 1 else 0 end)
                    as {{ dbt.type_float() }}
                )
                / nullif(
                    cast(
                        sum(
                            case
                                when c.instrucao is not null
                                 and c.instrucao not in (
                                    'nao informado',
                                    'não informado',
                                    'nao divulgavel',
                                    'não divulgável',
                                    'sem informacao',
                                    'sem informação'
                                 ) then 1
                                else 0
                            end
                        ) as {{ dbt.type_float() }}
                    ),
                    0
                )
            ) * 100.0,
            2
        ) as pct_superior_candidatos,
        round(
            (
                cast(
                    sum(
                        case when c.foi_eleito and c.instrucao = 'ensino superior completo' then 1 else 0 end
                    ) as {{ dbt.type_float() }}
                )
                / nullif(
                    cast(
                        sum(
                            case
                                when c.foi_eleito
                                 and c.instrucao is not null
                                 and c.instrucao not in (
                                    'nao informado',
                                    'não informado',
                                    'nao divulgavel',
                                    'não divulgável',
                                    'sem informacao',
                                    'sem informação'
                                 ) then 1
                                else 0
                            end
                        ) as {{ dbt.type_float() }}
                    ),
                    0
                )
            ) * 100.0,
            2
        ) as pct_superior_eleitos,
        round(avg(c.idade), 1) as idade_media_candidatos,
        round(avg(case when c.foi_eleito then c.idade end), 1) as idade_media_eleitos
    from base_candidatos as c
    inner join economia as e
        on c.id_municipio = e.id_municipio
    group by 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11
)

select * from agg
