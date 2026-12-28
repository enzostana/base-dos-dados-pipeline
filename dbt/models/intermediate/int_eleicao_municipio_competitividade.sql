with votos as (
    select * from {{ ref('int_eleicao_candidato_votos') }}
),

agg as (
    select
        cast(ano_eleicao as varchar)
            || '-' || cast(turno as varchar)
            || '-' || id_municipio
            || '-' || cargo as pleito_key,
        ano_eleicao,
        turno,
        id_municipio,
        nome_municipio,
        cargo,
        max(teve_segundo_turno) as teve_segundo_turno,
        sum(votos) as total_votos_validos,
        count(*) as qtd_candidatos,
        count(distinct sigla_partido) as qtd_partidos,
        sum(case when is_eleito then 1 else 0 end) as qtd_eleitos,
        sum(case when genero = 'feminino' then 1 else 0 end) as qtd_candidatas_mulheres,
        round(
            (sum(case when genero = 'feminino' then 1 else 0 end)::double / nullif(count(*)::double, 0)) * 100.0,
            2
        ) as pct_candidatas_mulheres,
        max(case when ranking_votos = 1 then votos end) as votos_lider,
        max(case when ranking_votos = 1 then pct_votos_validos end) as pct_votos_lider,
        max(case when ranking_votos = 2 then pct_votos_validos end) as pct_votos_segundo,
        round(
            1.0 / nullif(sum(pct_votos_validos * pct_votos_validos), 0),
            3
        ) as nep_laakso_taagepera
    from votos
    group by 1, 2, 3, 4, 5, 6
),

final as (
    select
        pleito_key,
        ano_eleicao,
        turno,
        id_municipio,
        nome_municipio,
        cargo,
        teve_segundo_turno,
        total_votos_validos,
        qtd_candidatos,
        qtd_partidos,
        qtd_eleitos,
        qtd_candidatas_mulheres,
        pct_candidatas_mulheres,
        votos_lider,
        round(pct_votos_lider * 100.0, 2) as pct_votos_lider_pct,
        round(coalesce(pct_votos_segundo, 0.0) * 100.0, 2) as pct_votos_segundo_pct,
        round((pct_votos_lider - coalesce(pct_votos_segundo, 0.0)) * 100.0, 2) as margem_vitoria_pp,
        nep_laakso_taagepera
    from agg
)

select * from final
